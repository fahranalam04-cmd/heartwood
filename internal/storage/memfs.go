package storage

import (
	"fmt"
	"io"
	"sort"
	"strings"
)

// MemFS is an in-memory FS that models what a real disk guarantees and no more.
// Every file has two contents: what reads see now, and what was last made durable
// by Sync. A directory entry is durable only once SyncDir has run. Crash throws
// away, keeps part of, or tears whatever was not durable, using the caller's
// random source so that a simulation seed reproduces the same damage.
//
// It is single-threaded by design, like the core that uses it.
type MemFS struct {
	files map[string]*memFile
	dirs  map[string]bool // directory -> its entry in the parent is durable
	// FailWrites and FailSyncs make every write or sync return an error; tests set
	// them to check that disk errors are surfaced, not swallowed.
	FailWrites, FailSyncs bool
	// DieAfter, when positive, counts down on every mutating operation (write,
	// truncate, sync, rename, remove) and makes the disk fail for good when it
	// reaches zero. Tests use it to stop a multi-step operation at every step.
	DieAfter int
	// Counters, for tests and for the simulator's reports.
	Syncs, Writes int
}

type memFile struct {
	data    []byte // current contents
	durable []byte // contents as of the last Sync
	dirty   int    // lowest offset changed since the last Sync; -1 when clean
	linked  bool   // the directory entry itself is durable
	removed bool   // unlinked since the last SyncDir (the durable entry still exists)
}

// Rand is the randomness Crash needs. core.Rand satisfies it.
type Rand interface {
	IntN(n int) int
}

func NewMemFS() *MemFS {
	return &MemFS{files: map[string]*memFile{}, dirs: map[string]bool{"": true}}
}

// step counts one mutating operation against DieAfter and reports whether the
// disk has died.
func (m *MemFS) step() bool {
	if m.DieAfter > 0 {
		if m.DieAfter--; m.DieAfter == 0 {
			m.FailWrites, m.FailSyncs = true, true
		}
	}
	return m.FailWrites
}

func clean(p string) string { return strings.Trim(p, "/") }

func parent(p string) string {
	if i := strings.LastIndexByte(p, '/'); i >= 0 {
		return p[:i]
	}
	return ""
}

func (m *MemFS) MkdirAll(dir string) error {
	dir = clean(dir)
	for dir != "" {
		if _, exists := m.dirs[dir]; !exists {
			m.dirs[dir] = false // durable only once the parent directory is synced
		}
		dir = parent(dir)
	}
	return nil
}

func (m *MemFS) ReadDir(dir string) ([]string, error) {
	dir = clean(dir)
	seen := map[string]bool{}
	add := func(p string) {
		if parent(p) == dir && p != dir {
			seen[p[len(dir):]] = true
		}
	}
	for p, f := range m.files { // detlint:ordered collected into a set, then sorted
		if !f.removed {
			add(p)
		}
	}
	for p := range m.dirs { // detlint:ordered collected into a set, then sorted
		add(p)
	}
	names := make([]string, 0, len(seen))
	for n := range seen { // detlint:ordered sorted below
		names = append(names, strings.TrimPrefix(n, "/"))
	}
	sort.Strings(names)
	return names, nil
}

func (m *MemFS) Open(path string, create bool) (File, error) {
	path = clean(path)
	f := m.files[path]
	if f == nil || f.removed {
		if !create {
			return nil, ErrNotExist
		}
		if _, ok := m.dirs[parent(path)]; !ok {
			return nil, fmt.Errorf("memfs: directory %q does not exist", parent(path))
		}
		if f == nil {
			f = &memFile{dirty: -1}
			m.files[path] = f
		} else {
			// Re-created after an unsynced removal: the old durable entry and
			// contents are still what a crash could bring back.
			f.removed, f.data, f.dirty = false, nil, 0
		}
	}
	return &memHandle{fs: m, f: f}, nil
}

func (m *MemFS) Remove(path string) error {
	if m.step() {
		return fmt.Errorf("memfs: injected write failure")
	}
	path = clean(path)
	if f := m.files[path]; f != nil {
		if f.linked {
			f.removed, f.data, f.dirty = true, nil, 0
		} else {
			delete(m.files, path)
		}
	}
	return nil
}

func (m *MemFS) RemoveAll(dir string) error {
	dir = clean(dir)
	var paths []string
	for p := range m.files { // detlint:ordered sorted below
		if p == dir || strings.HasPrefix(p, dir+"/") {
			paths = append(paths, p)
		}
	}
	sort.Strings(paths)
	for _, p := range paths {
		if err := m.Remove(p); err != nil {
			return err
		}
	}
	for d := range m.dirs { // detlint:ordered deletion only
		if d == dir || strings.HasPrefix(d, dir+"/") {
			delete(m.dirs, d)
		}
	}
	return nil
}

// Rename is modelled as atomic and immediately durable. Real file systems make it
// atomic but durable only after the directory is synced; the engine always syncs
// the directory straight after a rename, so the simplification hides nothing the
// engine relies on.
func (m *MemFS) Rename(oldPath, newPath string) error {
	if m.step() {
		return fmt.Errorf("memfs: injected write failure")
	}
	oldPath, newPath = clean(oldPath), clean(newPath)
	f := m.files[oldPath]
	if f == nil || f.removed {
		return ErrNotExist
	}
	delete(m.files, oldPath)
	f.linked = true
	m.files[newPath] = f
	return nil
}

func (m *MemFS) SyncDir(dir string) error {
	if m.step() || m.FailSyncs {
		return fmt.Errorf("memfs: injected sync failure")
	}
	dir = clean(dir)
	var gone []string
	for p, f := range m.files { // detlint:ordered each entry is handled independently
		if parent(p) != dir {
			continue
		}
		if f.removed {
			gone = append(gone, p)
		} else {
			f.linked = true
		}
	}
	for _, p := range gone {
		delete(m.files, p)
	}
	for d := range m.dirs { // detlint:ordered each entry is handled independently
		if d != "" && parent(d) == dir {
			m.dirs[d] = true
		}
	}
	m.Syncs++
	return nil
}

// Crash simulates power loss. For every file, bytes that were synced survive
// intact. Bytes written since then survive up to a random point; with torn set,
// some bytes after that point may hold garbage, as a partially written sector
// would. A file created but whose directory was never synced may vanish; a file
// removed but whose directory was never synced comes back with its durable
// contents. A directory created but whose parent was never synced may vanish with
// everything in it. Open handles are invalid afterwards.
func (m *MemFS) Crash(rnd Rand, torn bool) {
	dirs := make([]string, 0, len(m.dirs))
	for d := range m.dirs { // detlint:ordered sorted below
		dirs = append(dirs, d)
	}
	sort.Strings(dirs) // parents before children
	for _, d := range dirs {
		linked, exists := m.dirs[d]
		if !exists || linked {
			continue
		}
		if rnd.IntN(2) == 0 {
			m.dirs[d] = true
			continue
		}
		for p := range m.files { // detlint:ordered deletion only
			if strings.HasPrefix(p, d+"/") {
				delete(m.files, p)
			}
		}
		for sub := range m.dirs { // detlint:ordered deletion only
			if sub == d || strings.HasPrefix(sub, d+"/") {
				delete(m.dirs, sub)
			}
		}
	}
	paths := make([]string, 0, len(m.files))
	for p := range m.files { // detlint:ordered sorted below
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		f := m.files[p]
		if f.removed {
			f.removed, f.data, f.dirty = false, append([]byte(nil), f.durable...), -1
			continue
		}
		if !f.linked && rnd.IntN(2) == 0 {
			delete(m.files, p)
			continue
		}
		f.linked = true
		f.data = crashContents(f.durable, f.data, rnd, torn)
		f.durable, f.dirty = append([]byte(nil), f.data...), -1
	}
}

// crashContents picks what a file holds after a crash, given its durable and
// current contents. The common prefix of the two always survives.
func crashContents(durable, data []byte, rnd Rand, torn bool) []byte {
	p := 0
	for p < len(durable) && p < len(data) && durable[p] == data[p] {
		p++
	}
	out := append([]byte(nil), data[:p]...)
	if p == len(durable) && p == len(data) {
		return out
	}
	if p < len(durable) && (p == len(data) || rnd.IntN(2) == 0) {
		// The unsynced truncation or overwrite was lost wholly or in part: some of
		// the old durable tail is still there.
		keep := len(durable) - p
		if p == len(data) {
			keep = rnd.IntN(keep + 1)
		}
		return append(out, durable[p:p+keep]...)
	}
	// Some prefix of the new, unsynced tail made it to disk.
	keep := rnd.IntN(len(data) - p + 1)
	out = append(out, data[p:p+keep]...)
	if torn && p+keep < len(data) {
		garbage := rnd.IntN(len(data) - p - keep + 1)
		for i := 0; i < garbage; i++ {
			out = append(out, byte(rnd.IntN(256)))
		}
	}
	return out
}

// Contents returns a copy of a file's current bytes, for tests and state hashing.
func (m *MemFS) Contents(path string) ([]byte, bool) {
	f := m.files[clean(path)]
	if f == nil || f.removed {
		return nil, false
	}
	return append([]byte(nil), f.data...), true
}

// Paths returns every file path, sorted.
func (m *MemFS) Paths() []string {
	var out []string
	for p, f := range m.files { // detlint:ordered sorted below
		if !f.removed {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

// SetContents overwrites a file's bytes directly, bypassing the write path, as if
// the medium had been damaged. Tests use it to corrupt and truncate files.
func (m *MemFS) SetContents(path string, data []byte) {
	if f := m.files[clean(path)]; f != nil {
		f.data = append([]byte(nil), data...)
		f.durable, f.dirty = append([]byte(nil), data...), -1
	}
}

type memHandle struct {
	fs *MemFS
	f  *memFile
}

func (h *memHandle) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off > int64(len(h.f.data)) {
		return 0, io.EOF
	}
	n := copy(p, h.f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (h *memHandle) WriteAt(p []byte, off int64) (int, error) {
	if h.fs.step() {
		return 0, fmt.Errorf("memfs: injected write failure")
	}
	h.touch(min(int(off), len(h.f.data)))
	end := int(off) + len(p)
	if end > len(h.f.data) {
		old := len(h.f.data)
		if end > cap(h.f.data) {
			grown := make([]byte, old, max(end, 2*cap(h.f.data)))
			copy(grown, h.f.data)
			h.f.data = grown
		}
		h.f.data = h.f.data[:end]
		clear(h.f.data[old:]) // a write past the end leaves a hole of zeros
	}
	copy(h.f.data[off:], p)
	h.fs.Writes++
	return len(p), nil
}

func (h *memHandle) Truncate(size int64) error {
	if h.fs.step() {
		return fmt.Errorf("memfs: injected write failure")
	}
	h.touch(min(int(size), len(h.f.data)))
	if int(size) < len(h.f.data) {
		h.f.data = h.f.data[:size]
	} else {
		h.f.data = append(h.f.data, make([]byte, int(size)-len(h.f.data))...)
	}
	return nil
}

func (h *memHandle) Sync() error {
	if h.fs.step() || h.fs.FailSyncs {
		return fmt.Errorf("memfs: injected sync failure")
	}
	if d := h.f.dirty; d >= 0 {
		// Only bytes from the first changed offset on can differ.
		h.f.durable = append(h.f.durable[:min(d, len(h.f.durable))], h.f.data[min(d, len(h.f.data)):]...)
		h.f.dirty = -1
	}
	h.fs.Syncs++
	return nil
}

func (h *memHandle) touch(off int) {
	if h.f.dirty < 0 || off < h.f.dirty {
		h.f.dirty = off
	}
}

func (h *memHandle) Size() (int64, error) { return int64(len(h.f.data)), nil }
func (h *memHandle) Close() error         { return nil }
