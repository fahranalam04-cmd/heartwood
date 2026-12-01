//detlint:host
//
// This file is the real disk: the one part of the storage package that is not
// deterministic and is never linked into a simulation.

package storage

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
)

// OSFS is an FS rooted at a directory of the real file system. It is the only
// file in the storage engine that imports os; the deterministic core never sees it.
type OSFS struct{ Root string }

func (o OSFS) path(p string) string { return filepath.Join(o.Root, filepath.FromSlash(p)) }

func (o OSFS) MkdirAll(dir string) error { return os.MkdirAll(o.path(dir), 0o755) }

func (o OSFS) ReadDir(dir string) ([]string, error) {
	entries, err := os.ReadDir(o.path(dir))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names, nil
}

func (o OSFS) Open(path string, create bool) (File, error) {
	flag := os.O_RDWR
	if create {
		flag |= os.O_CREATE
	}
	f, err := os.OpenFile(o.path(path), flag, 0o644)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (o OSFS) Remove(path string) error {
	err := retryTransient(func() error { return os.Remove(o.path(path)) })
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (o OSFS) RemoveAll(dir string) error {
	return retryTransient(func() error { return os.RemoveAll(o.path(dir)) })
}

func (o OSFS) Rename(oldPath, newPath string) error {
	return retryTransient(func() error { return os.Rename(o.path(oldPath), o.path(newPath)) })
}

// SyncDir fsyncs a directory so that entries created, renamed or removed in it
// survive a crash. On Windows it does nothing: Go's standard library offers no way
// to flush a directory there. Whether a new or renamed entry survives a power cut
// on Windows therefore rests on the file system's own metadata journalling, which
// this project has not tested (DESIGN.md 4.3).
func (o OSFS) SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(o.path(dir))
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}

type osFile struct{ f *os.File }

func (o osFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := o.f.ReadAt(p, off)
	if err == io.EOF && n == len(p) {
		err = nil
	}
	return n, err
}
func (o osFile) WriteAt(p []byte, off int64) (int, error) { return o.f.WriteAt(p, off) }
func (o osFile) Truncate(size int64) error                { return o.f.Truncate(size) }
func (o osFile) Sync() error                              { return o.f.Sync() }
func (o osFile) Close() error                             { return o.f.Close() }
func (o osFile) Size() (int64, error) {
	st, err := o.f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}
