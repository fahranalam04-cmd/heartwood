// Package storage is Heartwood's log storage engine: a segmented, indexed,
// crash-recoverable log of Kafka record batches, plus the disk abstraction it is
// written against.
//
// The engine never touches the operating system directly. It is handed an FS, which
// in the real server is a directory on disk (OSFS) and in tests and the simulator
// is MemFS, an in-memory disk that knows which bytes have been synced and can
// "crash", losing or tearing the rest. That is what lets recovery be tested at
// arbitrary crash points, and it is the disk leg of the deterministic core.
package storage

import (
	"errors"
)

// FS is the disk as the storage engine sees it. Paths use forward slashes and are
// relative to the FS root.
type FS interface {
	// MkdirAll creates a directory and any missing parents.
	MkdirAll(dir string) error
	// ReadDir returns the names in a directory, sorted. A missing directory is empty.
	ReadDir(dir string) ([]string, error)
	// Open opens a file for reading and writing, creating it if create is set.
	Open(path string, create bool) (File, error)
	// Remove deletes a file. Removing a missing file is not an error.
	Remove(path string) error
	// RemoveAll deletes a directory and everything in it.
	RemoveAll(dir string) error
	// Rename atomically replaces newPath with oldPath.
	Rename(oldPath, newPath string) error
	// SyncDir makes the directory's entries (creations, renames, removals) durable.
	SyncDir(dir string) error
}

// File is an open file. Writes go to WriteAt; nothing is durable until Sync returns.
type File interface {
	ReadAt(p []byte, off int64) (int, error)
	WriteAt(p []byte, off int64) (int, error)
	Truncate(size int64) error
	Sync() error
	Size() (int64, error)
	Close() error
}

// ErrNotExist is returned by Open for a missing file when create is false.
var ErrNotExist = errors.New("storage: file does not exist")

// WriteFileAtomic replaces path with data so that after a crash the file holds
// either the old contents or the new, never a mixture: write a temporary file,
// sync it, rename it over the target, sync the directory.
func WriteFileAtomic(fs FS, dir, name string, data []byte) error {
	tmp := dir + "/" + name + ".tmp"
	f, err := fs.Open(tmp, true)
	if err != nil {
		return err
	}
	if err = f.Truncate(0); err == nil {
		_, err = f.WriteAt(data, 0)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := fs.Rename(tmp, dir+"/"+name); err != nil {
		return err
	}
	return fs.SyncDir(dir)
}

// ReadFile returns the whole contents of a file, or nil if it does not exist.
func ReadFile(fs FS, path string) ([]byte, error) {
	f, err := fs.Open(path, false)
	if errors.Is(err, ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	if size > 0 {
		if _, err := f.ReadAt(buf, 0); err != nil {
			return nil, err
		}
	}
	return buf, nil
}
