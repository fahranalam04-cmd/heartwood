package server

import (
	"fmt"
	"io"
	"path/filepath"
	"syscall"
	"time"
)

type dirLock struct{ h syscall.Handle }

func (l dirLock) Close() error { return syscall.CloseHandle(l.h) }

// lockDir takes exclusive ownership of a data directory by opening its LOCK file
// with no sharing. The operating system releases it when the process ends, however
// it ends, so a hard kill never leaves a stale lock.
func lockDir(dir string) (io.Closer, error) {
	path, err := syscall.UTF16PtrFromString(filepath.Join(dir, "LOCK"))
	if err != nil {
		return nil, err
	}
	open := func() (syscall.Handle, error) {
		return syscall.CreateFile(path, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
			syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	}
	h, err := open()
	// A scanner or indexer may have the file open for a moment after the previous
	// owner closed it (see storage/osfs_windows.go). Another heartwood process
	// holds it for good, so a short wait tells the two apart.
	for wait := time.Millisecond; err == syscall.Errno(32) && wait < 600*time.Millisecond; wait *= 2 {
		time.Sleep(wait)
		h, err = open()
	}
	if err != nil {
		return nil, fmt.Errorf("data directory %s is in use by another heartwood process (%v)", dir, err)
	}
	return dirLock{h}, nil
}
