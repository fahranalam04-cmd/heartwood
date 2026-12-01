//go:build !windows

package server

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

// lockDir takes exclusive ownership of a data directory with flock on its LOCK
// file. The kernel releases it when the process ends, however it ends, so a hard
// kill never leaves a stale lock.
func lockDir(dir string) (io.Closer, error) {
	f, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("data directory %s is in use by another heartwood process (%v)", dir, err)
	}
	return f, nil
}
