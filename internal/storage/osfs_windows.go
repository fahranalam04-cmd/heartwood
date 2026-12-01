//detlint:host

package storage

import (
	"errors"
	"syscall"
	"time"
)

// On Windows a file cannot be renamed or removed while any process holds it open
// without delete sharing, and other processes do open files they have no business
// with: virus scanners and indexers look at a file moments after it is written. A
// rename that follows a write by microseconds can therefore fail with a sharing
// violation through no fault of this process. Measured on the development
// machine with a bare write, sync, close, rename loop and none of Heartwood's
// code: 1 failure in 4000 on each of two disks, every one succeeding when tried
// again (within 3 ms on one disk, 160 ms on the other). See docs/BUILD_NOTES.md.
//
// Go's own toolchain handles the same thing the same way (cmd/go/internal/robustio).
// The wait is bounded: a file that stays locked is a real error, and is reported.
const (
	transientWait = 2 * time.Second

	errnoAccessDenied     = syscall.Errno(5)  // ERROR_ACCESS_DENIED
	errnoSharingViolation = syscall.Errno(32) // ERROR_SHARING_VIOLATION
)

// retryTransient runs op, trying again for a bounded time while it fails with one
// of the two errors another process's open handle causes.
func retryTransient(op func() error) error {
	deadline := time.Now().Add(transientWait)
	for pause := time.Millisecond; ; pause = min(2*pause, 50*time.Millisecond) {
		err := op()
		if err == nil || time.Now().After(deadline) ||
			!(errors.Is(err, errnoAccessDenied) || errors.Is(err, errnoSharingViolation)) {
			return err
		}
		time.Sleep(pause)
	}
}
