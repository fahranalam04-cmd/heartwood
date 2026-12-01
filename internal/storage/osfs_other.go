//go:build !windows

//detlint:host

package storage

// retryTransient exists for Windows, where another process's open handle can
// make a rename or removal fail for a moment (osfs_windows.go). Elsewhere open
// handles do not block either, so the operation is simply run.
func retryTransient(op func() error) error { return op() }
