package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestRenameWaitsOutABriefForeignHandle reproduces, deliberately, what a virus
// scanner does by accident: something else holds the just-written file open
// (without delete sharing, which is what os.Open gives) at the moment of the
// rename. The atomic write must succeed once the handle goes away, and must still
// report an error if it never does.
func TestRenameWaitsOutABriefForeignHandle(t *testing.T) {
	dir := t.TempDir()
	fs := OSFS{Root: dir}
	if err := WriteFileAtomic(fs, "", "target", []byte("old")); err != nil {
		t.Fatal(err)
	}
	// A foreign handle on the destination, released after 150 ms.
	held, err := os.Open(filepath.Join(dir, "target"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "target"), filepath.Join(dir, "elsewhere")); err == nil {
		t.Skip("this Windows version lets an open file be renamed; nothing to test")
	}
	go func() {
		time.Sleep(150 * time.Millisecond)
		held.Close()
	}()
	began := time.Now()
	if err := WriteFileAtomic(fs, "", "target", []byte("new")); err != nil {
		t.Fatalf("atomic write failed although the foreign handle was released after 150 ms: %v", err)
	}
	if waited := time.Since(began); waited < 100*time.Millisecond {
		t.Fatalf("the rename succeeded after %v, before the handle was released: the test is not testing anything", waited)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "target")); string(got) != "new" {
		t.Fatalf("contents %q", got)
	}
	// A handle that is never released: the error must surface, after the bounded wait.
	held, err = os.Open(filepath.Join(dir, "target"))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	began = time.Now()
	if err := WriteFileAtomic(fs, "", "target", []byte("never")); err == nil {
		t.Fatal("rename over a permanently held file reported success")
	}
	// Only a lower bound: how long the machine takes beyond the bound is not this
	// test's business, and an upper bound on wall-clock time is how tests go flaky.
	if waited := time.Since(began); waited < transientWait {
		t.Fatalf("gave up after %v, before the bound of %v", waited, transientWait)
	}
}
