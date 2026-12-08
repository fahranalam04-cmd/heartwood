package main

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLogTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.log")
	var b strings.Builder
	for i := 1; i <= 100; i++ {
		fmt.Fprintf(&b, "line %d\n", i)
	}
	os.WriteFile(path, []byte(b.String()), 0o644)
	got, err := logTail(path, 3, 1<<20)
	if err != nil || got != "line 98\nline 99\nline 100" {
		t.Fatalf("last 3 lines: %q, %v", got, err)
	}
	// A byte limit that cuts a line drops the partial line.
	got, _ = logTail(path, 50, 12)
	if got != "line 100" {
		t.Fatalf("byte-limited tail: %q", got)
	}
	if _, err := logTail(filepath.Join(t.TempDir(), "missing.log"), 3, 100); err == nil {
		t.Fatal("a missing log gave no error")
	}
}

// The probe must fail, naming the port, when the port is taken, and pass when it
// is free.
func TestCheckPortsFree(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	err = checkPortsFree(addr)
	if err == nil || !strings.Contains(err.Error(), addr) {
		t.Fatalf("a held port was not reported by name: %v", err)
	}
	ln.Close()
	if err := checkPortsFree(addr); err != nil {
		t.Fatalf("a free port was reported busy: %v", err)
	}
}

// A process that exits during start-up is reported with the end of its logs.
func TestStartupExitCarriesLogTail(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "node.log")
	var lg strings.Builder
	lg.WriteString("starting\nERROR listen tcp 127.0.0.1:1: bind: address already in use\n")
	for i := 0; i < 100; i++ {
		lg.WriteString("INFO shutting down\n") // pushes the reason out of the last 40 lines
	}
	os.WriteFile(logPath, []byte(lg.String()), 0o644)
	cmd := exec.Command(os.Args[0], "-test.run=^$") // exits at once
	pr, err := startProc(cmd)
	if err != nil {
		t.Fatal(err)
	}
	pr.logs = []string{logPath, filepath.Join(dir, "server.log")}
	<-pr.done
	err = waitPort(t.Context(), pr, "127.0.0.1:1", time.Second)
	msg := fmt.Sprint(err)
	for _, want := range []string{"exited during start-up", "address already in use", "server.log"} {
		if !strings.Contains(msg, want) {
			t.Errorf("start-up error lacks %q:\n%s", want, msg)
		}
	}
}
