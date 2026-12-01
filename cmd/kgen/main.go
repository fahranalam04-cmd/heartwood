// Command kgen generates the kmsg codec from Kafka's JSON message definitions.
//
//	go run ./cmd/kgen -in protocol/definitions -own protocol/internal -out kmsg -pkg kmsg -table protocol/MESSAGES.md
//
// It rewrites every *.gen.go file in the output directory and removes generated
// files that no longer correspond to a definition, so the directory always matches
// the definitions exactly. CI runs it and fails if the tree changes.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/fahranalam04-cmd/heartwood/internal/kgen"
)

func main() {
	in := flag.String("in", "protocol/definitions", "directory of Apache Kafka's JSON message definitions")
	own := flag.String("own", "", "directory of Heartwood's own definitions in the same language (optional)")
	extra := flag.String("extra", "", "a further directory of Apache Kafka definitions (optional)")
	out := flag.String("out", "kmsg", "output directory")
	pkg := flag.String("pkg", "kmsg", "Go package name")
	table := flag.String("table", "", "also write a Markdown table of all definitions to this file")
	fill := flag.Bool("fill", true, "also generate fill_gen_test.go for the round-trip property tests")
	flag.Parse()
	if err := run(*in, *extra, *own, *out, *pkg, *table, *fill); err != nil {
		fmt.Fprintln(os.Stderr, "kgen:", err)
		os.Exit(1)
	}
}

func run(in, extra, own, out, pkg, table string, fill bool) error {
	msgs, err := kgen.LoadDir(in, false)
	if err != nil {
		return err
	}
	if extra != "" {
		more, err := kgen.LoadDir(extra, false)
		if err != nil {
			return err
		}
		msgs = append(msgs, more...)
	}
	if own != "" {
		more, err := kgen.LoadDir(own, true)
		if err != nil {
			return err
		}
		msgs = append(msgs, more...)
	}
	if len(msgs) == 0 {
		return fmt.Errorf("no definitions found in %s", in)
	}
	if err := kgen.CheckNames(msgs); err != nil {
		return err
	}
	want := map[string]bool{}
	write := func(name string, data []byte) error {
		want[name] = true
		return os.WriteFile(filepath.Join(out, name), data, 0o644)
	}
	structs := 0
	for _, m := range msgs {
		if m.Valid.IsNone() {
			continue
		}
		src, err := kgen.EmitMessage(pkg, m)
		if err != nil {
			return err
		}
		if err := write(kgen.FileName(m), src); err != nil {
			return err
		}
		structs += len(m.Structs)
	}
	if kgen.HasAPIs(msgs) {
		reg, err := kgen.EmitRegistry(pkg, msgs)
		if err != nil {
			return err
		}
		if err := write("registry.gen.go", reg); err != nil {
			return err
		}
	}
	if fill {
		src, err := kgen.EmitFill(pkg, msgs)
		if err != nil {
			return err
		}
		if err := write("fill_gen_test.go", src); err != nil {
			return err
		}
	}
	old, _ := filepath.Glob(filepath.Join(out, "*.gen.go"))
	for _, o := range old {
		if !want[filepath.Base(o)] {
			if err := os.Remove(o); err != nil {
				return err
			}
		}
	}
	if table != "" {
		t, err := kgen.EmitTable(msgs)
		if err != nil {
			return err
		}
		if err := os.WriteFile(table, t, 0o644); err != nil {
			return err
		}
	}
	fmt.Printf("kgen: %d definitions, %d structs -> %s\n", len(msgs), structs, strings.ReplaceAll(out, "\\", "/"))
	return nil
}
