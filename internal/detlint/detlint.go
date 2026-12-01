// Package detlint checks the rules that keep Heartwood's core deterministic
// (docs/DESIGN.md 2.2). It is a static check over the source of a package:
//
//   - no import of a package that reaches the outside world or the scheduler
//     (time, net, os, sync, math/rand, crypto/rand, runtime, ...);
//   - no go statement, no select, no channel;
//   - no range over a map, unless the line carries a "detlint:ordered" comment
//     saying why the iteration order cannot leak into behaviour.
//
// A file may opt out with a "//detlint:host" comment before its package clause:
// that is for the one file in the storage package that is the real disk.
//
// The dynamic half of the argument is the determinism test in internal/core, which
// runs the same seeded workload twice and compares hashes. This is the static half:
// it rules out the constructs that would make such a test pass by luck.
package detlint

import (
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// forbidden lists the imports a deterministic package may not have, with the reason.
var forbidden = map[string]string{
	"time":         "reads the wall clock; time arrives on events",
	"net":          "talks to the network; messages arrive as events",
	"net/http":     "talks to the network",
	"os":           "touches the file system and environment; disk access goes through storage.FS",
	"os/exec":      "starts processes",
	"os/signal":    "receives signals",
	"io/ioutil":    "touches the file system",
	"sync":         "implies shared-memory concurrency; the core is single-threaded",
	"sync/atomic":  "implies shared-memory concurrency",
	"math/rand":    "global random source; use the node's seeded generator",
	"math/rand/v2": "global random source; use the node's seeded generator",
	"crypto/rand":  "operating-system randomness",
	"runtime":      "exposes the scheduler and the machine",
	"unsafe":       "can observe addresses, which differ between runs",
	"context":      "carries deadlines and cancellation from outside the event model",
	"log":          "writes to the process's output; diagnostics go through the Logf hook",
	"log/slog":     "writes to the process's output; diagnostics go through the Logf hook",
}

// Finding is one violation.
type Finding struct {
	Pos  token.Position
	Rule string
	Text string
}

func (f Finding) String() string {
	return fmt.Sprintf("%s:%d: [%s] %s", filepath.Base(f.Pos.Filename), f.Pos.Line, f.Rule, f.Text)
}

// One file set and one importer are shared by every Check call, so the standard
// library is type-checked once, not once per package.
var (
	fset     = token.NewFileSet()
	imported = importer.ForCompiler(fset, "source", nil)
)

// Check analyses the non-test Go files of the package in dir.
func Check(dir string) ([]Finding, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []*ast.File
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.ParseComments)
		if err != nil {
			return nil, err
		}
		if isHostFile(f) {
			continue
		}
		files = append(files, f)
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("detlint: no Go files to check in %s", dir)
	}
	var findings []Finding
	add := func(pos token.Pos, rule, format string, args ...any) {
		findings = append(findings, Finding{fset.Position(pos), rule, fmt.Sprintf(format, args...)})
	}

	// Type information is needed to tell a range over a map from any other range.
	// The "source" importer type-checks dependencies from their source, so the
	// check needs no build cache.
	info := &types.Info{Types: map[ast.Expr]types.TypeAndValue{}}
	conf := types.Config{Importer: imported, Error: func(error) {}}
	if _, err := conf.Check(files[0].Name.Name, fset, files, info); err != nil && len(info.Types) == 0 {
		return nil, fmt.Errorf("detlint: type-checking %s: %w", dir, err)
	}

	for _, f := range files {
		ordered := map[int]bool{} // lines carrying a detlint:ordered comment
		for _, cg := range f.Comments {
			for _, c := range cg.List {
				if strings.Contains(c.Text, "detlint:ordered") {
					ordered[fset.Position(c.Pos()).Line] = true
				}
			}
		}
		for _, imp := range f.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if why, bad := forbidden[path]; bad {
				add(imp.Pos(), "import", "import of %q: %s", path, why)
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.GoStmt:
				add(x.Pos(), "go", "go statement: the core starts no goroutines")
			case *ast.SelectStmt:
				add(x.Pos(), "select", "select statement: its choice among ready cases is random")
			case *ast.ChanType:
				add(x.Pos(), "chan", "channel type: the core does not communicate by channels")
			case *ast.RangeStmt:
				tv, ok := info.Types[x.X]
				if !ok {
					add(x.Pos(), "range", "range over an expression whose type could not be determined")
					break
				}
				if _, isMap := tv.Type.Underlying().(*types.Map); isMap && !ordered[fset.Position(x.Pos()).Line] {
					add(x.Pos(), "map-range", "range over a map: iteration order is random; iterate a slice or sorted keys, or mark the line detlint:ordered with the reason")
				}
			}
			return true
		})
	}
	sort.Slice(findings, func(i, j int) bool {
		a, b := findings[i].Pos, findings[j].Pos
		if a.Filename != b.Filename {
			return a.Filename < b.Filename
		}
		return a.Line < b.Line
	})
	return findings, nil
}

func isHostFile(f *ast.File) bool {
	for _, cg := range f.Comments {
		if cg.Pos() > f.Package {
			break
		}
		for _, c := range cg.List {
			if strings.HasPrefix(c.Text, "//detlint:host") {
				return true
			}
		}
	}
	return false
}
