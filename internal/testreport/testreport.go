// Package testreport lets tests write their headline numbers into the JSON files
// under reports/, so that every number quoted in the README traces to a file a
// script produced. It does nothing unless HEARTWOOD_REPORT_DIR is set, which
// scripts/reports.sh does; an ordinary `go test` run writes no files.
package testreport

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

// Section stores value under key `section` in $HEARTWOOD_REPORT_DIR/<file>.json,
// keeping the file's other sections, and refreshes its meta block.
func Section(t testing.TB, file, section string, value any) {
	dir := os.Getenv("HEARTWOOD_REPORT_DIR")
	if dir == "" {
		return
	}
	path := filepath.Join(dir, file+".json")
	doc := map[string]any{}
	if raw, err := os.ReadFile(path); err == nil {
		json.Unmarshal(raw, &doc)
	}
	doc[section] = value
	doc["meta"] = map[string]any{
		"date":       time.Now().UTC().Format(time.RFC3339),
		"machine":    os.Getenv("HEARTWOOD_MACHINE"),
		"os":         runtime.GOOS + "/" + runtime.GOARCH,
		"cpus":       runtime.NumCPU(),
		"go":         runtime.Version(),
		"git_commit": os.Getenv("HEARTWOOD_GIT_COMMIT"),
		"git_dirty":  os.Getenv("HEARTWOOD_GIT_DIRTY"),
		"command":    os.Getenv("HEARTWOOD_COMMAND"),
		"written_by": "go test, through internal/testreport",
	}
	out, _ := json.MarshalIndent(doc, "", "  ")
	if err := os.WriteFile(path, append(out, '\n'), 0o644); err != nil {
		t.Fatalf("writing report %s: %v", path, err)
	}
}
