package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// Reports are committed and published, so nothing that goes into one may say where
// on somebody's machine the repository happened to live. scrubPaths replaces the
// repository root with $REPO, the data directory with $HEARTWOOD_DATA and whatever
// is left of a home directory with ~. Both slash styles are covered, and the
// comparison ignores case, as Windows does.
//
// scripts/normalise-reports.py applies the same rule to reports written before this
// existed, and scripts/test.sh refuses a tree in which a home directory path appears.

var homePath = regexp.MustCompile(`(?i)(?:[a-z]:[\\/]+users[\\/]+|/[a-z]/users/|/home/|/users/)[^\\/\s"']+`)

func scrubPaths(s, repo, data string) string {
	replace := func(s, dir, with string) string {
		if dir == "" {
			return s
		}
		abs, err := filepath.Abs(dir)
		if err != nil {
			return s
		}
		back := strings.ReplaceAll(filepath.ToSlash(abs), "/", `\`)
		// The last form is the backslash one as it looks inside a JSON string.
		for _, form := range []string{abs, filepath.ToSlash(abs), back, strings.ReplaceAll(back, `\`, `\\`)} {
			if len(form) < 2 {
				continue
			}
			s = regexp.MustCompile(`(?i)`+regexp.QuoteMeta(form)).ReplaceAllLiteralString(s, with)
		}
		return s
	}
	// The data directory first: by default it lies inside the repository.
	s = replace(s, data, "$HEARTWOOD_DATA")
	s = replace(s, repo, "$REPO")
	if home, err := os.UserHomeDir(); err == nil {
		s = replace(s, home, "~")
	}
	return homePath.ReplaceAllLiteralString(s, "~")
}

// scrubRepo and scrubData are what writeReport removes; main sets them.
var scrubRepo, scrubData string

// writeReport is the one place a report reaches the disk.
func writeReport(path string, doc any) error {
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	out = []byte(scrubPaths(string(out), scrubRepo, scrubData))
	return os.WriteFile(path, append(out, 10), 0o644)
}
