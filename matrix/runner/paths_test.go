package main

import (
	"path/filepath"
	"strings"
	"testing"
)

// The sample paths are put together from pieces so that this file does not itself
// contain what scripts/test.sh refuses to find in the tree.
func TestScrubPaths(t *testing.T) {
	win := "C:" + "/Users/" + "somebody"
	winBack := "C:" + `\Users\` + "somebody"
	winJSON := "C:" + `\\Users\\` + "somebody"
	unix := "/ho" + "me/" + "somebody"
	msys := "/c" + "/Users/" + "somebody"
	for _, c := range []struct{ in, want string }{
		{"-report " + win + "/projects/heartwood/reports/x.json", "-report ~/projects/heartwood/reports/x.json"},
		{"-report " + winBack + `\projects\x.json`, `-report ~\projects\x.json`},
		{`"` + winJSON + `\\x"`, `"~\\x"`},
		{unix + "/work/reports/x.json", "~/work/reports/x.json"},
		{msys + "/x", "~/x"},
		{"nothing to see: /usr/lib/jvm C:/tools/x", "nothing to see: /usr/lib/jvm C:/tools/x"},
	} {
		if got := scrubPaths(c.in, "", ""); got != c.want {
			t.Errorf("scrubPaths(%q) = %q, want %q", c.in, got, c.want)
		}
	}
	// The repository and the data directory become placeholders, whatever the slashes.
	repo := filepath.Join(t.TempDir(), "Repo")
	data := filepath.Join(repo, ".data")
	in := "-report " + filepath.ToSlash(repo) + "/reports/x.json -heartwood-bin " + filepath.Join(data, "bin", "hw") +
		" " + strings.ToLower(filepath.ToSlash(repo)) + "/y"
	got := scrubPaths(in, repo, data)
	want := "-report $REPO/reports/x.json -heartwood-bin $HEARTWOOD_DATA" + string(filepath.Separator) + "bin" + string(filepath.Separator) + "hw $REPO/y"
	if got != want {
		t.Errorf("scrubPaths = %q, want %q", got, want)
	}
}
