package detlint

import (
	"strings"
	"testing"
)

// The packages that make up the deterministic core. A package joins this list
// when behaviour-deciding code moves into it.
var corePackages = []string{
	"../core",
	"../storage",
	"../record",
	"../../kmsg",
	"../sim",
}

func TestCoreIsDeterministicBySource(t *testing.T) {
	for _, dir := range corePackages {
		findings, err := Check(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range findings {
			t.Errorf("%s: %s", dir, f)
		}
	}
}

// TestCheckerSeesViolations is the negative control: a package that breaks every
// rule must be reported for every rule, and the one justified map range must not be.
func TestCheckerSeesViolations(t *testing.T) {
	findings, err := Check("testdata/bad")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, f := range findings {
		seen[f.Rule]++
		if strings.Contains(f.Text, "commutative") {
			t.Errorf("flagged the justified range: %s", f)
		}
	}
	want := map[string]int{"import": 4, "go": 1, "select": 1, "chan": 1, "map-range": 1}
	for rule, n := range want {
		if seen[rule] != n {
			t.Errorf("rule %q fired %d times on testdata/bad, want %d; findings: %v", rule, seen[rule], n, findings)
		}
	}
}
