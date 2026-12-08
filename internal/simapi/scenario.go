package simapi

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
)

// Timed is a call made when the run reaches a virtual time.
type Timed struct {
	AtMs int64           `json:"at_ms"`
	Op   string          `json:"op"`
	Args json.RawMessage `json:"args,omitempty"`
}

// Scenario is a scripted session: calls at fixed virtual times, the run advanced
// between them in slices of a chosen size, then finished. The same scenario cut
// into different slice sizes must give the same run.
type Scenario struct {
	Name     string  `json:"name"`
	Seed     string  `json:"seed"`
	Profile  string  `json:"profile"`
	Plant    string  `json:"plant,omitempty"`
	Script   []Timed `json:"script,omitempty"`
	EndMs    int64   `json:"end_ms,omitempty"`     // advance to this time, then finish
	RunToEnd bool    `json:"run_to_end,omitempty"` // instead: the profile's own whole run
	SlicesMs []int64 `json:"slices_ms,omitempty"`
	// ExpectHash, if set, is the final hash the run must have (for whole runs, the
	// one pinned in internal/sim/golden_test.go).
	ExpectHash string `json:"expect_hash,omitempty"`
	// ExpectInvariant, if set, is an invariant the checker must report broken.
	ExpectInvariant string `json:"expect_invariant,omitempty"`
}

// Inputs is the input log the scenario expands to with a slice size.
func (sc Scenario) Inputs(sliceMs int64) []Input {
	if sc.RunToEnd {
		return []Input{{Op: "run_to_end"}}
	}
	script := append([]Timed(nil), sc.Script...)
	sort.SliceStable(script, func(i, j int) bool { return script[i].AtMs < script[j].AtMs })
	var out []Input
	var t int64
	advance := func(to int64) {
		for t < to {
			d := min(sliceMs, to-t)
			out = append(out, Input{Op: "run", Args: json.RawMessage(fmt.Sprintf(`{"ms":%d}`, d))})
			t += d
		}
	}
	for _, c := range script {
		advance(c.AtMs)
		out = append(out, Input{Op: c.Op, Args: c.Args})
	}
	advance(sc.EndMs)
	return append(out, Input{Op: "finish"})
}

// Slices are the slice sizes the scenario is run with (one, for a whole run).
func (sc Scenario) Slices() []int64 {
	if sc.RunToEnd || len(sc.SlicesMs) == 0 {
		return []int64{0}
	}
	return sc.SlicesMs
}

// LoadScenarios reads a scenario file.
func LoadScenarios(path string) ([]Scenario, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []Scenario
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, fmt.Errorf("%s: %v", path, err)
	}
	return out, nil
}

// Played is one scenario played at one slice size: every input with the result
// it got, and the verdict. The browser build's test replays Inputs and must get
// Results byte for byte.
type Played struct {
	Name     string            `json:"name"`
	Seed     string            `json:"seed"`
	Profile  string            `json:"profile"`
	Plant    string            `json:"plant,omitempty"`
	SliceMs  int64             `json:"slice_ms"`
	Inputs   []Input           `json:"inputs"`
	Results  []json.RawMessage `json:"results"`
	Verdict  json.RawMessage   `json:"verdict"`
	Hash     string            `json:"hash"`
	Events   int               `json:"events"`
	Passed   bool              `json:"passed"`
	Broken   []string          `json:"invariants_broken"`
	Problems []string          `json:"problems,omitempty"` // expectations not met
}

// Play runs a scenario at one slice size.
func Play(sc Scenario, sliceMs int64) (Played, error) {
	p := Played{Name: sc.Name, Seed: sc.Seed, Profile: sc.Profile, Plant: sc.Plant, SliceMs: sliceMs, Inputs: sc.Inputs(sliceMs)}
	s, err := New(sc.Seed, sc.Profile, sc.Plant)
	if err != nil {
		return p, err
	}
	for i, in := range p.Inputs {
		res, err := s.Call(in.Op, in.Args)
		if err != nil {
			return p, fmt.Errorf("%s, input %d (%s): %v", sc.Name, i, in.Op, err)
		}
		p.Results = append(p.Results, res)
	}
	p.Verdict, err = s.Call("verdict", nil)
	if err != nil {
		return p, err
	}
	var v Verdict
	if err := json.Unmarshal(p.Verdict, &v); err != nil {
		return p, err
	}
	p.Hash, p.Events, p.Passed = v.Hash, v.Stats.Events, v.Passed
	seen := map[string]bool{}
	note := func(text string) {
		inv, _, _ := strings.Cut(text, ":")
		if !seen[inv] {
			seen[inv] = true
			p.Broken = append(p.Broken, inv)
		}
	}
	for _, f := range v.Flags {
		note(f.Text)
	}
	for _, text := range v.Violations {
		note(text)
	}
	sort.Strings(p.Broken)
	if p.Broken == nil {
		p.Broken = []string{}
	}
	if sc.ExpectHash != "" && p.Hash != sc.ExpectHash {
		p.Problems = append(p.Problems, fmt.Sprintf("hash %s, expected %s", p.Hash, sc.ExpectHash))
	}
	if sc.ExpectInvariant != "" && !seen[sc.ExpectInvariant] {
		p.Problems = append(p.Problems, fmt.Sprintf("invariant %s was expected to be reported broken; broken: %v", sc.ExpectInvariant, p.Broken))
	}
	if sc.ExpectInvariant == "" && !p.Passed {
		p.Problems = append(p.Problems, fmt.Sprintf("the run was expected to pass; invariants broken: %v", p.Broken))
	}
	return p, nil
}

// PlayAll plays every scenario at every slice size and checks that the slice
// sizes of one scenario agree on the final hash.
func PlayAll(scenarios []Scenario) ([]Played, []string, error) {
	var out []Played
	var problems []string
	for _, sc := range scenarios {
		first := ""
		for _, slice := range sc.Slices() {
			p, err := Play(sc, slice)
			if err != nil {
				return out, problems, err
			}
			if first == "" {
				first = p.Hash
			} else if p.Hash != first {
				p.Problems = append(p.Problems, fmt.Sprintf("slices of %d ms end in hash %s, the first slice size in %s", slice, p.Hash, first))
			}
			for _, pr := range p.Problems {
				problems = append(problems, fmt.Sprintf("%s (slices %d ms): %s", sc.Name, slice, pr))
			}
			out = append(out, p)
		}
	}
	return out, problems, nil
}
