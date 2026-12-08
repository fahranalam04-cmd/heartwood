package simapi

import (
	"encoding/json"
	"strings"
	"testing"
)

const scenarioFile = "../../web/test/scenarios.json"

// TestScenarios plays every scenario natively: whole runs must match the hashes
// pinned before the simulator learned to trace (so tracing changes nothing), the
// slice sizes of one scenario must agree, and each scenario must pass or report the
// invariant it expects.
func TestScenarios(t *testing.T) {
	scenarios, err := LoadScenarios(scenarioFile)
	if err != nil {
		t.Fatal(err)
	}
	played, problems, err := PlayAll(scenarios)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range played {
		t.Logf("%-50s slices %4d ms: %3d inputs, %6d events, hash %s, broken %v", p.Name, p.SliceMs, len(p.Inputs), p.Events, p.Hash, p.Broken)
	}
	for _, pr := range problems {
		t.Error(pr)
	}
}

// TestReadsChangeNothing: the same inputs with every read call made between them
// give the same run as with none.
func TestReadsChangeNothing(t *testing.T) {
	scenarios, err := LoadScenarios(scenarioFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, sc := range scenarios {
		if sc.RunToEnd {
			continue
		}
		inputs := sc.Inputs(250)
		quiet, err := Replay(sc.Seed, sc.Profile, sc.Plant, inputs)
		if err != nil {
			t.Fatal(err)
		}
		busy, err := New(sc.Seed, sc.Profile, sc.Plant)
		if err != nil {
			t.Fatal(err)
		}
		reads := []struct{ op, args string }{
			{"state", `{"messages":1000}`}, {"events", `{"since":0,"limit":100000}`}, {"ops", `{"limit":100000}`},
			{"verdict", ""}, {"info", ""}, {"inputs", ""},
			{"log", `{"node":1,"group":"sim-data-0"}`}, {"log", `{"node":2,"group":"metadata"}`},
		}
		for _, in := range inputs {
			if _, err := busy.Call(in.Op, in.Args); err != nil {
				t.Fatal(err)
			}
			for _, r := range reads {
				// A log read of a node that is down is refused; that is fine.
				busy.Call(r.op, json.RawMessage(r.args))
			}
		}
		if a, b := quiet.World().Result().Hash, busy.World().Result().Hash; a != b || a == 0 {
			t.Errorf("%s: reads changed the run: hash %x without them, %x with them", sc.Name, a, b)
		}
	}
}

// TestInputLogReplays: a session's own input log, replayed into a new session,
// gives the same run; a failed call is not in the log.
func TestInputLogReplays(t *testing.T) {
	s, err := New("11", "manual-5", "")
	if err != nil {
		t.Fatal(err)
	}
	calls := []struct{ op, args string }{
		{"run", `{"ms":400}`}, {"crash", `{"node":4,"mode":"torn"}`}, {"step", `{"n":300}`},
		{"crash", `{"node":4}`}, // refused: already down
		{"partition", `{"nodes":[1,2],"one_way":true}`}, {"run", `{"ms":333,"max_events":2000}`},
		{"stall_clock", `{"node":5,"ms":900}`}, {"slow_disk", `{"node":3,"ms":120}`}, {"run", `{"ms":700}`},
		{"heal", ""}, {"restart", `{"node":4}`}, {"network", `{"drop_pct":10,"dup_pct":10,"max_delay_ms":30}`},
		{"run", `{"ms":900}`}, {"finish", ""},
	}
	refused := 0
	for _, c := range calls {
		if _, err := s.Call(c.op, json.RawMessage(c.args)); err != nil {
			refused++
			if !strings.Contains(err.Error(), "already down") {
				t.Errorf("%s %s: %v", c.op, c.args, err)
			}
		}
	}
	if refused != 1 || len(s.Inputs()) != len(calls)-1 {
		t.Fatalf("%d refused, %d inputs logged of %d calls", refused, len(s.Inputs()), len(calls))
	}
	r, err := Replay("11", "manual-5", "", s.Inputs())
	if err != nil {
		t.Fatal(err)
	}
	if a, b := s.World().Result().Hash, r.World().Result().Hash; a != b {
		t.Errorf("replaying the input log gives hash %x, the session had %x", b, a)
	}
	for _, op := range []string{"step", "run", "run_to_end", "finish", "heal"} {
		if _, err := s.Call(op, json.RawMessage(`{"ms":10}`)); err == nil {
			t.Errorf("%s after finish was accepted", op)
		}
	}
	if len(s.Inputs()) != len(calls)-1 {
		t.Errorf("calls refused after finish were logged")
	}
	v, _ := s.Call("verdict", nil)
	if !strings.Contains(string(v), `"finished":true`) {
		t.Errorf("verdict after finish: %.200s", v)
	}
}

// TestBadCalls: what is refused is refused with a message, not a panic.
func TestBadCalls(t *testing.T) {
	if _, err := New("-1", "manual-3", ""); err == nil {
		t.Error("a negative seed was accepted")
	}
	if _, err := New("1", "no-such", ""); err == nil {
		t.Error("an unknown profile was accepted")
	}
	if _, err := New("1", "manual-3", "no-such"); err == nil {
		t.Error("an unknown planted bug was accepted")
	}
	s, _ := New("18446744073709551615", "manual-3", "map-order")
	for _, c := range []struct{ op, args string }{
		{"crash", `{"node":9}`}, {"crash", `{"node":1,"mode":"gentle"}`}, {"restart", `{"node":1}`}, {"run", `{"ms":0}`},
		{"partition", `{"nodes":[0]}`}, {"network", `{"drop_pct":101,"max_delay_ms":5}`}, {"nonsense", ""}, {"step", `{"n":"x"}`},
	} {
		if _, err := s.Call(c.op, json.RawMessage(c.args)); err == nil {
			t.Errorf("%s %s was accepted", c.op, c.args)
		}
	}
	if len(s.Inputs()) != 0 {
		t.Errorf("refused calls were logged: %v", s.Inputs())
	}
}
