// Package simapi is the interactive face of the simulator: a Session wraps one
// simulated cluster and answers calls named by a string with JSON arguments and a
// JSON result. The browser build (cmd/simwasm) exposes exactly this dispatch to
// JavaScript, and the native runner (cmd/simreplay) drives the same dispatch, so
// a session's input log replayed in either gives the same run (web/API.md).
//
// Calls that change the run are recorded in the session's input log; calls that
// only read are not, and must not change anything (TestReadsChangeNothing).
package simapi

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/sim"
)

// Manual profiles have clients but no scheduled faults: every fault comes from
// the user.
var (
	Manual3 = sim.Profile{Name: "manual-3", Nodes: 3, RunMs: 10_000, Partitions: 2, Producers: 4, Committers: 2, MaxDelayMs: 5}
	Manual5 = sim.Profile{Name: "manual-5", Nodes: 5, RunMs: 10_000, Partitions: 2, Producers: 4, Committers: 2, MaxDelayMs: 5}
)

// Profiles are the cluster profiles a session can start from: the two manual
// ones, the calm baseline and the campaign's four.
func Profiles() []sim.Profile {
	return append([]sim.Profile{Manual3, Manual5, sim.Calm}, sim.Profiles...)
}

func profileByName(name string) (sim.Profile, bool) {
	for _, p := range Profiles() {
		if p.Name == name {
			return p, true
		}
	}
	return sim.Profile{}, false
}

// Input is one recorded call that changed the run.
type Input struct {
	Op   string          `json:"op"`
	Args json.RawMessage `json:"args,omitempty"`
}

// Session is one simulated cluster being driven by hand.
type Session struct {
	w       *sim.World
	seed    uint64
	profile sim.Profile
	plant   string
	inputs  []Input
}

// New starts a session: a cluster of the profile, every node booted, its clients
// about to begin, no event delivered yet. plant names a planted bug or is "".
func New(seed string, profile, plant string) (*Session, error) {
	s, err := strconv.ParseUint(seed, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("the seed must be an unsigned 64-bit decimal number: %q", seed)
	}
	prof, ok := profileByName(profile)
	if !ok {
		return nil, fmt.Errorf("no profile %q", profile)
	}
	var set func(*core.Config)
	if plant != "" {
		p, ok := sim.PlantByName(plant)
		if !ok {
			return nil, fmt.Errorf("no planted bug %q", plant)
		}
		set = p.Set
	}
	w := sim.NewWorld(prof, s, set)
	w.Trace()
	return &Session{w: w, seed: s, profile: prof, plant: plant}, nil
}

// Replay starts a session and applies an input log to it.
func Replay(seed, profile, plant string, inputs []Input) (*Session, error) {
	s, err := New(seed, profile, plant)
	if err != nil {
		return nil, err
	}
	for i, in := range inputs {
		if _, err := s.Call(in.Op, in.Args); err != nil {
			return nil, fmt.Errorf("input %d (%s): %v", i, in.Op, err)
		}
	}
	return s, nil
}

// World is the simulated cluster (for tests and the native runner).
func (s *Session) World() *sim.World { return s.w }

// Inputs is the input log so far.
func (s *Session) Inputs() []Input { return s.inputs }

type args struct {
	N         int    `json:"n"`
	Ms        int64  `json:"ms"`
	MaxEvents int    `json:"max_events"`
	Node      int    `json:"node"`
	Nodes     []int  `json:"nodes"`
	Mode      string `json:"mode"`
	OneWay    bool   `json:"one_way"`
	DropPct   int    `json:"drop_pct"`
	DupPct    int    `json:"dup_pct"`
	MaxDelay  int64  `json:"max_delay_ms"`
	Since     int    `json:"since"`
	Limit     int    `json:"limit"`
	Messages  int    `json:"messages"`
	Group     string `json:"group"`
	From      int64  `json:"from"`
	Context   int    `json:"context"`
}

// Progress is what every call that changes the run returns: where the run is now.
type Progress struct {
	NowMs     int64  `json:"now_ms"`
	Events    int    `json:"events"`    // delivered since the start
	Delivered int    `json:"delivered"` // by this call
	Hash      string `json:"hash"`      // the running hash; after finish, the final one
	Finished  bool   `json:"finished"`
}

func (s *Session) progress(delivered int) Progress {
	p := Progress{NowMs: s.w.Now(), Events: s.w.EventCount(), Delivered: delivered, Finished: s.w.Finished(),
		Hash: fmt.Sprintf("%016x", s.w.RunningHash())}
	if s.w.Finished() {
		p.Hash = fmt.Sprintf("%016x", s.w.Result().Hash)
	}
	return p
}

// Call runs one named call with JSON arguments (nil or empty for none) and returns
// its JSON result.
func (s *Session) Call(op string, raw json.RawMessage) (json.RawMessage, error) {
	var a args
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &a); err != nil {
			return nil, fmt.Errorf("%s: arguments: %v", op, err)
		}
	}
	result, changes, err := s.dispatch(op, a)
	if err != nil {
		return nil, err
	}
	if changes {
		in := Input{Op: op}
		if len(raw) > 0 && string(raw) != "{}" && string(raw) != "null" {
			in.Args = append(json.RawMessage(nil), raw...)
		}
		s.inputs = append(s.inputs, in)
	}
	return json.Marshal(result)
}

func (s *Session) dispatch(op string, a args) (any, bool, error) {
	w := s.w
	before := w.EventCount()
	mutate := func(err error) (any, bool, error) {
		if err != nil {
			return nil, false, err
		}
		return s.progress(w.EventCount() - before), true, nil
	}
	switch op {
	case "step", "run", "run_to_end", "finish":
		if w.Finished() {
			return nil, false, fmt.Errorf("%s: the run is finished", op)
		}
	}
	switch op {
	// ---- calls that change the run
	case "step":
		if a.N <= 0 {
			a.N = 1
		}
		w.Step(a.N)
		return mutate(nil)
	case "run":
		if a.Ms <= 0 {
			return nil, false, fmt.Errorf("run: ms must be positive")
		}
		w.RunFor(a.Ms, a.MaxEvents)
		return mutate(nil)
	case "run_to_end":
		// The profile's own fault phase from wherever the run is, then the verdict:
		// with no other call before it, the same run as sim.Run.
		w.RunToEnd()
		return mutate(nil)
	case "finish":
		w.Finish()
		return mutate(nil)
	case "crash":
		return mutate(w.Crash(a.Node, a.Mode))
	case "restart":
		return mutate(w.Restart(a.Node))
	case "partition":
		return mutate(w.Partition(a.Nodes, a.OneWay))
	case "heal":
		return mutate(w.Heal())
	case "slow_disk":
		return mutate(w.SlowDisk(a.Node, a.Ms))
	case "stall_clock":
		return mutate(w.StallClock(a.Node, a.Ms))
	case "network":
		return mutate(w.SetNetwork(a.DropPct, a.DupPct, a.MaxDelay))

	// ---- calls that only read
	case "info":
		return s.info(), false, nil
	case "state":
		if a.Messages == 0 {
			a.Messages = 50
		}
		return w.Snapshot(a.Messages), false, nil
	case "events":
		if a.Limit <= 0 {
			a.Limit = 500
		}
		ev := w.Events(a.Since, a.Limit)
		if ev == nil {
			ev = []sim.TraceEvent{} // [] rather than null for the caller
		}
		next := a.Since
		if len(ev) > 0 {
			next = ev[len(ev)-1].Index
		}
		return map[string]any{"events": ev, "next": next, "total": w.EventCount()}, false, nil
	case "ops":
		if a.Limit <= 0 {
			a.Limit = 500
		}
		ops := w.Ops(a.Since, a.Limit)
		if ops == nil {
			ops = []sim.Op{}
		}
		pending := []int{}
		for _, o := range w.Ops(0, 1<<30) {
			if o.Pending {
				pending = append(pending, o.ID)
			}
		}
		return map[string]any{"ops": ops, "next": a.Since + len(ops), "pending": pending}, false, nil
	case "log":
		if a.Limit <= 0 {
			a.Limit = 200
		}
		recs, err := w.LogOf(a.Node, a.Group, a.From, a.Limit)
		if err != nil {
			return nil, false, err
		}
		if recs == nil {
			recs = []sim.LogRecord{}
		}
		return map[string]any{"node": a.Node, "group": a.Group, "records": recs}, false, nil
	case "verdict":
		if a.Context <= 0 {
			a.Context = 25
		}
		if a.Limit <= 0 {
			a.Limit = 50
		}
		return s.verdict(a.Context, a.Limit), false, nil
	case "inputs":
		inputs := s.inputs
		if inputs == nil {
			inputs = []Input{}
		}
		return map[string]any{"seed": strconv.FormatUint(s.seed, 10), "profile": s.profile.Name, "plant": s.plant, "inputs": inputs}, false, nil
	}
	return nil, false, fmt.Errorf("no call %q", op)
}

// Info describes the session.
type Info struct {
	Seed    string      `json:"seed"`
	Profile sim.Profile `json:"profile"`
	Plant   string      `json:"plant,omitempty"`
}

func (s *Session) info() Info {
	return Info{Seed: strconv.FormatUint(s.seed, 10), Profile: s.profile, Plant: s.plant}
}

// FlagWithEvents is a broken invariant with the events that led up to it.
type FlagWithEvents struct {
	sim.Flag
	Events []sim.TraceEvent `json:"events"`
}

// Verdict is the checker's judgement: final once the run is finished, the flags
// raised so far before that.
type Verdict struct {
	Finished   bool             `json:"finished"`
	Converged  bool             `json:"converged"`
	Passed     bool             `json:"passed"` // finished, converged, no invariant broken
	Violations []string         `json:"violations"`
	Flags      []FlagWithEvents `json:"flags"` // the first of them, each with its context
	FlagsTotal int              `json:"flags_total"`
	Hash       string           `json:"hash"`
	Stats      sim.Stats        `json:"stats"`
}

func (s *Session) verdict(context, limit int) Verdict {
	r := s.w.Result()
	v := Verdict{Finished: s.w.Finished(), Converged: r.Converged, Violations: r.Violations, Stats: r.Stats,
		Hash: fmt.Sprintf("%016x", s.w.RunningHash()), Flags: []FlagWithEvents{}}
	if v.Finished {
		v.Hash = fmt.Sprintf("%016x", r.Hash)
	}
	if v.Violations == nil {
		v.Violations = []string{}
	}
	v.Passed = v.Finished && v.Converged && len(v.Violations) == 0
	v.FlagsTotal = len(s.w.Flags())
	for _, f := range s.w.Flags() {
		if len(v.Flags) == limit {
			break
		}
		v.Flags = append(v.Flags, FlagWithEvents{Flag: f, Events: s.w.EventsAround(f.Event, context)})
	}
	return v
}

// ProfilesJSON and PlantsJSON list what New accepts.
func ProfilesJSON() json.RawMessage {
	b, _ := json.Marshal(Profiles())
	return b
}

func PlantsJSON() json.RawMessage {
	type plant struct {
		Name string `json:"name"`
		What string `json:"what"`
	}
	var out []plant
	for _, p := range sim.Plants {
		out = append(out, plant{p.Name, p.What})
	}
	out = append(out, plant{sim.MapOrderPlant.Name, sim.MapOrderPlant.What})
	b, _ := json.Marshal(out)
	return b
}
