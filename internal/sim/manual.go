package sim

import "fmt"

// Driving a run by hand (internal/simapi and the browser build). Each of these is
// an input to the run: applied at the same point (the same virtual time, after the
// same events) of the same seed, it gives the same run, which is what lets a
// session's input log be replayed and compared between builds. Faults injected by
// hand are counted in Stats like the scheduled ones.

// Now is the virtual time in milliseconds.
func (w *World) Now() int64 { return w.now / ms }

// EventCount is the number of events delivered so far.
func (w *World) EventCount() int { return w.res.Stats.Events }

// RunningHash is the hash of everything delivered and produced so far (the final
// hash also covers every disk; see Result.Hash).
func (w *World) RunningHash() uint64 { return w.hash.Sum64() }

// Finished reports whether Finish has run.
func (w *World) Finished() bool { return w.finished }

// Result is the verdict; it is complete once Finish has run.
func (w *World) Result() Result { return w.res }

// Step delivers up to n events and returns how many it delivered.
func (w *World) Step(n int) int {
	done := 0
	for done < n && !w.finished && w.step() {
		done++
	}
	return done
}

// RunFor delivers every event due in the next d virtual milliseconds and leaves
// the clock at the end of that span. It stops early after maxEvents (0: no limit)
// and returns the number of events delivered.
func (w *World) RunFor(d int64, maxEvents int) int {
	if w.finished || d < 0 {
		return 0
	}
	target := w.now + d*ms
	done := 0
	for len(w.queue) > 0 && w.queue[0].at <= target && (maxEvents <= 0 || done < maxEvents) {
		w.step()
		done++
	}
	if maxEvents <= 0 || done < maxEvents {
		w.now = max(w.now, target)
	}
	return done
}

func (w *World) node(id int) (*simNode, int, error) {
	if id < 1 || id > len(w.nodes) {
		return nil, 0, fmt.Errorf("no node %d (nodes are 1 to %d)", id, len(w.nodes))
	}
	return w.nodes[id-1], id - 1, nil
}

func (w *World) live() error {
	if w.finished {
		return fmt.Errorf("the run is finished")
	}
	return nil
}

// zeroRand makes a crash keep nothing that was not synced.
type zeroRand struct{}

func (zeroRand) IntN(int) int { return 0 }

// Crash kills a node. mode says what its disk keeps of what it had not synced:
// "power" an arbitrary part (drawn from the seed), "torn" the same with garbage
// after it, as a half-written sector leaves, "lose-unsynced" none of it (a file
// whose creation was never synced is gone too).
func (w *World) Crash(id int, mode string) error {
	if err := w.live(); err != nil {
		return err
	}
	n, i, err := w.node(id)
	if err != nil {
		return err
	}
	if !n.up {
		return fmt.Errorf("node %d is already down", id)
	}
	switch mode {
	case "", "power", "torn":
		torn := mode == "torn"
		w.crashWith(i, func() { n.fs.Crash(w.rnd, torn) })
	case "lose-unsynced":
		w.crashWith(i, func() { n.fs.Crash(zeroRand{}, false) })
	default:
		return fmt.Errorf("unknown crash mode %q (power, torn, lose-unsynced)", mode)
	}
	return nil
}

// crashWith is crash with a chosen fate for the disk.
func (w *World) crashWith(i int, disk func()) {
	n := w.nodes[i]
	w.res.Stats.Crashes++
	// The node cannot be held to an acknowledgement it replaced by truncating: keep
	// the lower of what it acknowledged and what it holds right now.
	for _, g := range n.core.Groups() {
		name := g.Name()
		end, epoch := g.Log.LastPosition()
		if a, ok := n.acked[name]; ok && (end < a.offset || (end == a.offset && epoch < a.epoch)) {
			n.acked[name] = pos{end, epoch}
		}
	}
	n.core.Abandon()
	n.core, n.up, n.inbox = nil, false, nil
	disk()
}

// Restart boots a crashed node on what its disk kept.
func (w *World) Restart(id int) error {
	if err := w.live(); err != nil {
		return err
	}
	n, i, err := w.node(id)
	if err != nil {
		return err
	}
	if n.up {
		return fmt.Errorf("node %d is up", id)
	}
	w.res.Stats.Restarts++
	w.start(i)
	return nil
}

// Partition cuts the listed nodes off from the others: both ways, or with oneWay
// only what the listed nodes send is lost. It adds to any cut already in place.
func (w *World) Partition(ids []int, oneWay bool) error {
	if err := w.live(); err != nil {
		return err
	}
	side := make([]bool, len(w.nodes))
	for _, id := range ids {
		if _, i, err := w.node(id); err != nil {
			return err
		} else {
			side[i] = true
		}
	}
	w.res.Stats.Partitions++
	for a := range w.nodes {
		for b := range w.nodes {
			if side[a] != side[b] && (!oneWay || side[a]) {
				w.blocked[a][b] = true
			}
		}
	}
	return nil
}

// Heal restores every link.
func (w *World) Heal() error {
	if err := w.live(); err != nil {
		return err
	}
	for a := range w.blocked {
		for b := range w.blocked[a] {
			w.blocked[a][b] = false
		}
	}
	return nil
}

// SlowDisk makes a node's disk stall for d virtual milliseconds: it handles
// nothing until then, and then everything that arrived, in order.
func (w *World) SlowDisk(id int, d int64) error {
	if err := w.live(); err != nil {
		return err
	}
	n, i, err := w.node(id)
	if err != nil {
		return err
	}
	if !n.up || d <= 0 {
		return fmt.Errorf("node %d is down, or the pause is not positive", id)
	}
	w.res.Stats.SlowDisks++
	n.busyUntil = max(n.busyUntil, w.now+d*ms)
	w.push(&event{at: n.busyUntil, kind: evWake, node: i})
	return nil
}

// StallClock stops a node's clock for d virtual milliseconds while the node goes
// on handling what reaches it; afterwards its clock stays behind by that much.
func (w *World) StallClock(id int, d int64) error {
	if err := w.live(); err != nil {
		return err
	}
	n, _, err := w.node(id)
	if err != nil {
		return err
	}
	if !n.up || n.frozenUntil != 0 || d <= 0 {
		return fmt.Errorf("node %d is down, its clock is already stalled, or the stall is not positive", id)
	}
	w.res.Stats.ClockStalls++
	n.frozenAt = w.now
	n.frozenUntil = w.now + d*ms
	return nil
}

// SetNetwork changes how often messages are lost or duplicated and how long they
// may be delayed, from now on.
func (w *World) SetNetwork(dropPct, dupPct int, maxDelayMs int64) error {
	if err := w.live(); err != nil {
		return err
	}
	if dropPct < 0 || dropPct > 100 || dupPct < 0 || dupPct > 100 || maxDelayMs < 1 || maxDelayMs > 10_000 {
		return fmt.Errorf("drop and dup are per cent (0-100); the maximum delay is 1 to 10000 ms")
	}
	w.prof.DropPct, w.prof.DupPct, w.prof.MaxDelayMs = dropPct, dupPct, maxDelayMs
	return nil
}
