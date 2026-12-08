package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Negative controls for pollCreated, the independent reader's check that a topic a
// client created exists (BUILD_NOTES 27). The wait it added must not turn a broker
// that never shows the topic, or shows it wrong, into a pass.

// appearsOn returns a probe that reports the topic absent until poll k, then n partitions.
func appearsOn(k, n int) (func(context.Context) (int, error), *int) {
	calls := 0
	return func(context.Context) (int, error) {
		calls++
		if calls < k {
			return -1, nil
		}
		return n, nil
	}, &calls
}

func TestCreatedTopicCheck(t *testing.T) {
	ctx := context.Background()
	const limit, every = 300 * time.Millisecond, 10 * time.Millisecond

	// Visible at once, and visible only on the fifth poll (the race in Kafka): both pass.
	for _, k := range []int{1, 5} {
		probe, _ := appearsOn(k, 2)
		polls, err := pollCreated(ctx, probe, 2, limit, every)
		if err != nil || polls != k {
			t.Errorf("topic visible on poll %d: got polls %d, err %v; want a pass on poll %d", k, polls, err, k)
		}
	}

	// Never appears: must fail, and only after the bound.
	start := time.Now()
	probe, _ := appearsOn(1<<30, 2)
	_, err := pollCreated(ctx, probe, 2, limit, every)
	wantErr(t, "the topic never appears", err, "still does not see the topic")
	if took := time.Since(start); took < limit {
		t.Errorf("gave up after %v, before the %v bound", took, limit)
	}

	// Appears with the wrong partition count: must fail on that poll, not wait it out.
	probe, calls := appearsOn(3, 1)
	_, err = pollCreated(ctx, probe, 2, limit, every)
	wantErr(t, "the topic has the wrong partition count", err, "sees 1 partitions, want 2")
	if *calls != 3 {
		t.Errorf("wrong count seen on poll 3, but the check kept polling to %d", *calls)
	}

	// The read itself fails: no retry hides it.
	_, err = pollCreated(ctx, func(context.Context) (int, error) { return 0, errors.New("broker said no") }, 2, limit, every)
	wantErr(t, "the reader's request fails", err, "broker said no")

	// A cancelled context ends the wait.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	probe, _ = appearsOn(1<<30, 2)
	_, err = pollCreated(cctx, probe, 2, time.Minute, every)
	wantErr(t, "the context is cancelled", err, "gave up waiting")
}
