package main

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// The version sweep answers a question the matrix cannot: the matrix exercises
// only the versions the six clients happen to choose, but Heartwood advertises
// ranges. Here franz-go is pinned to one exact version of one API at a time and
// made to do real work at it, for every version of the main APIs that Heartwood
// advertises. Like every cell, each step runs against real Kafka first.

// servedRanges asks the heartwood binary what it serves: API name -> [min, max].
func servedRanges(bin string) (map[string][2]int16, error) {
	out, err := exec.Command(bin, "api-versions").Output()
	if err != nil {
		return nil, fmt.Errorf("%s api-versions: %w", bin, err)
	}
	line := regexp.MustCompile(`(?m)^(\w+)\s+key\s+\d+\s+versions (\d+)-(\d+)`)
	ranges := map[string][2]int16{}
	for _, m := range line.FindAllStringSubmatch(string(out), -1) {
		lo, _ := strconv.Atoi(m[2])
		hi, _ := strconv.Atoi(m[3])
		ranges[m[1]] = [2]int16{int16(lo), int16(hi)}
	}
	if len(ranges) == 0 {
		return nil, errors.New("could not parse heartwood api-versions")
	}
	return ranges, nil
}

// pinned returns a client that will use exactly version v of the API key, or fail.
func (r ref) pinned(key, v int16, opts ...kgo.Opt) (*kgo.Client, error) {
	maxV := kversion.Stable()
	maxV.SetMaxKeyVersion(key, v)
	var minV kversion.Versions
	minV.SetMaxKeyVersion(key, v)
	return r.client(append([]kgo.Opt{kgo.MaxVersions(maxV), kgo.MinVersions(&minV)}, opts...)...)
}

func versionSweep(ctx context.Context, b *broker, r ref, rec *recorder, ranges map[string][2]int16, runID string) map[string]any {
	// On the Kafka leg the pinned clients go through the capture proxy, which
	// reports the versions that actually crossed the wire. That checks the pinning
	// itself; the Heartwood leg then uses the identical client code.
	pin := r
	if rec != nil {
		pin = ref{addr: b.bootstrap}
	}
	type step struct {
		api     string
		key     int16
		run     func(ctx context.Context, v int16, topic string) error
		skipWhy string
	}
	const seeded = 30
	base := "hw-sweep-" + runID
	read := base + "-read"
	setupErr := r.createTopic(ctx, read, 1)
	if setupErr == nil {
		setupErr = r.seed(ctx, read, 0, seeded, fetchPad, seedT0)
	}
	produced := 0
	steps := []step{
		{api: "Produce", key: 0, run: func(ctx context.Context, v int16, _ string) error {
			topic := base + "-produce"
			if produced == 0 {
				if err := r.createTopic(ctx, topic, 1); err != nil {
					return err
				}
			}
			cl, err := pin.pinned(0, v)
			if err != nil {
				return err
			}
			defer cl.Close()
			var recs []*kgo.Record
			for i := 0; i < 5; i++ {
				recs = append(recs, &kgo.Record{Topic: topic, Key: []byte(recordKey(produced + i)), Value: []byte(recordValue(topic, produced+i, 10))})
			}
			if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
				return err
			}
			produced += 5
			got, err := r.readAll(ctx, topic, produced, 15*time.Second)
			if err != nil {
				return err
			}
			if len(got) != produced {
				return fmt.Errorf("log holds %d records after producing %d", len(got), produced)
			}
			return nil
		}},
		{api: "Fetch", key: 1, run: func(ctx context.Context, v int16, _ string) error {
			cl, err := pin.pinned(1, v, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{read: {0: kgo.NewOffset().AtStart()}}))
			if err != nil {
				return err
			}
			defer cl.Close()
			next := int64(0)
			deadline := time.Now().Add(15 * time.Second)
			for next < seeded && time.Now().Before(deadline) {
				pctx, cancel := context.WithTimeout(ctx, time.Second)
				fs := cl.PollFetches(pctx)
				cancel()
				for _, e := range fs.Errors() {
					if !errors.Is(e.Err, context.DeadlineExceeded) {
						return e.Err
					}
				}
				var bad error
				fs.EachRecord(func(rec *kgo.Record) {
					if rec.Offset != next || string(rec.Key) != recordKey(int(next)) {
						bad = fmt.Errorf("offset %d key %q where offset %d was expected", rec.Offset, rec.Key, next)
					}
					next++
				})
				if bad != nil {
					return bad
				}
			}
			if next != seeded {
				return fmt.Errorf("read %d of %d records", next, seeded)
			}
			return nil
		}},
		{api: "ListOffsets", key: 2, run: func(ctx context.Context, v int16, _ string) error {
			cl, err := pin.pinned(2, v)
			if err != nil {
				return err
			}
			defer cl.Close()
			adm := kadm.NewClient(cl)
			end, err := adm.ListEndOffsets(ctx, read)
			if err != nil {
				return err
			}
			start, err := adm.ListStartOffsets(ctx, read)
			if err != nil {
				return err
			}
			at, err := adm.ListOffsetsAfterMilli(ctx, seedT0+7000, read)
			if err != nil {
				return err
			}
			e, _ := end.Lookup(read, 0)
			s, _ := start.Lookup(read, 0)
			a, _ := at.Lookup(read, 0)
			if e.Err != nil || s.Err != nil || a.Err != nil || e.Offset != seeded || s.Offset != 0 || a.Offset != 7 {
				return fmt.Errorf("end %d (%v) start %d (%v) by-timestamp %d (%v); want %d, 0, 7", e.Offset, e.Err, s.Offset, s.Err, a.Offset, a.Err, seeded)
			}
			return nil
		}},
		{api: "Metadata", key: 3, run: func(ctx context.Context, v int16, _ string) error {
			cl, err := pin.pinned(3, v)
			if err != nil {
				return err
			}
			defer cl.Close()
			td, err := kadm.NewClient(cl).ListTopics(ctx, read, base+"-absent")
			if err != nil {
				return err
			}
			if t := td[read]; t.Err != nil || len(t.Partitions) != 1 || t.Partitions[0].Leader != b.nodeID {
				return fmt.Errorf("metadata for the topic: %+v", t)
			}
			if t := td[base+"-absent"]; !errors.Is(t.Err, kerr.UnknownTopicOrPartition) {
				return fmt.Errorf("metadata for a missing topic: err %v", t.Err)
			}
			return nil
		}},
		{api: "FindCoordinator", key: 10, run: func(ctx context.Context, v int16, _ string) error {
			cl, err := pin.pinned(10, v)
			if err != nil {
				return err
			}
			defer cl.Close()
			req := kmsg.NewPtrFindCoordinatorRequest()
			req.CoordinatorKey = "group-" + runID
			req.CoordinatorKeys = []string{"group-" + runID}
			resp, err := req.RequestWith(ctx, cl)
			if err != nil {
				return err
			}
			node, code := resp.NodeID, resp.ErrorCode
			if len(resp.Coordinators) > 0 {
				node, code = resp.Coordinators[0].NodeID, resp.Coordinators[0].ErrorCode
			}
			// Kafka answers COORDINATOR_NOT_AVAILABLE while it creates its offsets topic.
			for try := 0; code == kerr.CoordinatorNotAvailable.Code && try < 40; try++ {
				time.Sleep(250 * time.Millisecond)
				if resp, err = req.RequestWith(ctx, cl); err != nil {
					return err
				}
				node, code = resp.NodeID, resp.ErrorCode
				if len(resp.Coordinators) > 0 {
					node, code = resp.Coordinators[0].NodeID, resp.Coordinators[0].ErrorCode
				}
			}
			if code != 0 || node != b.nodeID || resp.Version != v {
				return fmt.Errorf("coordinator node %d error %d at version %d", node, code, resp.Version)
			}
			return nil
		}},
		{api: "OffsetCommit", key: 8, run: func(ctx context.Context, v int16, _ string) error {
			cl, err := pin.pinned(8, v)
			if err != nil {
				return err
			}
			defer cl.Close()
			group, want := fmt.Sprintf("%s-commit-v%d", base, v), int64(10+v)
			var offsets kadm.Offsets
			offsets.AddOffset(read, 0, want, -1)
			resp, err := kadm.NewClient(cl).CommitOffsets(ctx, group, offsets)
			if err != nil {
				return err
			}
			if err := resp.Error(); err != nil {
				return err
			}
			if got, err := r.committed(ctx, group, read); err != nil || got != want {
				return fmt.Errorf("independent read of the commit: %d (%v), want %d", got, err, want)
			}
			return nil
		}},
		{api: "OffsetFetch", key: 9, run: func(ctx context.Context, v int16, _ string) error {
			group, want := fmt.Sprintf("%s-fetch-v%d", base, v), int64(20+v)
			rc, err := r.client()
			if err != nil {
				return err
			}
			var offsets kadm.Offsets
			offsets.AddOffset(read, 0, want, -1)
			resp, err := kadm.NewClient(rc).CommitOffsets(ctx, group, offsets)
			rc.Close()
			if err == nil {
				err = resp.Error()
			}
			if err != nil {
				return fmt.Errorf("setup commit: %w", err)
			}
			cl, err := pin.pinned(9, v)
			if err != nil {
				return err
			}
			defer cl.Close()
			got, err := kadm.NewClient(cl).FetchOffsets(ctx, group)
			if err != nil {
				return err
			}
			if o, ok := got.Lookup(read, 0); !ok || o.Err != nil || o.At != want {
				return fmt.Errorf("fetched %+v, want offset %d", o, want)
			}
			return nil
		}},
		{api: "JoinGroup", key: 11, run: func(ctx context.Context, v int16, _ string) error {
			return groupRead(ctx, pin, 11, v, read, base, seeded)
		}},
		{api: "Heartbeat", key: 12, run: func(ctx context.Context, v int16, _ string) error {
			return groupRead(ctx, pin, 12, v, read, base, seeded)
		}},
		{api: "LeaveGroup", key: 13, run: func(ctx context.Context, v int16, _ string) error {
			return groupRead(ctx, pin, 13, v, read, base, seeded)
		}},
		{api: "SyncGroup", key: 14, run: func(ctx context.Context, v int16, _ string) error {
			return groupRead(ctx, pin, 14, v, read, base, seeded)
		}},
		{api: "InitProducerId", key: 22, run: func(ctx context.Context, v int16, topic string) error {
			if err := r.createTopic(ctx, topic, 1); err != nil {
				return err
			}
			// A producer left idempotent (franz-go's default) asks for a producer id
			// at the pinned version before it can send anything.
			maxV := kversion.Stable()
			maxV.SetMaxKeyVersion(22, v)
			var minV kversion.Versions
			minV.SetMaxKeyVersion(22, v)
			cl, err := kgo.NewClient(kgo.SeedBrokers(pin.addr), kgo.ClientID("hw-runner"), kgo.MaxVersions(maxV), kgo.MinVersions(&minV))
			if err != nil {
				return err
			}
			defer cl.Close()
			var recs []*kgo.Record
			for i := 0; i < 5; i++ {
				recs = append(recs, &kgo.Record{Topic: topic, Key: []byte(recordKey(i)), Value: []byte(recordValue(topic, i, 10))})
			}
			if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
				return err
			}
			got, err := r.readAll(ctx, topic, 5, 15*time.Second)
			if err != nil || len(got) != 5 {
				return fmt.Errorf("log holds %d records after an idempotent produce of 5 (%v)", len(got), err)
			}
			return nil
		}},
		{api: "ApiVersions", key: 18, run: func(ctx context.Context, v int16, _ string) error {
			cl, err := pin.pinned(18, v)
			if err != nil {
				return err
			}
			defer cl.Close()
			resp, err := kmsg.NewPtrApiVersionsRequest().RequestWith(ctx, cl)
			if err != nil {
				return err
			}
			if resp.ErrorCode != 0 || len(resp.ApiKeys) == 0 || resp.Version != v {
				return fmt.Errorf("error %d, %d keys, version %d", resp.ErrorCode, len(resp.ApiKeys), resp.Version)
			}
			return nil
		}},
		{api: "CreateTopics", key: 19, run: func(ctx context.Context, v int16, topic string) error {
			cl, err := pin.pinned(19, v)
			if err != nil {
				return err
			}
			defer cl.Close()
			resp, err := kadm.NewClient(cl).CreateTopic(ctx, 2, 1, nil, topic)
			if err != nil {
				return err
			}
			if resp.Err != nil {
				return resp.Err
			}
			if n, err := r.partitions(ctx, topic); err != nil || n != 2 {
				return fmt.Errorf("independent reader sees %d partitions (%v)", n, err)
			}
			return nil
		}},
		{api: "DeleteTopics", key: 20, run: func(ctx context.Context, v int16, topic string) error {
			if err := r.createTopic(ctx, topic, 1); err != nil {
				return err
			}
			cl, err := pin.pinned(20, v)
			if err != nil {
				return err
			}
			defer cl.Close()
			resp, err := kadm.NewClient(cl).DeleteTopic(ctx, topic)
			if err != nil {
				return err
			}
			if resp.Err != nil {
				return resp.Err
			}
			for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(200 * time.Millisecond) {
				if n, err := r.partitions(ctx, topic); err == nil && n == -1 {
					return nil
				}
				if time.Now().After(deadline) {
					return errors.New("topic still visible after delete")
				}
			}
		}},
	}
	if b.name == "kafka" && runtime.GOOS == "windows" {
		steps[len(steps)-1].skipWhy = "Kafka on Windows shuts down on topic deletion; this API's Kafka leg runs in Linux CI"
	}
	passed := map[string][]int{}
	wireChecked := 0
	var failures, skipped []string
	total := 0
	for _, st := range steps {
		rg, ok := ranges[st.api]
		if !ok {
			continue
		}
		for v := rg[0]; v <= rg[1]; v++ {
			total++
			name := fmt.Sprintf("%s v%d", st.api, v)
			switch {
			case st.skipWhy != "":
				skipped = append(skipped, name)
				continue
			case setupErr != nil:
				failures = append(failures, name+": setup: "+setupErr.Error())
				continue
			case !b.alive():
				failures = append(failures, name+": the broker process exited")
				continue
			}
			label := sweepLabel + name
			rec.label(label, "version-sweep")
			sctx, cancel := context.WithTimeout(ctx, 60*time.Second)
			err := st.run(sctx, v, fmt.Sprintf("%s-%s-v%d", base, st.api, v))
			cancel()
			rec.label("", "")
			if sent := rec.versionsSent(label, st.key); err == nil && rec != nil && (len(sent) != 1 || sent[0] != int(v)) {
				err = fmt.Errorf("the client was pinned to v%d but the proxy saw versions %v on the wire", v, sent)
			}
			if rec != nil {
				wireChecked++
			}
			if err != nil {
				failures = append(failures, name+": "+err.Error())
				fmt.Printf("%-9s %-24s %-22s fail  %v\n", b.name, "(version sweep)", name, err)
			} else {
				passed[st.api] = append(passed[st.api], int(v))
			}
		}
	}
	sort.Strings(failures)
	status := "pass"
	if len(failures) > 0 {
		status = "fail"
	}
	n := 0
	for _, vs := range passed {
		n += len(vs)
	}
	res := map[string]any{"status": status, "api_versions_total": total, "api_versions_passed": n, "passed": passed,
		"what": "franz-go pinned to one exact version of one API at a time, doing real work at every version Heartwood advertises"}
	if rec != nil {
		res["versions_confirmed_on_the_wire"] = wireChecked
	}
	if len(failures) > 0 {
		res["failures"] = failures
	}
	if len(skipped) > 0 {
		res["skipped"] = skipped
		res["skipped_reason"] = steps[len(steps)-1].skipWhy
	}
	return res
}

// groupRead consumes the seeded topic as the only member of a fresh consumer
// group, with one of the group APIs pinned to an exact version, stays long enough
// to heartbeat, and leaves. It exercises JoinGroup, SyncGroup, Heartbeat and
// LeaveGroup; the proxy check then confirms the pinned one went out at that version.
func groupRead(ctx context.Context, pin ref, key, v int16, topic, base string, seeded int) error {
	group := fmt.Sprintf("%s-group-k%d-v%d", base, key, v)
	cl, err := pin.pinned(key, v, kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(),
		kgo.HeartbeatInterval(300*time.Millisecond), kgo.SessionTimeout(10*time.Second))
	if err != nil {
		return err
	}
	read := 0
	deadline := time.Now().Add(20 * time.Second)
	for read < seeded && time.Now().Before(deadline) {
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		fs := cl.PollFetches(pctx)
		cancel()
		for _, e := range fs.Errors() {
			if !errors.Is(e.Err, context.DeadlineExceeded) {
				cl.Close()
				return e.Err
			}
		}
		read += fs.NumRecords()
	}
	time.Sleep(1200 * time.Millisecond) // several heartbeat intervals
	cl.Close()                          // leaves the group
	if read != seeded {
		return fmt.Errorf("the group member read %d of %d records", read, seeded)
	}
	return nil
}
