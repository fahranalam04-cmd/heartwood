package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// dumpLogCheck is an outside check of Heartwood's storage format. It fills a
// topic with small segments (plain, gzip and zstd batches), stops Heartwood, and
// has Apache Kafka's own kafka-dump-log tool read the segment and index files
// Heartwood wrote. Kafka's tool must find every record, report every batch valid
// and find no mismatch between the indexes and the log.
func dumpLogCheck(ctx context.Context, b *broker, r ref, data, runDir, runID string) (map[string]any, error) {
	topic := "hw-dumplog-" + runID
	cl, err := r.client()
	if err != nil {
		return nil, err
	}
	segBytes := "16384"
	resp, err := kadm.NewClient(cl).CreateTopic(ctx, 1, 1, map[string]*string{"segment.bytes": &segBytes}, topic)
	cl.Close()
	if err != nil {
		return nil, err
	}
	if resp.Err != nil {
		return nil, resp.Err
	}
	const perCodec = 800
	codecs := []kgo.CompressionCodec{kgo.NoCompression(), kgo.GzipCompression(), kgo.ZstdCompression()}
	for i, codec := range codecs {
		pc, err := r.client(kgo.ProducerBatchCompression(codec), kgo.RecordPartitioner(kgo.ManualPartitioner()),
			kgo.ProducerBatchMaxBytes(2000))
		if err != nil {
			return nil, err
		}
		var recs []*kgo.Record
		for j := 0; j < perCodec; j++ {
			n := i*perCodec + j
			recs = append(recs, &kgo.Record{Topic: topic, Partition: 0, Key: []byte(recordKey(n)),
				Value: []byte(recordValue(topic, n, 40)), Timestamp: time.UnixMilli(seedT0 + int64(n)*1000)})
		}
		err = pc.ProduceSync(ctx, recs...).FirstErr()
		pc.Close()
		if err != nil {
			return nil, fmt.Errorf("seeding: %w", err)
		}
	}
	want := perCodec * len(codecs)
	// A committed offset, so that the offsets topic has something for Kafka's
	// decoder to read.
	const dumpGroup, dumpOffset = "hw-dumplog-group", 123
	ac, err := r.client()
	if err != nil {
		return nil, err
	}
	adm := kadm.NewClient(ac)
	var toCommit kadm.Offsets
	toCommit.AddOffset(topic, 0, dumpOffset, -1)
	committed, err := adm.CommitOffsets(ctx, dumpGroup, toCommit)
	if err == nil {
		err = committed.Error()
	}
	var offsetsID [16]byte
	if err == nil {
		var internal kadm.TopicDetails
		if internal, err = adm.ListTopicsWithInternal(ctx, "__consumer_offsets"); err == nil {
			offsetsID = [16]byte(internal["__consumer_offsets"].ID)
		}
	}
	ac.Close()
	if err != nil {
		return nil, fmt.Errorf("committing an offset for the decoder check: %w", err)
	}
	id := [16]byte(resp.ID)
	dir := filepath.Join(runDir, "heartwood-data", "topics", hex.EncodeToString(id[:])+"-0")
	// Stop the broker (a hard kill): the tool must not read files that are still
	// being written. Sealed segments have their index files; the active one does not.
	b.stop()
	logs, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	if len(logs) < 3 {
		return nil, fmt.Errorf("expected several segments in %s, found %d", dir, len(logs))
	}
	recordLine := regexp.MustCompile(`(?m)^\| offset: (\d+) `)
	batchLine := regexp.MustCompile(`(?m)^baseOffset: (\d+) lastOffset: (\d+) count: (\d+).*isvalid: (\w+)`)
	bad := regexp.MustCompile(`(?i)mismatch|exception|non-monotonic|corrupt|invalid`)
	jt := javaTools{data: data}
	records, batches, indexFiles := 0, 0, 0
	next := int64(0)
	for _, lf := range logs {
		out, err := jt.tool(ctx, "", "org.apache.kafka.tools.DumpLogSegments", "--deep-iteration", "--files", lf)
		if err != nil {
			return nil, fmt.Errorf("kafka-dump-log %s: %v: %s", filepath.Base(lf), err, tail(out, 400))
		}
		for _, m := range batchLine.FindAllStringSubmatch(out, -1) {
			var base, last int64
			fmt.Sscan(m[1], &base)
			fmt.Sscan(m[2], &last)
			if m[4] != "true" {
				return nil, fmt.Errorf("kafka-dump-log reports an invalid batch at %d in %s", base, filepath.Base(lf))
			}
			if base != next {
				return nil, fmt.Errorf("kafka-dump-log: batch at %d where %d was expected in %s", base, next, filepath.Base(lf))
			}
			next = last + 1
			batches++
		}
		records += len(recordLine.FindAllString(out, -1))
		for _, suffix := range []string{".index", ".timeindex"} {
			ix := strings.TrimSuffix(lf, ".log") + suffix
			if _, err := os.Stat(ix); err != nil {
				continue // the active segment
			}
			out, err := jt.tool(ctx, "", "org.apache.kafka.tools.DumpLogSegments", "--files", ix)
			if err != nil || bad.MatchString(stripLog4jNoise(out)) {
				return nil, fmt.Errorf("kafka-dump-log %s: %v: %s", filepath.Base(ix), err, tail(out, 400))
			}
			indexFiles++
		}
	}
	if records != want || int(next) != want {
		return nil, fmt.Errorf("kafka-dump-log found %d records ending at offset %d; %d were written", records, next, want)
	}
	// Heartwood writes __consumer_offsets in Kafka's own record formats. Kafka's
	// offsets decoder must therefore be able to read the commit made above.
	offsetLogs, _ := filepath.Glob(filepath.Join(runDir, "heartwood-data", "topics", hex.EncodeToString(offsetsID[:])+"-*", "*.log"))
	decoded := ""
	for _, lf := range offsetLogs {
		if st, err := os.Stat(lf); err != nil || st.Size() == 0 {
			continue
		}
		out, err := jt.tool(ctx, "", "org.apache.kafka.tools.DumpLogSegments", "--offsets-decoder", "--files", lf)
		if err != nil {
			return nil, fmt.Errorf("kafka-dump-log --offsets-decoder %s: %v: %s", filepath.Base(lf), err, tail(out, 400))
		}
		decoded += stripLog4jNoise(out)
	}
	if !offsetCommitPattern(dumpGroup, topic, dumpOffset).MatchString(decoded) {
		return nil, fmt.Errorf("kafka-dump-log --offsets-decoder did not show the committed offset %d of group %s in Heartwood's offsets log: %s", dumpOffset, dumpGroup, tail(decoded, 600))
	}
	return map[string]any{"status": "pass", "segments": len(logs), "batches": batches, "records": records,
		"index_files_verified": indexFiles, "offsets_log_decoded_by_kafka": true,
		"what": "Apache Kafka's kafka-dump-log read Heartwood's segment and index files: every batch valid, offsets contiguous, no index mismatch"}, nil
}

// offsetCommitPattern matches the line kafka-dump-log --offsets-decoder prints for a
// commit of exactly this offset by this group on partition 0 of this topic.
func offsetCommitPattern(group, topic string, offset int64) *regexp.Regexp {
	return regexp.MustCompile(`"group":"` + regexp.QuoteMeta(group) + `","topic":"` + regexp.QuoteMeta(topic) +
		`","partition":0[}][}] payload: [{]"version":"[0-9]+","data":[{]"offset":` + fmt.Sprint(offset) + `[,}]`)
}

// stripLog4jNoise drops the harmless "main ERROR Reconfiguration failed" lines
// every Kafka tool prints on Windows (spike report), so they are not mistaken for
// findings.
func stripLog4jNoise(out string) string {
	var keep []string
	for _, line := range strings.Split(out, "\n") {
		if !strings.Contains(line, "main ERROR") && !strings.Contains(line, "log4j") {
			keep = append(keep, line)
		}
	}
	return strings.Join(keep, "\n")
}
