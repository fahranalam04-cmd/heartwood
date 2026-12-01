package kmsg

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/testreport"
)

// The frames under protocol/captures were recorded by a proxy sitting between the
// unmodified clients of the G1 matrix and a real Apache Kafka 4.4.0 broker
// (scripts/capture.sh). Requests are bytes written by the six real clients;
// responses are bytes written by real Kafka. Nothing in this repository produced
// them, which is what makes them a test of the codec and not of its symmetry.

type capturedFrame struct {
	Client  string `json:"client"`
	Op      string `json:"op"`
	Dir     string `json:"dir"`
	Key     int16  `json:"key"`
	Version int16  `json:"version"`
	Hex     string `json:"hex"`
}

func loadCaptures(t testing.TB) []capturedFrame {
	t.Helper()
	files, err := filepath.Glob("../protocol/captures/*.jsonl")
	if err != nil || len(files) == 0 {
		t.Fatalf("no capture files under protocol/captures (err %v)", err)
	}
	var out []capturedFrame
	for _, name := range files {
		f, err := os.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<24)
		for sc.Scan() {
			var c capturedFrame
			if err := json.Unmarshal(sc.Bytes(), &c); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			out = append(out, c)
		}
		f.Close()
	}
	return out
}

// decodeCaptured decodes one captured frame and encodes it again.
func decodeCaptured(c capturedFrame) (reencoded []byte, err error) {
	raw, err := hex.DecodeString(c.Hex)
	if err != nil {
		return nil, err
	}
	r := NewReader(raw)
	var w Writer
	var body Message
	if c.Dir == "req" {
		var hdr RequestHeader
		hv := RequestHeaderVersion(c.Key, c.Version)
		hdr.Decode(r, hv)
		if hdr.RequestApiKey != c.Key || hdr.RequestApiVersion != c.Version {
			return nil, fmt.Errorf("header says key %d v%d", hdr.RequestApiKey, hdr.RequestApiVersion)
		}
		hdr.Encode(&w, hv)
		body = NewRequest(c.Key)
	} else {
		var hdr ResponseHeader
		hv := ResponseHeaderVersion(c.Key, c.Version)
		hdr.Decode(r, hv)
		hdr.Encode(&w, hv)
		body = NewResponse(c.Key)
	}
	if body == nil {
		return nil, fmt.Errorf("no generated type for key %d", c.Key)
	}
	body.Decode(r, c.Version)
	if r.Err() != nil {
		return nil, r.Err()
	}
	if r.Remaining() != 0 {
		return nil, fmt.Errorf("%d bytes left over", r.Remaining())
	}
	body.Encode(&w, c.Version)
	if !bytes.Equal(w.B, raw) {
		return w.B, fmt.Errorf("re-encoding differs from the captured bytes (%d vs %d bytes)", len(w.B), len(raw))
	}
	return w.B, nil
}

// TestDecodeCapturedFrames is the G2 decode test: every captured frame must decode
// completely with the generated codec at its API version, and encoding the result
// must reproduce the captured bytes exactly.
func TestDecodeCapturedFrames(t *testing.T) {
	frames := loadCaptures(t)
	type kind struct {
		client, dir string
		key, ver    int16
	}
	kinds := map[kind]int{}
	clients := map[string]int{}
	requests, responses := 0, 0
	for _, c := range frames {
		if _, err := decodeCaptured(c); err != nil {
			a, _ := LookupAPI(c.Key)
			t.Errorf("%s %s %s v%d (%s): %v", c.Client, c.Dir, a.Name, c.Version, c.Op, err)
			continue
		}
		kinds[kind{c.Client, c.Dir, c.Key, c.Version}]++
		clients[c.Client]++
		if c.Dir == "req" {
			requests++
		} else {
			responses++
		}
	}
	for _, want := range []string{"java-tools", "franz-go", "sarama", "confluent-kafka-python", "kafka-python", "kafkajs"} {
		if clients[want] == 0 {
			t.Errorf("no captured frames from %s", want)
		}
	}
	if requests < 100 || responses < 100 {
		t.Errorf("only %d requests and %d responses in the corpus", requests, responses)
	}
	testreport.Section(t, "protocol", "captured_frames", map[string]any{
		"request_frames_from_real_clients": requests, "response_frames_from_real_kafka": responses,
		"distinct_client_direction_api_version_kinds": len(kinds), "frames_by_client": clients,
		"what": "frames recorded between unmodified clients and Apache Kafka 4.4.0 decode fully and re-encode to the identical bytes"})
	t.Logf("%d request frames from 6 real clients and %d response frames from real Kafka decoded and re-encoded byte for byte; %d distinct (client, direction, API, version) kinds",
		requests, responses, len(kinds))
}

// TestCaptureCorpusTable prints, with -v, the versions of each API each client
// was captured sending: the evidence behind the minimum versions in
// internal/core/apis.go.
func TestCaptureCorpusTable(t *testing.T) {
	seen := map[string]map[string]map[int16]bool{}
	for _, c := range loadCaptures(t) {
		if c.Dir != "req" {
			continue
		}
		a, _ := LookupAPI(c.Key)
		if seen[a.Name] == nil {
			seen[a.Name] = map[string]map[int16]bool{}
		}
		if seen[a.Name][c.Client] == nil {
			seen[a.Name][c.Client] = map[int16]bool{}
		}
		seen[a.Name][c.Client][c.Version] = true
	}
	var apis []string
	for name := range seen {
		apis = append(apis, name)
	}
	sort.Strings(apis)
	for _, name := range apis {
		var parts []string
		for client, versions := range seen[name] {
			var vs []string
			for v := range versions {
				vs = append(vs, fmt.Sprintf("v%d", v))
			}
			sort.Strings(vs)
			parts = append(parts, client+" "+strings.Join(vs, ","))
		}
		sort.Strings(parts)
		t.Logf("%-28s %s", name, strings.Join(parts, "; "))
	}
}
