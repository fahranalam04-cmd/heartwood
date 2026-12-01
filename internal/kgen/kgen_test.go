package kgen

import (
	"strings"
	"testing"
)

const definitions = "../../protocol/definitions"

func TestParseVersions(t *testing.T) {
	cases := map[string]vrange{
		"none": noVersions, "": noVersions, "3": {lo: 3, hi: 3}, "0+": {lo: 0, hi: openEnded},
		"3-12": {lo: 3, hi: 12},
	}
	for in, want := range cases {
		got, err := parseVersions(in)
		if err != nil || got != want {
			t.Errorf("parseVersions(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := parseVersions("5-2"); err == nil {
		t.Error("descending range accepted")
	}
}

func TestVersionConditions(t *testing.T) {
	valid := vrange{lo: 3, hi: 13}
	cases := []struct {
		field vrange
		want  string
	}{
		{vrange{lo: 0, hi: openEnded}, "true"},
		{vrange{lo: 9, hi: openEnded}, "version >= 9"},
		{vrange{lo: 0, hi: 12}, "version <= 12"},
		{vrange{lo: 4, hi: 6}, "version >= 4 && version <= 6"},
		{vrange{lo: 5, hi: 5}, "version == 5"},
		{vrange{lo: 0, hi: 2}, "false"},
		{noVersions, "false"},
	}
	for _, c := range cases {
		if got := c.field.cond(valid); got != c.want {
			t.Errorf("%v within %v: got %q, want %q", c.field, valid, got, c.want)
		}
	}
}

func TestStripComments(t *testing.T) {
	in := "// licence\n{ \"a\": \"http://x//y\", // trailing\n \"b\": 1 }\n"
	got := string(stripComments([]byte(in)))
	if !strings.Contains(got, `"http://x//y"`) || strings.Contains(got, "licence") || strings.Contains(got, "trailing") {
		t.Errorf("stripComments produced %q", got)
	}
}

// TestAllDefinitionsLoad is the generator's statement of coverage: every vendored
// definition parses with unknown keys rejected, and the counts are the ones the
// pinned Kafka tag has.
func TestAllDefinitionsLoad(t *testing.T) {
	msgs, err := LoadDir(definitions, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckNames(msgs); err != nil {
		t.Fatal(err)
	}
	kinds := map[string]int{}
	removed := 0
	for _, m := range msgs {
		kinds[m.Kind]++
		if m.Kind == "request" && m.Valid.none {
			removed++
		}
	}
	if len(msgs) != 203 || kinds["request"] != 95 || kinds["response"] != 95 || kinds["header"] != 2 || kinds["data"] != 11 {
		t.Errorf("unexpected definition counts: total %d, %v", len(msgs), kinds)
	}
	if removed != 4 {
		t.Errorf("%d removed APIs, want 4 (LeaderAndIsr, StopReplica, UpdateMetadata, ControlledShutdown)", removed)
	}
	ps, err := pairs(msgs)
	if err != nil {
		t.Fatal(err)
	}
	if len(ps) != 95 || ps[0].name != "Produce" || ps[94].key != 94 {
		t.Errorf("API pairs: %d, first %q", len(ps), ps[0].name)
	}
}

func TestSnake(t *testing.T) {
	cases := map[string]string{
		"ProduceRequest": "produce_request", "ApiVersionsResponse": "api_versions_response",
		"KRaftVersionRecord": "k_raft_version_record", "RequestHeader": "request_header",
	}
	for in, want := range cases {
		if got := snake(in); got != want {
			t.Errorf("snake(%q) = %q, want %q", in, got, want)
		}
	}
}
