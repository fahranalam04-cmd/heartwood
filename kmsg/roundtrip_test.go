package kmsg

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/testreport"
)

// fillable is implemented (in fill_gen_test.go) by every generated type.
type fillable interface {
	Message
	fill(g *filler, version int16)
}

type generatedMessage struct {
	name     string
	kind     string
	apiKey   int16
	min, max int16
	new      func() fillable
}

// filler produces random field values. Its only job is to cover the encodings:
// nulls where allowed, empty and non-empty collections, extreme integers.
type filler struct{ r *rand.Rand }

func (g *filler) null() bool   { return g.r.IntN(4) == 0 }
func (g *filler) bool() bool   { return g.r.IntN(2) == 0 }
func (g *filler) int8() int8   { return int8(g.edge(8)) }
func (g *filler) int16() int16 { return int16(g.edge(16)) }
func (g *filler) uint16() uint16 {
	return uint16(g.edge(16))
}
func (g *filler) int32() int32   { return int32(g.edge(32)) }
func (g *filler) uint32() uint32 { return uint32(g.edge(32)) }
func (g *filler) int64() int64   { return int64(g.edge(64)) }
func (g *filler) float64() float64 {
	return float64(g.r.IntN(2000)-1000) / 8
}
func (g *filler) uuid() (u [16]byte) {
	if g.r.IntN(4) != 0 {
		for i := range u {
			u[i] = byte(g.r.Uint32())
		}
	}
	return u
}

// edge returns a value that is often 0, -1, the minimum or the maximum of the width.
func (g *filler) edge(bits uint) uint64 {
	switch g.r.IntN(6) {
	case 0:
		return 0
	case 1:
		return ^uint64(0) // -1
	case 2:
		return 1 << (bits - 1) // minimum
	case 3:
		return 1<<(bits-1) - 1 // maximum
	}
	return g.r.Uint64()
}

func (g *filler) str() string {
	n := g.r.IntN(12)
	if g.r.IntN(20) == 0 {
		n = 200 // long enough for a two-byte varint length
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('a' + g.r.IntN(26))
	}
	return string(b)
}

func (g *filler) nullableStr(nullable bool) *string {
	if nullable && g.null() {
		return nil
	}
	s := g.str()
	return &s
}

// bytes returns random bytes. A tagged field equal to its default is not written,
// so for a tagged non-nullable field "empty" must be nil, the default itself.
func (g *filler) bytes(nullable, tagged bool) []byte {
	if nullable && g.null() {
		return nil
	}
	n := g.r.IntN(20)
	if n == 0 && tagged && !nullable {
		return nil
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(g.r.Uint32())
	}
	return b
}

// arrayLen returns -1 for "leave nil": a null array where allowed, or an empty
// tagged non-nullable array (see bytes).
func (g *filler) arrayLen(nullable, tagged bool) int {
	if nullable && g.null() {
		return -1
	}
	n := g.r.IntN(4)
	if n == 0 && tagged && !nullable {
		return -1
	}
	return n
}

func newFilled(gm generatedMessage, g *filler, version int16) fillable {
	m := gm.new()
	m.SetDefaults()
	m.fill(g, version)
	return m
}

// roundTrip checks one value: it must encode, decode to an equal value with no
// bytes left over, and encode again to identical bytes. fault is passed to the
// Writer (0 in real tests; see TestRoundTripCheckerCatchesAPlantedBug).
func roundTrip(gm generatedMessage, v int16, m fillable, fault int) error {
	w := Writer{testFault: fault}
	m.Encode(&w, v)
	got := gm.new()
	r := NewReader(w.B)
	got.Decode(r, v)
	if r.Err() != nil {
		return fmt.Errorf("%s v%d: decode: %v\nvalue: %+v", gm.name, v, r.Err(), m)
	}
	if r.Remaining() != 0 {
		return fmt.Errorf("%s v%d: %d bytes left over after decode", gm.name, v, r.Remaining())
	}
	if !reflect.DeepEqual(m, got) {
		return fmt.Errorf("%s v%d: value changed in round trip\n sent: %+v\n got:  %+v", gm.name, v, m, got)
	}
	w2 := Writer{testFault: fault}
	got.Encode(&w2, v)
	if !bytes.Equal(w.B, w2.B) {
		return fmt.Errorf("%s v%d: re-encoding differs", gm.name, v)
	}
	return nil
}

// roundTripAll runs roundTrip over every generated message type at every valid
// version with perVersion random values each, and returns the failures.
func roundTripAll(perVersion, fault int) (types, pairs, cases int, failures []error) {
	for _, gm := range generatedMessages {
		types++
		for v := gm.min; v <= gm.max; v++ {
			pairs++
			g := &filler{r: rand.New(rand.NewPCG(uint64(gm.apiKey)+1000, uint64(v)<<8|uint64(len(gm.name))))}
			for i := 0; i < perVersion; i++ {
				cases++
				if err := roundTrip(gm, v, newFilled(gm, g, v), fault); err != nil {
					failures = append(failures, err)
					break
				}
			}
		}
	}
	return
}

// TestRoundTripEveryMessageEveryVersion is the G2 property test: for every
// generated message type at every valid version, a random legal value encodes,
// decodes to an equal value, and encodes again to identical bytes.
func TestRoundTripEveryMessageEveryVersion(t *testing.T) {
	types, pairs, cases, failures := roundTripAll(60, 0)
	for _, err := range failures {
		t.Error(err)
	}
	t.Logf("round-tripped %d message types, %d (type, version) pairs, %d random values", types, pairs, cases)
	testreport.Section(t, "protocol", "round_trip", map[string]any{
		"message_types": types, "type_version_pairs": pairs, "random_values": cases, "failures": len(failures),
		"what": "every generated message type at every valid version: encode, decode, compare, encode again, compare bytes"})
	if types < 190 {
		t.Fatalf("only %d message types were tested; the generated table looks truncated", types)
	}
}

// TestRoundTripCheckerCatchesAPlantedBug is the negative control for the test
// above. With a deliberately broken Writer (a null string in a flexible version is
// written as an empty string) the same checker must report failures; if it did
// not, the property test would be proving nothing.
func TestRoundTripCheckerCatchesAPlantedBug(t *testing.T) {
	_, pairs, _, failures := roundTripAll(60, faultNullStringAsEmpty)
	if len(failures) == 0 {
		t.Fatal("the round-trip checker did not notice a planted encoding bug")
	}
	t.Logf("planted bug detected in %d of %d (type, version) pairs", len(failures), pairs)
	testreport.Section(t, "protocol", "round_trip_negative_control", map[string]any{
		"planted_bug":               "a null string in a flexible version is written as an empty string",
		"pairs_where_checker_fired": len(failures), "type_version_pairs": pairs})
}

// TestTruncatedInputIsAnError: every strict prefix of a valid encoding must be
// rejected, not accepted as a shorter message and not a panic.
func TestTruncatedInputIsAnError(t *testing.T) {
	for _, gm := range generatedMessages {
		for v := gm.min; v <= gm.max; v++ {
			g := &filler{r: rand.New(rand.NewPCG(7, uint64(gm.apiKey)<<16|uint64(v)))}
			m := newFilled(gm, g, v)
			var w Writer
			m.Encode(&w, v)
			for cut := 0; cut < len(w.B); cut++ {
				r := NewReader(w.B[:cut])
				gm.new().Decode(r, v)
				if r.Err() == nil {
					t.Fatalf("%s v%d: prefix of %d/%d bytes decoded without error", gm.name, v, cut, len(w.B))
				}
			}
		}
	}
}

// TestGarbageNeverPanics feeds random bytes and bit-flipped valid encodings to
// every decoder. Any outcome but a panic or a runaway allocation is acceptable.
func TestGarbageNeverPanics(t *testing.T) {
	rnd := rand.New(rand.NewPCG(99, 1))
	for _, gm := range generatedMessages {
		for v := gm.min; v <= gm.max; v++ {
			g := &filler{r: rnd}
			for i := 0; i < 20; i++ {
				var w Writer
				newFilled(gm, g, v).Encode(&w, v)
				if len(w.B) > 0 {
					for k := 0; k < 3; k++ {
						w.B[rnd.IntN(len(w.B))] ^= byte(1 << rnd.IntN(8))
					}
				}
				gm.new().Decode(NewReader(w.B), v)
				junk := make([]byte, rnd.IntN(64))
				for j := range junk {
					junk[j] = byte(rnd.Uint32())
				}
				gm.new().Decode(NewReader(junk), v)
			}
		}
	}
}

// TestUnknownTaggedFieldsSurvive: a tagged field from a newer protocol revision
// must be kept and written back, in tag order, byte for byte.
func TestUnknownTaggedFieldsSurvive(t *testing.T) {
	var m FetchResponse
	m.SetDefaults()
	m.UnknownTags = []TaggedField{{Tag: 7, Data: []byte{1, 2, 3}}, {Tag: 300, Data: []byte{}}}
	m.NodeEndpoints = []FetchResponseNodeEndpoint{{NodeId: 1, Host: "h", Port: 9092}} // known tag 0
	var w Writer
	m.Encode(&w, 16)
	var got FetchResponse
	r := NewReader(w.B)
	got.Decode(r, 16)
	if r.Err() != nil || r.Remaining() != 0 {
		t.Fatalf("decode: err=%v remaining=%d", r.Err(), r.Remaining())
	}
	if len(got.NodeEndpoints) != 1 || !reflect.DeepEqual(got.UnknownTags, m.UnknownTags) {
		t.Fatalf("tags lost: %+v", got)
	}
	var w2 Writer
	got.Encode(&w2, 16)
	if !bytes.Equal(w.B, w2.B) {
		t.Fatal("re-encoding with unknown tags differs")
	}
}

// TestKnownEncodings pins a few encodings to bytes written out by hand from the
// protocol guide, so the round-trip tests cannot pass by being wrong symmetrically.
func TestKnownEncodings(t *testing.T) {
	check := func(name string, got []byte, want string) {
		t.Helper()
		if fmt.Sprintf("%x", got) != want {
			t.Errorf("%s:\n got  %x\n want %s", name, got, want)
		}
	}
	// Request header v1: api key 18, version 2, correlation 7, client id "ab".
	h := RequestHeader{RequestApiKey: 18, RequestApiVersion: 2, CorrelationId: 7, ClientId: Str("ab")}
	var w Writer
	h.Encode(&w, 1)
	check("header v1", w.B, "0012"+"0002"+"00000007"+"0002"+"6162")
	// Request header v2: the client id keeps its int16 length; then an empty tag section.
	w = Writer{}
	h.Encode(&w, 2)
	check("header v2", w.B, "0012"+"0002"+"00000007"+"0002"+"6162"+"00")
	// Null client id is int16 -1 in both.
	h.ClientId = nil
	w = Writer{}
	h.Encode(&w, 2)
	check("header v2 null client", w.B, "0012"+"0002"+"00000007"+"ffff"+"00")
	// Flexible: compact string "abc" is length+1 as a varint; compact array of two int32.
	req := CreateTopicsRequest{TimeoutMs: 5, Topics: []CreateTopicsRequestCreatableTopic{
		{Name: "abc", NumPartitions: 3, ReplicationFactor: 1}}}
	w = Writer{}
	req.Encode(&w, 5)
	check("CreateTopics v5", w.B,
		"02"+ // one topic (compact array: n+1)
			"04616263"+"00000003"+"0001"+ // name, partitions, replication factor
			"01"+"01"+"00"+ // no assignments, no configs, no tags
			"00000005"+"00"+"00") // timeout, validate_only, no tags
	// Non-flexible v2 of the same message.
	w = Writer{}
	req.Encode(&w, 2)
	check("CreateTopics v2", w.B,
		"00000001"+"0003616263"+"00000003"+"0001"+"00000000"+"00000000"+"00000005"+"00")
	// Unsigned varint boundaries.
	w = Writer{}
	w.Uvarint(0)
	w.Uvarint(127)
	w.Uvarint(128)
	w.Uvarint(300)
	check("uvarint", w.B, "00"+"7f"+"8001"+"ac02")
}

func FuzzDecodeRequest(f *testing.F) {
	f.Add(int16(0), int16(9), []byte{0, 0})
	f.Add(int16(3), int16(12), []byte{1, 2, 3})
	f.Fuzz(func(t *testing.T, key, version int16, data []byte) {
		for _, m := range []Message{NewRequest(key), NewResponse(key)} {
			if m == nil {
				return
			}
			a, _ := LookupAPI(key)
			if version < a.MinVersion || version > a.MaxVersion {
				return
			}
			m.Decode(NewReader(data), version)
		}
	})
}
