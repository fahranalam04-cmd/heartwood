package record

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"
)

func sample(n int) []byte {
	var recs []SimpleRecord
	for i := 0; i < n; i++ {
		recs = append(recs, SimpleRecord{Key: []byte{byte('a' + i)}, Value: bytes.Repeat([]byte{byte(i)}, i*3)})
	}
	recs = append(recs, SimpleRecord{Key: nil, Value: nil})
	return Build(1700000000000, false, recs)
}

func TestBuildValidateRoundTrip(t *testing.T) {
	b := sample(5)
	h, err := Validate(b)
	if err != nil {
		t.Fatal(err)
	}
	if h.RecordCount != 6 || h.LastOffsetDelta != 5 || h.Size() != len(b) || h.Magic != 2 || h.ProducerID != -1 || h.Codec() != 0 {
		t.Fatalf("header: %+v", h)
	}
	var keys []string
	err = EachRecord(b, func(r Record) bool {
		if r.Key == nil {
			keys = append(keys, "<null>")
			if r.Value != nil {
				t.Error("null value decoded as non-null")
			}
		} else {
			keys = append(keys, string(r.Key))
		}
		return true
	})
	if err != nil || len(keys) != 6 || keys[0] != "a" || keys[5] != "<null>" {
		t.Fatalf("records: %v %v", keys, err)
	}
}

func TestOffsetAndEpochAreOutsideTheChecksum(t *testing.T) {
	b := sample(3)
	SetBaseOffset(b, 123456789)
	SetLeaderEpoch(b, 42)
	h, err := Validate(b)
	if err != nil {
		t.Fatalf("rewriting offset and epoch broke the batch: %v", err)
	}
	if h.BaseOffset != 123456789 || h.LeaderEpoch != 42 || h.LastOffset() != 123456789+3 {
		t.Fatalf("header: %+v", h)
	}
}

func TestEveryBitFlipInTheCheckedRegionIsDetected(t *testing.T) {
	b := sample(4)
	for bit := crcOffset * 8; bit < len(b)*8; bit++ {
		c := append([]byte(nil), b...)
		c[bit/8] ^= 1 << (bit % 8)
		if _, err := Validate(c); err == nil {
			t.Fatalf("flipping bit %d went unnoticed", bit)
		}
	}
}

func TestValidateRejections(t *testing.T) {
	b := sample(2)
	if _, err := Validate(b[:HeaderSize-1]); !errors.Is(err, ErrShort) {
		t.Errorf("short header: %v", err)
	}
	if _, err := Validate(b[:len(b)-1]); !errors.Is(err, ErrShort) {
		t.Errorf("truncated: %v", err)
	}
	if _, err := Validate(append(append([]byte(nil), b...), 0)); !errors.Is(err, ErrTrailing) {
		t.Errorf("trailing: %v", err)
	}
	old := append([]byte(nil), b...)
	old[16] = 1
	if _, err := Validate(old); !errors.Is(err, ErrMagic) {
		t.Errorf("magic 1: %v", err)
	}
	neg := append([]byte(nil), b...)
	neg[8], neg[9], neg[10], neg[11] = 0xff, 0xff, 0xff, 0xff
	if _, err := Validate(neg); !errors.Is(err, ErrBatchLength) {
		t.Errorf("negative length: %v", err)
	}
}

// TestKnownBatch pins the encoder to a batch written out by hand from the format
// documentation: one record, key "k", value "v", timestamp 1.
func TestKnownBatch(t *testing.T) {
	b := Build(1, false, []SimpleRecord{{Key: []byte("k"), Value: []byte("v")}})
	want := "0000000000000000" + // base offset
		"0000003a" + // length: 49 header bytes after this field + 9 record bytes
		"00000000" + "02" + // leader epoch, magic
		hex.EncodeToString(b[17:21]) + // crc (checked separately below)
		"0000" + "00000000" + // attributes, last offset delta
		"0000000000000001" + "0000000000000001" + // base and max timestamp
		"ffffffffffffffff" + "ffff" + "ffffffff" + // producer id, epoch, sequence
		"00000001" + // record count
		"10" + "00" + "00" + "00" + "02" + "6b" + "02" + "76" + "00" // len 8, attrs, ts delta, offset delta, key, value, headers
	if got := hex.EncodeToString(b); got != want {
		t.Fatalf("batch bytes:\n got  %s\n want %s", got, want)
	}
	if !VerifyCRC(b) {
		t.Fatal("crc")
	}
}

func TestControlFlag(t *testing.T) {
	h, err := Validate(Build(5, true, []SimpleRecord{{Key: []byte{0, 0, 0, 2}}}))
	if err != nil || !h.IsControl() || h.IsTransactional() {
		t.Fatalf("%+v %v", h, err)
	}
}

func TestFilterKeepsOffsetsAndBytes(t *testing.T) {
	b := sample(6) // 7 records: keys a..f and one null key
	SetBaseOffset(b, 100)
	SetLeaderEpoch(b, 3)
	keepOdd := func(r Record) bool { return r.OffsetDelta%2 == 1 }
	f, err := Filter(b, keepOdd)
	if err != nil || !VerifyCRC(f) {
		t.Fatalf("filter: %v", err)
	}
	h, _ := ParseHeader(f)
	if h.BaseOffset != 100 || h.LastOffsetDelta != 6 || h.RecordCount != 3 || h.LeaderEpoch != 3 || h.Size() != len(f) {
		t.Fatalf("filtered header: %+v", h)
	}
	var deltas []int32
	var raws [][]byte
	EachRecord(f, func(r Record) bool { deltas = append(deltas, r.OffsetDelta); raws = append(raws, r.Raw); return true })
	if len(deltas) != 3 || deltas[0] != 1 || deltas[1] != 3 || deltas[2] != 5 {
		t.Fatalf("surviving offsets: %v", deltas)
	}
	i := 0
	EachRecord(b, func(r Record) bool {
		if keepOdd(r) {
			if !bytes.Equal(r.Raw, raws[i]) {
				t.Errorf("record %d was not carried over bit for bit", r.OffsetDelta)
			}
			i++
		}
		return true
	})
	if all, _ := Filter(b, func(Record) bool { return true }); &all[0] != &b[0] {
		t.Error("keeping everything should return the batch itself")
	}
	if none, _ := Filter(b, func(Record) bool { return false }); none != nil {
		t.Error("keeping nothing should return nil")
	}
}
