package record

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/testreport"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// TestValidateBatchesFromRealClients runs Validate over every record batch found
// in the captured traffic (protocol/captures): batches built by the six real
// clients inside Produce requests, uncompressed and with each codec, and batches
// served by real Kafka inside Fetch responses. Build and Validate agreeing with
// each other proves little; agreeing with other people's bytes proves more.
func TestValidateBatchesFromRealClients(t *testing.T) {
	files, _ := filepath.Glob("../../protocol/captures/*.jsonl")
	if len(files) == 0 {
		t.Fatal("no capture files")
	}
	produced, fetched := 0, 0
	codecs := map[int]int{}
	check := func(where string, records []byte, fromFetch bool) {
		for len(records) >= HeaderSize {
			h, err := ParseHeader(records)
			if err != nil || h.Size() > len(records) {
				if fromFetch {
					return // a fetch response may end with a partial batch, by design of the protocol
				}
				t.Errorf("%s: unparseable batch: %v", where, err)
				return
			}
			if _, err := Validate(records[:h.Size()]); err != nil {
				t.Errorf("%s: %v", where, err)
			}
			codecs[h.Codec()]++
			if fromFetch {
				fetched++
			} else {
				produced++
			}
			records = records[h.Size():]
		}
	}
	for _, name := range files {
		f, err := os.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<24)
		for sc.Scan() {
			var c struct {
				Client, Op, Dir, Hex string
				Key, Version         int16
			}
			if err := json.Unmarshal(sc.Bytes(), &c); err != nil {
				t.Fatal(err)
			}
			raw, _ := hex.DecodeString(c.Hex)
			r := kmsg.NewReader(raw)
			switch {
			case c.Dir == "req" && c.Key == kmsg.KeyProduce:
				var hdr kmsg.RequestHeader
				hdr.Decode(r, kmsg.RequestHeaderVersion(c.Key, c.Version))
				var req kmsg.ProduceRequest
				req.Decode(r, c.Version)
				for _, td := range req.TopicData {
					for _, pd := range td.PartitionData {
						check(c.Client+" "+c.Op, pd.Records, false)
					}
				}
			case c.Dir == "rsp" && c.Key == kmsg.KeyFetch:
				var hdr kmsg.ResponseHeader
				hdr.Decode(r, kmsg.ResponseHeaderVersion(c.Key, c.Version))
				var resp kmsg.FetchResponse
				resp.Decode(r, c.Version)
				for _, tr := range resp.Responses {
					for _, pr := range tr.Partitions {
						check("kafka fetch response for "+c.Client, pr.Records, true)
					}
				}
			}
		}
		f.Close()
	}
	if produced < 20 || fetched < 5 {
		t.Fatalf("only %d produced and %d fetched batches in the corpus", produced, fetched)
	}
	for codec := 0; codec <= 4; codec++ {
		if codecs[codec] == 0 {
			t.Errorf("no batch with codec %d in the corpus", codec)
		}
	}
	testreport.Section(t, "protocol", "captured_record_batches", map[string]any{
		"batches_built_by_real_clients": produced, "batches_served_by_real_kafka": fetched,
		"by_codec": map[string]int{"none": codecs[0], "gzip": codecs[1], "snappy": codecs[2], "lz4": codecs[3], "zstd": codecs[4]}})
	t.Logf("validated %d batches built by real clients and %d served by real Kafka; by codec (none, gzip, snappy, lz4, zstd): %d %d %d %d %d",
		produced, fetched, codecs[0], codecs[1], codecs[2], codecs[3], codecs[4])
}
