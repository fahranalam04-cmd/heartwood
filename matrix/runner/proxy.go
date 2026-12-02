package main

import (
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// proxy is a TCP proxy that sits between the clients under test and real Kafka.
// It understands only Kafka's framing (4-byte length, then the request header's
// api key, version and correlation id), which is enough to record every request
// and response with its API key and version. The recordings are the input to the
// codec's decode tests and the evidence for which versions each client uses.
type proxy struct {
	ln       net.Listener
	upstream string
	rec      *recorder
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]bool
	// Fault injection: while dropProduce is positive, a Produce response from the
	// broker is not delivered; the client's connection is closed instead, as if
	// the network had failed after the broker did the work. The client cannot
	// know whether its batch was written and must retry.
	dropProduce int
	dropped     int
}

// armProduceDrops makes the proxy swallow the next n Produce responses.
func (p *proxy) armProduceDrops(n int) {
	p.mu.Lock()
	p.dropProduce, p.dropped = n, 0
	p.mu.Unlock()
}

// disarm stops the fault and reports how many Produce responses were swallowed.
func (p *proxy) disarm() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dropProduce = 0
	return p.dropped
}

func (p *proxy) shouldDrop(key int16) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if key != 0 || p.dropProduce <= 0 {
		return false
	}
	p.dropProduce--
	p.dropped++
	return true
}

func startProxy(listen, upstream string, rec *recorder) (*proxy, error) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, err
	}
	p := &proxy{ln: ln, upstream: upstream, rec: rec, conns: map[net.Conn]bool{}}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.wg.Add(1)
			go func() { defer p.wg.Done(); p.serve(c) }()
		}
	}()
	return p, nil
}

func (p *proxy) track(c net.Conn, on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if on {
		p.conns[c] = true
	} else {
		delete(p.conns, c)
	}
}

func (p *proxy) close() {
	p.ln.Close()
	p.mu.Lock()
	for c := range p.conns {
		c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

type pending struct{ key, version int16 }

func (p *proxy) serve(client net.Conn) {
	defer client.Close()
	up, err := net.Dial("tcp", p.upstream)
	if err != nil {
		return
	}
	defer up.Close()
	p.track(client, true)
	p.track(up, true)
	defer p.track(client, false)
	defer p.track(up, false)

	var mu sync.Mutex
	inflight := map[int32]pending{}
	done := make(chan struct{}, 2)
	go func() { // client -> broker
		defer func() { done <- struct{}{} }()
		for {
			frame, err := readFrame(client)
			if err != nil {
				return
			}
			if len(frame) >= 8 {
				key := int16(binary.BigEndian.Uint16(frame[0:]))
				ver := int16(binary.BigEndian.Uint16(frame[2:]))
				corr := int32(binary.BigEndian.Uint32(frame[4:]))
				mu.Lock()
				inflight[corr] = pending{key, ver}
				mu.Unlock()
				p.rec.add("req", key, ver, frame)
			}
			if writeFrame(up, frame) != nil {
				return
			}
		}
	}()
	go func() { // broker -> client
		defer func() { done <- struct{}{} }()
		for {
			frame, err := readFrame(up)
			if err != nil {
				return
			}
			if len(frame) >= 4 {
				corr := int32(binary.BigEndian.Uint32(frame[0:]))
				mu.Lock()
				pd, ok := inflight[corr]
				delete(inflight, corr)
				mu.Unlock()
				if ok {
					p.rec.add("rsp", pd.key, pd.version, frame)
					if p.shouldDrop(pd.key) {
						return // the deferred signal closes both sides
					}
				}
			}
			if writeFrame(client, frame) != nil {
				return
			}
		}
	}()
	<-done
	client.Close()
	up.Close()
	<-done
}

func readFrame(c net.Conn) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n > 200<<20 {
		return nil, fmt.Errorf("frame of %d bytes", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(c, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func writeFrame(c net.Conn, frame []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(frame)))
	if _, err := c.Write(hdr[:]); err != nil {
		return err
	}
	_, err := c.Write(frame)
	return err
}

// ---------------------------------------------------------------- recorder

// sample is one captured frame (without the 4-byte length prefix).
type sample struct {
	Client  string `json:"client"`
	Op      string `json:"op"`
	Dir     string `json:"dir"` // req or rsp
	Key     int16  `json:"key"`
	Version int16  `json:"version"`
	Hex     string `json:"hex"`
}

// recorder attributes frames to the client and operation currently under test and
// keeps a bounded, de-duplicated set of samples per (client, direction, key, version).
type recorder struct {
	mu      sync.Mutex
	client  string
	op      string
	seen    map[string]bool
	samples map[string][]sample                // by client
	counts  map[string]map[int16]map[int16]int // client -> key -> version -> requests seen
}

const (
	// Samples kept per (client, operation, direction, API key, version). Keeping
	// them per operation is what puts a batch of every codec into the corpus.
	maxSamplesPerKind = 2
	maxSampleBytes    = 64 << 10
)

func newRecorder() *recorder {
	return &recorder{seen: map[string]bool{}, samples: map[string][]sample{}, counts: map[string]map[int16]map[int16]int{}}
}

// load reads the samples already in a capture directory, so that several runs
// (for example the per-client topic-delete runs, each of which ends with Kafka
// shutting down on Windows) accumulate into one corpus.
func (r *recorder) load(dir string) {
	files, _ := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		for {
			var s sample
			if dec.Decode(&s) != nil {
				break
			}
			frame, err := hex.DecodeString(s.Hex)
			if err != nil {
				continue
			}
			r.client, r.op = s.Client, s.Op
			r.addSample(s.Dir, s.Key, s.Version, frame)
		}
	}
	r.client, r.op = "", ""
}

func (r *recorder) label(client, op string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.client, r.op = client, op
	r.mu.Unlock()
}

func (r *recorder) add(dir string, key, version int16, frame []byte) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.client == "" {
		return
	}
	if dir == "req" {
		if r.counts[r.client] == nil {
			r.counts[r.client] = map[int16]map[int16]int{}
		}
		if r.counts[r.client][key] == nil {
			r.counts[r.client][key] = map[int16]int{}
		}
		r.counts[r.client][key][version]++
	}
	if strings.HasPrefix(r.client, sweepLabel) {
		return // the sweep is checked through the counts; its frames are not fixtures
	}
	r.addSample(dir, key, version, frame)
}

// sweepLabel prefixes the labels the version sweep uses for its steps.
const sweepLabel = "sweep:"

// versionsSent returns the versions of an API key that were sent under a label.
func (r *recorder) versionsSent(label string, key int16) []int {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var vs []int
	for v := range r.counts[label][key] {
		vs = append(vs, int(v))
	}
	sort.Ints(vs)
	return vs
}

func (r *recorder) addSample(dir string, key, version int16, frame []byte) {
	if len(frame) > maxSampleBytes || len(frame) < 4 || (dir == "req" && len(frame) < 8) {
		return
	}
	// De-duplicate ignoring the correlation id, which differs on every request.
	h := sha1.New()
	if dir == "req" {
		h.Write(frame[:4])
		h.Write(frame[8:])
	} else {
		h.Write(frame[4:])
	}
	kind := fmt.Sprintf("%s/%s/%d/%d", r.client, dir, key, version)
	id := kind + "/" + hex.EncodeToString(h.Sum(nil))
	if r.seen[id] {
		return
	}
	n := 0
	for _, s := range r.samples[r.client] {
		if s.Op == r.op && s.Dir == dir && s.Key == key && s.Version == version {
			n++
		}
	}
	if n >= maxSamplesPerKind {
		return
	}
	r.seen[id] = true
	r.samples[r.client] = append(r.samples[r.client], sample{r.client, r.op, dir, key, version, hex.EncodeToString(frame)})
}

// write stores one JSON-lines file per client in dir, in a stable order, and
// returns the observed client -> API key -> versions table.
func (r *recorder) write(dir string) (map[string]map[string][]int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	for client, ss := range r.samples {
		sort.SliceStable(ss, func(i, j int) bool {
			a, b := ss[i], ss[j]
			if a.Key != b.Key {
				return a.Key < b.Key
			}
			if a.Version != b.Version {
				return a.Version < b.Version
			}
			return a.Dir < b.Dir
		})
		f, err := os.Create(filepath.Join(dir, client+".jsonl"))
		if err != nil {
			return nil, err
		}
		enc := json.NewEncoder(f)
		for _, s := range ss {
			if err := enc.Encode(s); err != nil {
				f.Close()
				return nil, err
			}
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
	}
	table := map[string]map[string][]int{}
	for client, keys := range r.counts {
		if strings.HasPrefix(client, sweepLabel) {
			continue
		}
		table[client] = map[string][]int{}
		for key, vers := range keys {
			var vs []int
			for v := range vers {
				vs = append(vs, int(v))
			}
			sort.Ints(vs)
			table[client][fmt.Sprintf("%d", key)] = vs
		}
	}
	return table, nil
}
