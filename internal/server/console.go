package server

import (
	"context"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"sort"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/fahranalam04-cmd/heartwood/internal/kclient"
	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// The web console (docs/DESIGN.md 10.1): static files embedded in the binary,
// and a small JSON API under /api/. The API answers by asking the cluster over
// the Kafka protocol, exactly as a client would (internal/kclient): metadata from
// this node, offsets from each partition's leader, groups from each node that
// coordinates some. So the console on any node of a cluster shows the whole
// cluster, and what it shows is what clients see.

//go:embed console
var consoleFiles embed.FS

func (s *Server) consoleRoutes(mux *http.ServeMux) {
	static, _ := fs.Sub(consoleFiles, "console")
	mux.Handle("GET /", http.FileServerFS(static))
	mux.HandleFunc("GET /api/overview", s.apiOverview)
	mux.HandleFunc("GET /api/tail", s.apiTail)
	mux.HandleFunc("POST /api/produce", s.apiProduce)
}

// API versions the console sends: all served by Heartwood (protocol/SUPPORTED.md).
const (
	vMetadata       = 12
	vListOffsets    = 7
	vListGroups     = 5
	vDescribeGroups = 6
	vOffsetFetch    = 7
	vFetch          = 11
	vProduce        = 9
)

// selfAddr is where the console reaches this node's Kafka listener.
func (s *Server) selfAddr() string {
	addr := s.ln.Addr().(*net.TCPAddr)
	if addr.IP.IsUnspecified() {
		return net.JoinHostPort("127.0.0.1", strconv.Itoa(addr.Port))
	}
	return addr.String()
}

func (s *Server) kafka() *kclient.Client {
	s.consoleOnce.Do(func() { s.console = kclient.New("heartwood-console") })
	return s.console
}

type brokerView struct {
	ID         int32  `json:"id"`
	Host       string `json:"host"`
	Port       int32  `json:"port"`
	Controller bool   `json:"controller"`
}

type partitionView struct {
	Partition     int32   `json:"partition"`
	Leader        int32   `json:"leader"`
	LeaderEpoch   int32   `json:"leader_epoch"`
	Replicas      []int32 `json:"replicas"`
	ISR           []int32 `json:"isr"`
	LogStart      int64   `json:"log_start"`
	HighWatermark int64   `json:"high_watermark"`
	Error         string  `json:"error,omitempty"`
}

type topicView struct {
	Name       string          `json:"name"`
	ID         string          `json:"id"`
	Internal   bool            `json:"internal"`
	Partitions []partitionView `json:"partitions"`
	Error      string          `json:"error,omitempty"`
}

type groupOffsetView struct {
	Topic         string `json:"topic"`
	Partition     int32  `json:"partition"`
	Committed     int64  `json:"committed"`
	HighWatermark int64  `json:"high_watermark"`
	Lag           int64  `json:"lag"`
}

type groupMemberView struct {
	ID       string `json:"id"`
	ClientID string `json:"client_id"`
	Host     string `json:"host"`
}

type consumerGroupView struct {
	ID          string            `json:"id"`
	State       string            `json:"state"`
	Protocol    string            `json:"protocol"`
	Coordinator int32             `json:"coordinator"`
	Members     []groupMemberView `json:"members"`
	Offsets     []groupOffsetView `json:"offsets"`
	TotalLag    int64             `json:"total_lag"`
	Error       string            `json:"error,omitempty"`
}

type localGroupView struct {
	Name          string `json:"name"`
	Role          string `json:"role"`
	Term          int32  `json:"term"`
	Leader        int32  `json:"leader"`
	HighWatermark int64  `json:"high_watermark"`
	LogEnd        int64  `json:"log_end"`
	SizeBytes     int64  `json:"size_bytes"`
	Segments      int    `json:"segments"`
}

type overview struct {
	NodeID    int32               `json:"node_id"`
	ClusterID string              `json:"cluster_id"`
	Version   string              `json:"version"`
	Ready     bool                `json:"ready"`
	Reason    string              `json:"ready_reason"`
	Brokers   []brokerView        `json:"brokers"`
	Topics    []topicView         `json:"topics"`
	Groups    []consumerGroupView `json:"groups"`
	Local     []localGroupView    `json:"local_raft_groups"`
	Errors    []string            `json:"errors,omitempty"`
	TookMs    int64               `json:"took_ms"`
}

func errName(code int16) string {
	if code == 0 {
		return ""
	}
	if name, ok := errorNames[code]; ok {
		return name
	}
	return fmt.Sprintf("error %d", code)
}

// The error codes the console is likely to meet, by their protocol names.
var errorNames = map[int16]string{
	-1: "UNKNOWN_SERVER_ERROR", 1: "OFFSET_OUT_OF_RANGE", 3: "UNKNOWN_TOPIC_OR_PARTITION", 5: "LEADER_NOT_AVAILABLE",
	6: "NOT_LEADER_OR_FOLLOWER", 7: "REQUEST_TIMED_OUT", 10: "MESSAGE_TOO_LARGE", 14: "COORDINATOR_LOAD_IN_PROGRESS",
	15: "COORDINATOR_NOT_AVAILABLE", 16: "NOT_COORDINATOR", 17: "INVALID_TOPIC_EXCEPTION", 41: "NOT_CONTROLLER",
	56: "KAFKA_STORAGE_ERROR", 74: "FENCED_LEADER_EPOCH", 75: "UNKNOWN_LEADER_EPOCH",
}

// metadata asks this node for the whole cluster's metadata.
func (s *Server) metadata(ctx context.Context) (*kmsg.MetadataResponse, error) {
	req := &kmsg.MetadataRequest{}
	req.SetDefaults()
	req.Topics = nil
	resp, err := s.kafka().Do(ctx, s.selfAddr(), kmsg.KeyMetadata, vMetadata, req)
	if err != nil {
		return nil, err
	}
	return resp.(*kmsg.MetadataResponse), nil
}

func brokerAddrs(md *kmsg.MetadataResponse) map[int32]string {
	out := map[int32]string{}
	for _, b := range md.Brokers {
		out[b.NodeId] = net.JoinHostPort(b.Host, strconv.Itoa(int(b.Port)))
	}
	return out
}

// listOffsets asks one broker for one kind of offset (-1 latest, -2 earliest) of
// the given partitions.
func (s *Server) listOffsets(ctx context.Context, addr string, ts int64, parts map[string][]int32) (map[string]map[int32]int64, error) {
	req := &kmsg.ListOffsetsRequest{}
	req.SetDefaults()
	req.ReplicaId = -1
	names := make([]string, 0, len(parts))
	for name := range parts {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		t := kmsg.ListOffsetsRequestListOffsetsTopic{Name: name}
		for _, p := range parts[name] {
			lp := kmsg.ListOffsetsRequestListOffsetsPartition{}
			lp.SetDefaults()
			lp.PartitionIndex, lp.Timestamp = p, ts
			t.Partitions = append(t.Partitions, lp)
		}
		req.Topics = append(req.Topics, t)
	}
	resp, err := s.kafka().Do(ctx, addr, kmsg.KeyListOffsets, vListOffsets, req)
	if err != nil {
		return nil, err
	}
	out := map[string]map[int32]int64{}
	for _, t := range resp.(*kmsg.ListOffsetsResponse).Topics {
		out[t.Name] = map[int32]int64{}
		for _, p := range t.Partitions {
			if p.ErrorCode == 0 {
				out[t.Name][p.PartitionIndex] = p.Offset
			} else {
				out[t.Name][p.PartitionIndex] = -1
			}
		}
	}
	return out, nil
}

func (s *Server) apiOverview(w http.ResponseWriter, r *http.Request) {
	began := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	ov := overview{Version: s.cfg.Version}
	sn, err := s.snapshot(ctx)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": err.Error()})
		return
	}
	ov.NodeID, ov.ClusterID = sn.nodeID, sn.cluster
	ov.Ready, ov.Reason = sn.readiness()
	for _, g := range sn.groups {
		ov.Local = append(ov.Local, localGroupView{Name: g.name, Role: g.role, Term: g.term, Leader: g.leader,
			HighWatermark: g.hw, LogEnd: g.end, SizeBytes: g.size, Segments: g.segments})
	}
	md, err := s.metadata(ctx)
	if err != nil {
		ov.Errors = append(ov.Errors, "metadata: "+err.Error())
		ov.TookMs = time.Since(began).Milliseconds()
		writeJSON(w, http.StatusOK, ov)
		return
	}
	addrs := brokerAddrs(md)
	for _, b := range md.Brokers {
		ov.Brokers = append(ov.Brokers, brokerView{ID: b.NodeId, Host: b.Host, Port: b.Port, Controller: b.NodeId == md.ControllerId})
	}
	sort.Slice(ov.Brokers, func(i, j int) bool { return ov.Brokers[i].ID < ov.Brokers[j].ID })

	// Offsets: one request per leader for the latest offsets (the high watermark)
	// and one for the earliest.
	byLeader := map[int32]map[string][]int32{}
	for _, t := range md.Topics {
		if t.Name == nil {
			continue
		}
		for _, p := range t.Partitions {
			if p.ErrorCode == 0 && p.LeaderId >= 0 {
				if byLeader[p.LeaderId] == nil {
					byLeader[p.LeaderId] = map[string][]int32{}
				}
				byLeader[p.LeaderId][*t.Name] = append(byLeader[p.LeaderId][*t.Name], p.PartitionIndex)
			}
		}
	}
	latest := map[string]map[int32]int64{}
	earliest := map[string]map[int32]int64{}
	leaders := make([]int32, 0, len(byLeader))
	for id := range byLeader {
		leaders = append(leaders, id)
	}
	sort.Slice(leaders, func(i, j int) bool { return leaders[i] < leaders[j] })
	for _, id := range leaders {
		for _, kind := range []struct {
			ts  int64
			out map[string]map[int32]int64
		}{{-1, latest}, {-2, earliest}} {
			got, err := s.listOffsets(ctx, addrs[id], kind.ts, byLeader[id])
			if err != nil {
				ov.Errors = append(ov.Errors, fmt.Sprintf("offsets from node %d: %v", id, err))
				continue
			}
			for name, parts := range got {
				if kind.out[name] == nil {
					kind.out[name] = map[int32]int64{}
				}
				for p, off := range parts {
					kind.out[name][p] = off
				}
			}
		}
	}
	for _, t := range md.Topics {
		if t.Name == nil {
			continue
		}
		tv := topicView{Name: *t.Name, ID: hex.EncodeToString(t.TopicId[:]), Internal: t.IsInternal, Error: errName(t.ErrorCode)}
		for _, p := range t.Partitions {
			pv := partitionView{Partition: p.PartitionIndex, Leader: p.LeaderId, LeaderEpoch: p.LeaderEpoch,
				Replicas: p.ReplicaNodes, ISR: p.IsrNodes, LogStart: -1, HighWatermark: -1, Error: errName(p.ErrorCode)}
			if v, ok := latest[*t.Name][p.PartitionIndex]; ok {
				pv.HighWatermark = v
			}
			if v, ok := earliest[*t.Name][p.PartitionIndex]; ok {
				pv.LogStart = v
			}
			tv.Partitions = append(tv.Partitions, pv)
		}
		sort.Slice(tv.Partitions, func(i, j int) bool { return tv.Partitions[i].Partition < tv.Partitions[j].Partition })
		ov.Topics = append(ov.Topics, tv)
	}
	sort.Slice(ov.Topics, func(i, j int) bool { return ov.Topics[i].Name < ov.Topics[j].Name })

	ov.Groups, ov.Errors = s.consumerGroups(ctx, md, addrs, latest, ov.Errors)
	ov.TookMs = time.Since(began).Milliseconds()
	writeJSON(w, http.StatusOK, ov)
}

// consumerGroups asks every node which groups it coordinates, then each
// coordinator for its groups' members and committed offsets.
func (s *Server) consumerGroups(ctx context.Context, md *kmsg.MetadataResponse, addrs map[int32]string,
	latest map[string]map[int32]int64, errs []string) ([]consumerGroupView, []string) {
	var out []consumerGroupView
	for _, b := range md.Brokers {
		addr := addrs[b.NodeId]
		lreq := &kmsg.ListGroupsRequest{}
		lreq.SetDefaults()
		resp, err := s.kafka().Do(ctx, addr, kmsg.KeyListGroups, vListGroups, lreq)
		if err != nil {
			errs = append(errs, fmt.Sprintf("groups of node %d: %v", b.NodeId, err))
			continue
		}
		lg := resp.(*kmsg.ListGroupsResponse)
		if len(lg.Groups) == 0 {
			continue
		}
		dreq := &kmsg.DescribeGroupsRequest{}
		dreq.SetDefaults()
		for _, g := range lg.Groups {
			dreq.Groups = append(dreq.Groups, g.GroupId)
		}
		dresp, err := s.kafka().Do(ctx, addr, kmsg.KeyDescribeGroups, vDescribeGroups, dreq)
		if err != nil {
			errs = append(errs, fmt.Sprintf("describing groups on node %d: %v", b.NodeId, err))
			continue
		}
		for _, d := range dresp.(*kmsg.DescribeGroupsResponse).Groups {
			gv := consumerGroupView{ID: d.GroupId, State: d.GroupState, Protocol: d.ProtocolData, Coordinator: b.NodeId, Error: errName(d.ErrorCode)}
			for _, m := range d.Members {
				gv.Members = append(gv.Members, groupMemberView{ID: m.MemberId, ClientID: m.ClientId, Host: m.ClientHost})
			}
			oreq := &kmsg.OffsetFetchRequest{}
			oreq.SetDefaults()
			oreq.GroupId, oreq.Topics = d.GroupId, nil
			oresp, err := s.kafka().Do(ctx, addr, kmsg.KeyOffsetFetch, vOffsetFetch, oreq)
			if err != nil {
				gv.Error = "offsets: " + err.Error()
			} else {
				of := oresp.(*kmsg.OffsetFetchResponse)
				if of.ErrorCode != 0 {
					gv.Error = errName(of.ErrorCode)
				}
				for _, t := range of.Topics {
					for _, p := range t.Partitions {
						if p.ErrorCode != 0 || p.CommittedOffset < 0 {
							continue
						}
						ov := groupOffsetView{Topic: t.Name, Partition: p.PartitionIndex, Committed: p.CommittedOffset, HighWatermark: -1}
						if h, ok := latest[t.Name][p.PartitionIndex]; ok && h >= 0 {
							ov.HighWatermark, ov.Lag = h, max(h-p.CommittedOffset, 0)
							gv.TotalLag += ov.Lag
						}
						gv.Offsets = append(gv.Offsets, ov)
					}
				}
			}
			out = append(out, gv)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, errs
}

// leaderOf returns the address of a partition's leader.
func (s *Server) leaderOf(ctx context.Context, topic string, partition int32) (string, error) {
	md, err := s.metadata(ctx)
	if err != nil {
		return "", err
	}
	addrs := brokerAddrs(md)
	for _, t := range md.Topics {
		if t.Name == nil || *t.Name != topic {
			continue
		}
		if t.ErrorCode != 0 {
			return "", errors.New(errName(t.ErrorCode))
		}
		for _, p := range t.Partitions {
			if p.PartitionIndex == partition {
				if p.LeaderId < 0 || addrs[p.LeaderId] == "" {
					return "", fmt.Errorf("partition %d has no leader right now", partition)
				}
				return addrs[p.LeaderId], nil
			}
		}
		return "", fmt.Errorf("topic %s has no partition %d", topic, partition)
	}
	return "", fmt.Errorf("no topic named %q", topic)
}

type tailRecord struct {
	Offset    int64  `json:"offset"`
	Timestamp int64  `json:"timestamp"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	Encoding  string `json:"encoding"` // "utf8", "hex" (not valid UTF-8; first 256 bytes), or "compressed"
	Note      string `json:"note,omitempty"`
}

var codecNames = []string{"none", "gzip", "snappy", "lz4", "zstd"}

// showBytes renders a key or value for the page: text if it is UTF-8, else hex.
func showBytes(b []byte) (string, string) {
	if b == nil {
		return "", "null"
	}
	if utf8.Valid(b) {
		if len(b) > 4096 {
			return string(b[:4096]) + "…", "utf8"
		}
		return string(b), "utf8"
	}
	if len(b) > 256 {
		return hex.EncodeToString(b[:256]) + "…", "hex"
	}
	return hex.EncodeToString(b), "hex"
}

// apiTail reads a partition from an offset (a long poll of up to one second) and
// returns its records. offset=-1 starts a few records before the end.
func (s *Server) apiTail(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	q := r.URL.Query()
	topic := q.Get("topic")
	partition, err1 := strconv.Atoi(q.Get("partition"))
	offset, err2 := strconv.ParseInt(q.Get("offset"), 10, 64)
	if topic == "" || err1 != nil || err2 != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "want topic, partition and offset"})
		return
	}
	addr, err := s.leaderOf(ctx, topic, int32(partition))
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"error": err.Error(), "next_offset": offset})
		return
	}
	if offset < 0 {
		ends, err := s.listOffsets(ctx, addr, -1, map[string][]int32{topic: {int32(partition)}})
		starts, err2 := s.listOffsets(ctx, addr, -2, map[string][]int32{topic: {int32(partition)}})
		if err != nil || err2 != nil {
			writeJSON(w, http.StatusOK, map[string]any{"error": fmt.Sprint(err, err2), "next_offset": offset})
			return
		}
		offset = max(ends[topic][int32(partition)]-10, starts[topic][int32(partition)], 0)
	}
	req := &kmsg.FetchRequest{}
	req.SetDefaults()
	req.ReplicaId, req.MaxWaitMs, req.MinBytes, req.MaxBytes = -1, 1000, 1, 1<<20
	req.Topics = []kmsg.FetchRequestFetchTopic{{Topic: topic, Partitions: []kmsg.FetchRequestFetchPartition{{
		Partition: int32(partition), CurrentLeaderEpoch: -1, FetchOffset: offset, LastFetchedEpoch: -1, LogStartOffset: -1, PartitionMaxBytes: 1 << 20}}}}
	resp, err := s.kafka().Do(ctx, addr, kmsg.KeyFetch, vFetch, req)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"error": err.Error(), "next_offset": offset})
		return
	}
	fr := resp.(*kmsg.FetchResponse)
	if len(fr.Responses) != 1 || len(fr.Responses[0].Partitions) != 1 {
		writeJSON(w, http.StatusOK, map[string]any{"error": "unexpected fetch response", "next_offset": offset})
		return
	}
	pd := fr.Responses[0].Partitions[0]
	out := map[string]any{"high_watermark": pd.HighWatermark, "log_start": pd.LogStartOffset, "leader_address": addr}
	if pd.ErrorCode != 0 {
		out["error"], out["next_offset"] = errName(pd.ErrorCode), offset
		writeJSON(w, http.StatusOK, out)
		return
	}
	var recs []tailRecord
	next := offset
	for rest := pd.Records; len(rest) > 0; {
		h, err := record.ParseHeader(rest)
		if err != nil || h.Size() > len(rest) {
			break // a partial batch at the end of the response
		}
		batch := rest[:h.Size()]
		rest = rest[h.Size():]
		if h.LastOffset() < next {
			continue
		}
		switch {
		case h.IsControl():
		case h.Codec() != 0:
			// The broker never decompresses (docs/DESIGN.md 4.5), and neither does
			// its console: a compressed batch is shown as what it is.
			codec := "codec " + strconv.Itoa(h.Codec())
			if h.Codec() < len(codecNames) {
				codec = codecNames[h.Codec()]
			}
			recs = append(recs, tailRecord{Offset: h.BaseOffset, Timestamp: h.BaseTimestamp, Encoding: "compressed",
				Note: fmt.Sprintf("%s batch: offsets %d to %d, %d records", codec, h.BaseOffset, h.LastOffset(), h.RecordCount)})
		default:
			record.EachRecord(batch, func(rc record.Record) bool {
				off := h.BaseOffset + int64(rc.OffsetDelta)
				if off < next {
					return true
				}
				tr := tailRecord{Offset: off, Timestamp: h.BaseTimestamp + rc.TimestampDelta}
				var kenc string
				tr.Key, kenc = showBytes(rc.Key)
				tr.Value, tr.Encoding = showBytes(rc.Value)
				if kenc == "hex" {
					tr.Note = "key shown in hex"
				}
				recs = append(recs, tr)
				return true
			})
		}
		next = h.NextOffset()
		if len(recs) >= 200 {
			break
		}
	}
	out["records"], out["next_offset"] = recs, next
	writeJSON(w, http.StatusOK, out)
}

type produceForm struct {
	Topic     string  `json:"topic"`
	Partition int32   `json:"partition"`
	Key       *string `json:"key"`
	Value     string  `json:"value"`
}

// apiProduce writes one record with acks=all to a partition's leader.
func (s *Server) apiProduce(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	var f produceForm
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&f); err != nil || f.Topic == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "want JSON {topic, partition, key, value}"})
		return
	}
	addr, err := s.leaderOf(ctx, f.Topic, f.Partition)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"error": err.Error()})
		return
	}
	rec := record.SimpleRecord{Value: []byte(f.Value)}
	if f.Key != nil {
		rec.Key = []byte(*f.Key)
	}
	req := &kmsg.ProduceRequest{}
	req.SetDefaults()
	req.Acks, req.TimeoutMs = -1, 10000
	req.TopicData = []kmsg.ProduceRequestTopicProduceData{{Name: f.Topic,
		PartitionData: []kmsg.ProduceRequestPartitionProduceData{{Index: f.Partition, Records: record.Build(time.Now().UnixMilli(), false, []record.SimpleRecord{rec})}}}}
	resp, err := s.kafka().Do(ctx, addr, kmsg.KeyProduce, vProduce, req)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"error": err.Error()})
		return
	}
	pr := resp.(*kmsg.ProduceResponse)
	if len(pr.Responses) != 1 || len(pr.Responses[0].PartitionResponses) != 1 {
		writeJSON(w, http.StatusOK, map[string]any{"error": "unexpected produce response"})
		return
	}
	p := pr.Responses[0].PartitionResponses[0]
	if p.ErrorCode != 0 {
		writeJSON(w, http.StatusOK, map[string]any{"error": errName(p.ErrorCode)})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"offset": p.BaseOffset, "leader_address": addr})
}
