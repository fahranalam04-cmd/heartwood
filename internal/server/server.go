// Package server is the real-world host of the deterministic core: it wires a
// core.Node to TCP sockets, files and the clock (docs/DESIGN.md, section 10).
//
// Everything that decides behaviour happens on one goroutine, the loop, which owns
// the Node. Connection goroutines only do work that is a pure function of bytes:
// reading frames, decoding requests, encoding and writing responses.
package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/kclient"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// Config configures a Server.
type Config struct {
	Listen          string // address to listen on
	DataDir         string
	MaxRequestBytes int // a larger frame closes the connection before it is allocated
	Core            core.Config
	Logger          *slog.Logger
	// In a cluster (Core.Peers has more than one node): where this node listens
	// for the other nodes, and where it reaches each of them, by node id.
	PeerListen string
	PeerAddrs  map[int32]string
	// PeerBind, if set, is the local IP address outgoing peer links are made from.
	// It lets a firewall rule tell one node's traffic from another's when several
	// nodes share a machine (the network-partition test relies on that).
	PeerBind string
	// AdminListen, if set, is where the admin HTTP listener serves metrics, health,
	// readiness and the web console (admin.go, console.go).
	AdminListen string
	// Version is the build's version, for the metrics endpoint.
	Version string
}

// Server is a running broker.
type Server struct {
	cfg    Config
	log    *slog.Logger
	node   *core.Node
	ln     net.Listener
	lock   io.Closer
	start  time.Time
	events chan any
	quit   chan struct{}
	done   chan struct{}
	nextID atomic.Uint64
	wg     sync.WaitGroup

	conns map[core.ConnID]*conn // owned by the loop

	again bool // the loop has work to commit without waiting for an event

	peerLn net.Listener
	links  map[int32]*peerLink // outgoing links, by node id; read-only after Start

	metrics     *metrics
	admin       *http.Server
	adminLn     net.Listener
	console     *kclient.Client // the console's client connections to the brokers
	consoleOnce sync.Once
}

// conn is one client connection. Clients pipeline requests. Kafka promises that the
// requests of one connection are processed in order and answered in order, and
// clients may rely on a request seeing the effects of the one before it, so in
// general a request is handed to the core only when every earlier request of its
// connection has been answered. The exception is a run of Produce requests: a
// produce does not need to see the previous one committed, only to be appended
// after it, so consecutive produces go to the core together (up to maxInFlight),
// which is what lets one sync cover several requests of one producer. Answers go
// back in request order whatever order the core finishes them in.
type conn struct {
	id     core.ConnID
	nc     net.Conn
	out    chan core.Output // answers in request order, from the loop to the writer
	tokens chan struct{}    // one per request in flight; the reader takes, the writer gives back
	dead   chan struct{}    // closed when the connection is finished
	once   sync.Once
	// Owned by the loop: requests read but not yet handed to the core, the
	// requests in flight (oldest first), and their answers that are ready but
	// must wait for an older one.
	queued  []incoming
	waiting []inFlight
}

// incoming is a request as the reader hands it to the loop, with the time its
// last byte arrived (for the latency metrics).
type incoming struct {
	req *core.Request
	at  time.Time
}

type inFlight struct {
	corr    int32
	key     int16
	produce bool
	ready   bool
	out     core.Output
	at      time.Time
}

// maxInFlight bounds a connection's pipelined requests. Kafka's Java producer
// sends at most five; anything beyond the bound waits in the socket.
const maxInFlight = 8

func (c *conn) close() {
	c.once.Do(func() {
		close(c.dead)
		c.nc.Close()
	})
}

type connOpened struct{ c *conn }
type connGone struct{ c *conn }

// maxBatch bounds how many events the loop handles before it commits. It keeps a
// flood of requests from starving the acknowledgements that are waiting on EndBatch.
const maxBatch = 512

// Start opens the data directory, recovers the node and begins listening.
func Start(cfg Config) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.MaxRequestBytes == 0 {
		cfg.MaxRequestBytes = 100 << 20
	}
	fs := storage.OSFS{Root: cfg.DataDir}
	if err := fs.MkdirAll(""); err != nil {
		return nil, err
	}
	lock, err := lockDir(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	s := &Server{cfg: cfg, log: cfg.Logger, lock: lock, start: time.Now(),
		events: make(chan any, 1024), quit: make(chan struct{}), done: make(chan struct{}),
		conns: map[core.ConnID]*conn{}, metrics: newMetrics()}
	if cfg.Core.Seed == 0 {
		cfg.Core.Seed = seedFromOS()
	}
	cfg.Core.Logf = func(format string, args ...any) { s.log.Info(fmt.Sprintf(format, args...)) }
	s.node = core.New(cfg.Core, fs)
	began := time.Now()
	if err := s.node.Start(s.now()); err != nil {
		lock.Close()
		return nil, fmt.Errorf("recovering %s: %w", cfg.DataDir, err)
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		s.node.Shutdown()
		lock.Close()
		return nil, err
	}
	s.ln = ln
	if len(cfg.Core.Peers) > 1 {
		if err := s.startPeers(); err != nil {
			ln.Close()
			s.node.Shutdown()
			lock.Close()
			return nil, err
		}
	}
	s.log.Info("heartwood started", "listen", ln.Addr().String(), "data", cfg.DataDir,
		"cluster_id", s.node.ClusterID(), "node_id", cfg.Core.NodeID, "nodes", max(len(cfg.Core.Peers), 1),
		"recovery_ms", time.Since(began).Milliseconds())
	go s.loop()
	if cfg.AdminListen != "" {
		if err := s.startAdmin(); err != nil {
			s.Close()
			return nil, fmt.Errorf("admin listener: %w", err)
		}
		s.log.Info("admin listener started", "admin", s.adminLn.Addr().String())
	}
	s.wg.Add(1)
	go s.accept()
	return s, nil
}

// Addr returns the address the server is listening on.
func (s *Server) Addr() net.Addr { return s.ln.Addr() }

func (s *Server) now() core.Time {
	return core.Time{Mono: int64(time.Since(s.start)), Wall: time.Now().UnixMilli()}
}

// Close stops the server and closes every log cleanly.
func (s *Server) Close() error {
	if s.admin != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		s.admin.Shutdown(ctx)
		cancel()
		if s.console != nil {
			s.console.Close()
		}
	}
	s.ln.Close()
	if s.peerLn != nil {
		s.peerLn.Close()
	}
	close(s.quit)
	<-s.done
	s.wg.Wait()
	err := s.node.Shutdown()
	if cerr := s.lock.Close(); err == nil {
		err = cerr
	}
	s.log.Info("heartwood stopped")
	return err
}

func (s *Server) accept() {
	defer s.wg.Done()
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			return
		}
		if tc, ok := nc.(*net.TCPConn); ok {
			tc.SetNoDelay(true)
		}
		s.metrics.connsOpened.Add(1)
		c := &conn{id: core.ConnID(s.nextID.Add(1)), nc: nc, out: make(chan core.Output, maxInFlight+1),
			tokens: make(chan struct{}, maxInFlight), dead: make(chan struct{})}
		if !s.post(connOpened{c}) {
			nc.Close()
			return
		}
		s.wg.Add(2)
		go s.read(c)
		go s.write(c)
	}
}

// post hands an event to the loop; false means the server is shutting down.
func (s *Server) post(ev any) bool {
	select {
	case s.events <- ev:
		return true
	case <-s.quit:
		return false
	}
}

// read is a connection's reader: frame, decode, submit, wait for its turn.
func (s *Server) read(c *conn) {
	defer s.wg.Done()
	defer func() {
		c.close()
		s.post(connGone{c})
	}()
	var size [4]byte
	for {
		if _, err := io.ReadFull(c.nc, size[:]); err != nil {
			return
		}
		n := int(binary.BigEndian.Uint32(size[:]))
		if n > s.cfg.MaxRequestBytes {
			s.log.Warn("closing connection: request too large", "remote", c.nc.RemoteAddr().String(), "bytes", n)
			return
		}
		frame := make([]byte, n)
		if _, err := io.ReadFull(c.nc, frame); err != nil {
			return
		}
		at := time.Now()
		s.metrics.bytesIn.Add(uint64(4 + n))
		req, err := core.ParseRequest(c.id, frame)
		if err != nil {
			level := slog.LevelWarn
			if errors.Is(err, core.ErrUnsupported) {
				level = slog.LevelInfo
			}
			s.log.Log(context.Background(), level, "closing connection", "remote", c.nc.RemoteAddr().String(), "reason", err.Error())
			return
		}
		// Take a slot before submitting: when maxInFlight requests are unanswered
		// the connection is read no further, and the client's socket fills up.
		select {
		case c.tokens <- struct{}{}:
		case <-c.dead:
			return
		}
		if !s.post(incoming{req, at}) {
			return
		}
	}
}

// write is a connection's writer: encode and send what the loop decided.
func (s *Server) write(c *conn) {
	defer s.wg.Done()
	for {
		select {
		case o := <-c.out:
			switch o.Kind {
			case core.Respond:
				frame := core.EncodeResponse(o)
				if _, err := c.nc.Write(frame); err != nil {
					c.close()
					return
				}
				s.metrics.bytesOut.Add(uint64(len(frame)))
			case core.Close:
				c.close()
				return
			}
			select {
			case <-c.tokens: // this request is done; the reader may submit another
			default:
			}
		case <-c.dead:
			return
		}
	}
}

// loop is the only goroutine that touches the Node.
func (s *Server) loop() {
	defer close(s.done)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		if at, ok := s.node.NextDeadline(); ok {
			timer.Reset(max(time.Duration(at-s.now().Mono), 0))
		} else {
			timer.Reset(time.Hour)
		}
		if s.again {
			// Delivering answers released requests that were waiting their turn
			// and the core has handled them: commit and answer without waiting
			// for another event.
			s.again = false
		} else {
			select {
			case ev := <-s.events:
				s.handle(ev)
			case <-timer.C:
				s.node.Handle(s.now(), core.Tick{})
			case <-s.quit:
				for _, c := range s.conns {
					c.close()
				}
				return
			}
		}
	drain:
		for i := 1; i < maxBatch; i++ {
			select {
			case ev := <-s.events:
				s.handle(ev)
			default:
				break drain
			}
		}
		// The group-commit point: one sync covers everything appended above.
		s.node.EndBatch(s.now())
		for _, o := range s.node.TakeOutputs() {
			if o.Kind == core.SendPeer {
				s.sendPeer(o)
				continue
			}
			c := s.conns[o.Conn]
			if c == nil {
				continue // the connection went away while its request was pending
			}
			s.deliver(c, o)
		}
	}
}

func (s *Server) handle(ev any) {
	switch e := ev.(type) {
	case connOpened:
		s.conns[e.c.id] = e.c
	case connGone:
		delete(s.conns, e.c.id)
		s.node.Handle(s.now(), core.ConnClosed{Conn: e.c.id})
	case incoming:
		if c := s.conns[e.req.Conn]; c != nil {
			c.queued = append(c.queued, e)
			s.pump(c)
		}
	case *core.PeerMessage:
		s.node.Handle(s.now(), e)
	case inspectReq:
		e.fn()
		close(e.done)
	}
}

// deliver hands an answer to its connection's writer, in request order: an answer
// to a newer request waits until every older request of the connection has been
// answered. The writer's channel has room for everything in flight, so the loop
// never blocks here.
func (s *Server) deliver(c *conn, o core.Output) {
	if o.Kind == core.Close {
		select {
		case c.out <- o:
		case <-c.dead:
		}
		return
	}
	for i := range c.waiting {
		if w := &c.waiting[i]; !w.ready && w.corr == o.CorrelationID {
			w.ready, w.out = true, o
			break
		}
	}
	for len(c.waiting) > 0 && c.waiting[0].ready {
		select {
		case c.out <- c.waiting[0].out:
		case <-c.dead:
		}
		s.metrics.observe(c.waiting[0].key, time.Since(c.waiting[0].at))
		c.waiting = c.waiting[1:]
	}
	if len(c.queued) > 0 && s.pump(c) {
		s.again = true
	}
}

// pump hands the connection's queued requests to the core as far as the ordering
// rule allows: the next one goes when nothing of this connection is in flight, or
// when it is a Produce and everything in flight is a Produce too. It reports
// whether it handed anything over.
func (s *Server) pump(c *conn) bool {
	handed := false
	for len(c.queued) > 0 {
		req, at := c.queued[0].req, c.queued[0].at
		produce := req.Key == kmsg.KeyProduce
		if len(c.waiting) > 0 && !(produce && c.waiting[len(c.waiting)-1].produce) {
			break
		}
		c.queued = c.queued[1:]
		c.waiting = append(c.waiting, inFlight{corr: req.CorrelationID, key: req.Key, produce: produce, at: at})
		s.node.Handle(s.now(), req)
		handed = true
	}
	return handed
}
