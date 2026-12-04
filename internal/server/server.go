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
	"sync"
	"sync/atomic"
	"time"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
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

	peerLn net.Listener
	links  map[int32]*peerLink // outgoing links, by node id; read-only after Start
}

// conn is one client connection.
type conn struct {
	id   core.ConnID
	nc   net.Conn
	out  chan core.Output // outputs for this connection, from the loop to the writer
	turn chan struct{}    // the writer tells the reader it may submit the next request
	dead chan struct{}    // closed when the connection is finished
	once sync.Once
}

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
		conns: map[core.ConnID]*conn{}}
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
		c := &conn{id: core.ConnID(s.nextID.Add(1)), nc: nc, out: make(chan core.Output, 4),
			turn: make(chan struct{}, 1), dead: make(chan struct{})}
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
		req, err := core.ParseRequest(c.id, frame)
		if err != nil {
			level := slog.LevelWarn
			if errors.Is(err, core.ErrUnsupported) {
				level = slog.LevelInfo
			}
			s.log.Log(context.Background(), level, "closing connection", "remote", c.nc.RemoteAddr().String(), "reason", err.Error())
			return
		}
		if !s.post(req) {
			return
		}
		// Per-connection ordering: the next request is not read until this one
		// has been answered (or released, for a produce with acks=0).
		select {
		case <-c.turn:
		case <-c.dead:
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
				if _, err := c.nc.Write(core.EncodeResponse(o)); err != nil {
					c.close()
					return
				}
			case core.Close:
				c.close()
				return
			}
			select {
			case c.turn <- struct{}{}:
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
			select {
			case c.out <- o:
			case <-c.dead:
			}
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
	case *core.Request:
		s.node.Handle(s.now(), e)
	case *core.PeerMessage:
		s.node.Handle(s.now(), e)
	}
}
