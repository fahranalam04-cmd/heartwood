package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
)

// The links between the nodes of a cluster. Each node dials every other node and
// uses that connection to send; what it receives arrives on the connections the
// others dialled. A link is best effort: while it is down or its queue is full,
// messages are dropped, and Raft retries what matters. Frames are a 4-byte length
// followed by core.EncodePeer's bytes; a connection opens with one frame naming the
// sender.
//
// The only thing that travels back on a link is a one-byte ping from the receiver,
// every quarter of an election timeout. The sender reads it, so it learns that a
// link is dead without having to write to it: at once when the peer closes or
// resets the connection, and within one election timeout when the peer has gone
// silent. Without that, a link to a peer whose address has vanished (a replaced
// Kubernetes pod comes back with a new IP) looked healthy to a node with nothing to
// send on it, and the first messages it did send, its votes, went nowhere until
// the socket's send buffer filled (docs/BUILD_NOTES.md 26).

const (
	peerQueue      = 1024
	peerMagic      = "heartwood-peer 1"
	peerDialPause  = 200 * time.Millisecond
	peerWriteLimit = 5 * time.Second
	peerPing       = 0 // the byte a receiver sends back to say it is alive
)

// peerTimes gives how often a receiver pings and how long a sender waits without a
// ping before it gives up a link. Both follow the election timeout, so a link that
// died silently is replaced within one election timeout. The peer magic is
// unchanged: a node of the previous version never pings and never reads what is
// pinged to it, and watchLink only applies the idle limit to a peer that has pinged
// at least once, so mixed versions keep working during a rolling upgrade.
func (s *Server) peerTimes() (every, idle time.Duration) {
	base := time.Duration(s.cfg.Core.ElectionTimeoutMs) * time.Millisecond
	if base <= 0 {
		base = time.Second // core.DefaultConfig's election timeout
	}
	return base / 4, base
}

type peerLink struct {
	id   int32
	addr string
	out  chan []byte
}

func (s *Server) startPeers() error {
	if s.cfg.PeerListen == "" {
		return fmt.Errorf("a cluster node needs an address to listen on for its peers")
	}
	ln, err := net.Listen("tcp", s.cfg.PeerListen)
	if err != nil {
		return fmt.Errorf("peer listener: %w", err)
	}
	s.peerLn = ln
	s.links = map[int32]*peerLink{}
	for _, p := range s.cfg.Core.Peers {
		if p.ID == s.cfg.Core.NodeID {
			continue
		}
		addr := s.cfg.PeerAddrs[p.ID]
		if addr == "" {
			ln.Close()
			return fmt.Errorf("no peer address for node %d", p.ID)
		}
		l := &peerLink{id: p.ID, addr: addr, out: make(chan []byte, peerQueue)}
		s.links[p.ID] = l
		s.wg.Add(1)
		go s.peerSend(l)
	}
	s.wg.Add(1)
	go s.peerAccept()
	return nil
}

// sendPeer queues a message for another node, or drops it if the link is backed up.
func (s *Server) sendPeer(o core.Output) {
	l := s.links[o.Peer]
	if l == nil {
		return
	}
	select {
	case l.out <- core.EncodePeer(o.Body):
	default:
		s.metrics.peerDrops.Add(1)
	}
}

func writeFrame(nc net.Conn, payload []byte) error {
	var size [4]byte
	binary.BigEndian.PutUint32(size[:], uint32(len(payload)))
	nc.SetWriteDeadline(time.Now().Add(peerWriteLimit))
	if _, err := nc.Write(size[:]); err != nil {
		return err
	}
	_, err := nc.Write(payload)
	return err
}

// peerSend keeps one outgoing link alive and writes what the loop queues for it.
func (s *Server) peerSend(l *peerLink) {
	defer s.wg.Done()
	hello := binary.BigEndian.AppendUint32([]byte(peerMagic), uint32(s.cfg.Core.NodeID))
	_, idle := s.peerTimes()
	dialer := net.Dialer{Timeout: time.Second}
	if ip := net.ParseIP(s.cfg.PeerBind); ip != nil {
		dialer.LocalAddr = &net.TCPAddr{IP: ip}
	}
	failedDials := 0
	for {
		nc, err := dialer.Dial("tcp", l.addr)
		var upAt, lastWrite time.Time
		var wrote uint64
		gone := make(chan error, 1)
		if err == nil {
			if tc, ok := nc.(*net.TCPConn); ok {
				tc.SetNoDelay(true)
			}
			err = writeFrame(nc, hello)
			upAt, lastWrite = time.Now(), time.Now()
			s.wg.Add(1)
			go s.watchLink(nc, idle, gone)
			s.log.Info("peer link up", "peer", l.id, "addr", l.addr, "remote", nc.RemoteAddr().String(),
				"local", nc.LocalAddr().String(), "failed_dials", failedDials)
			failedDials = 0
		} else {
			// A dial fails every 200 ms while a peer is away; the first failure and
			// every 25th are enough to see what the name resolved to.
			if failedDials%25 == 0 {
				s.log.Info("peer dial failed", "peer", l.id, "addr", l.addr, "error", err.Error(), "failed_dials", failedDials)
			}
			failedDials++
		}
		for err == nil {
			select {
			case payload := <-l.out:
				if err = writeFrame(nc, payload); err == nil {
					s.metrics.peerBytesOut.Add(uint64(4 + len(payload)))
					wrote += uint64(4 + len(payload))
					lastWrite = time.Now()
				}
			case err = <-gone:
			case <-s.quit:
				nc.Close()
				return
			}
		}
		if nc != nil {
			s.log.Info("peer link down", "peer", l.id, "addr", l.addr, "remote", nc.RemoteAddr().String(),
				"local", nc.LocalAddr().String(), "error", err.Error(), "up_ms", time.Since(upAt).Milliseconds(), "bytes_written", wrote,
				"ms_since_last_good_write", time.Since(lastWrite).Milliseconds())
			nc.Close()
		}
		// What was queued for a dead link is stale by the time it is back.
		for drained := false; !drained; {
			select {
			case <-l.out:
				s.metrics.peerDrops.Add(1)
			default:
				drained = true
			}
		}
		select {
		case <-time.After(peerDialPause):
		case <-s.quit:
			return
		}
	}
}

// watchLink reads the way back of an outgoing link, which carries nothing but the
// receiver's pings, and reports on gone when the link is dead: the peer closed or
// reset it, or, once the peer has pinged at least once, no ping came for idle. It
// returns when the connection is closed, whoever closes it.
func (s *Server) watchLink(nc net.Conn, idle time.Duration, gone chan<- error) {
	defer s.wg.Done()
	buf := make([]byte, 64)
	pinged := false
	for {
		if pinged {
			nc.SetReadDeadline(time.Now().Add(idle))
		}
		n, err := nc.Read(buf)
		if n > 0 {
			pinged = true
		}
		if err != nil {
			switch {
			case errors.Is(err, os.ErrDeadlineExceeded):
				err = fmt.Errorf("no ping from the peer for %s", idle)
			case errors.Is(err, io.EOF):
				err = errors.New("the peer closed the link")
			}
			gone <- err // buffered: never blocks, and only one is ever sent
			return
		}
	}
}

// pingPeer tells the sender of an incoming link, every `every`, that this node is
// alive, until stop. A ping that cannot be written within idle means the sender is
// gone or not reading: the connection is closed, and a live sender redials.
func (s *Server) pingPeer(nc net.Conn, every, idle time.Duration, stop <-chan struct{}) {
	defer s.wg.Done()
	t := time.NewTicker(every)
	defer t.Stop()
	ping := []byte{peerPing}
	for {
		nc.SetWriteDeadline(time.Now().Add(idle))
		if _, err := nc.Write(ping); err != nil {
			nc.Close()
			return
		}
		select {
		case <-t.C:
		case <-stop:
			return
		case <-s.quit:
			return
		}
	}
}

func (s *Server) peerAccept() {
	defer s.wg.Done()
	for {
		nc, err := s.peerLn.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go s.peerReceive(nc)
	}
}

// peerReceive reads one incoming link: decode, hand to the loop.
func (s *Server) peerReceive(nc net.Conn) {
	defer s.wg.Done()
	defer nc.Close()
	go func() {
		<-s.quit
		nc.Close()
	}()
	read := func() ([]byte, error) {
		var size [4]byte
		if _, err := io.ReadFull(nc, size[:]); err != nil {
			return nil, err
		}
		n := int(binary.BigEndian.Uint32(size[:]))
		if n > s.cfg.MaxRequestBytes {
			return nil, fmt.Errorf("peer frame of %d bytes", n)
		}
		frame := make([]byte, n)
		_, err := io.ReadFull(nc, frame)
		s.metrics.peerBytesIn.Add(uint64(4 + n))
		return frame, err
	}
	hello, err := read()
	if err != nil || len(hello) != len(peerMagic)+4 || string(hello[:len(peerMagic)]) != peerMagic {
		return
	}
	from := int32(binary.BigEndian.Uint32(hello[len(peerMagic):]))
	if s.links[from] == nil {
		s.log.Warn("closing a peer connection from a node that is not in the cluster list", "node", from, "remote", nc.RemoteAddr().String())
		return
	}
	s.log.Info("peer connection accepted", "peer", from, "remote", nc.RemoteAddr().String())
	every, idle := s.peerTimes()
	stop := make(chan struct{})
	defer close(stop)
	s.wg.Add(1)
	go s.pingPeer(nc, every, idle, stop)
	for {
		frame, err := read()
		if err != nil {
			s.log.Info("peer connection closed", "peer", from, "remote", nc.RemoteAddr().String(), "error", err.Error())
			return
		}
		msg, err := core.DecodePeer(frame)
		if err != nil {
			s.log.Warn("closing a peer connection", "node", from, "reason", err.Error())
			return
		}
		if !s.post(&core.PeerMessage{From: from, Msg: msg}) {
			return
		}
	}
}
