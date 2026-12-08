package server

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
)

// The links between the nodes of a cluster. Each node dials every other node and
// uses that connection only to send; what it receives arrives on the connections
// the others dialled. A link is best effort: while it is down or its queue is
// full, messages are dropped, and Raft retries what matters. Frames are a 4-byte
// length followed by core.EncodePeer's bytes; a connection opens with one frame
// naming the sender.

const (
	peerQueue      = 1024
	peerMagic      = "heartwood-peer 1"
	peerDialPause  = 200 * time.Millisecond
	peerWriteLimit = 5 * time.Second
)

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
	dialer := net.Dialer{Timeout: time.Second}
	if ip := net.ParseIP(s.cfg.PeerBind); ip != nil {
		dialer.LocalAddr = &net.TCPAddr{IP: ip}
	}
	failedDials := 0
	for {
		nc, err := dialer.Dial("tcp", l.addr)
		var upAt, lastWrite time.Time
		var wrote uint64
		if err == nil {
			if tc, ok := nc.(*net.TCPConn); ok {
				tc.SetNoDelay(true)
			}
			err = writeFrame(nc, hello)
			upAt, lastWrite = time.Now(), time.Now()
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
			case <-s.quit:
				nc.Close()
				return
			}
		}
		if nc != nil {
			s.log.Info("peer link down", "peer", l.id, "addr", l.addr, "remote", nc.RemoteAddr().String(),
				"error", err.Error(), "up_ms", time.Since(upAt).Milliseconds(), "bytes_written", wrote,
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
