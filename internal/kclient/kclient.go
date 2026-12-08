// Package kclient is a minimal Kafka client built on the generated codec (kmsg).
// The web console uses it to ask the cluster what any client would ask: metadata,
// offsets, groups, and to fetch and produce. It is host code, not part of the
// deterministic core, and it is deliberately small: one request at a time per
// connection, no retries, no batching. Callers handle retriable errors.
package kclient

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// Client keeps one connection per broker address.
type Client struct {
	ClientID string
	Timeout  time.Duration // per request, when the context has no earlier deadline

	mu    sync.Mutex
	conns map[string]*brokerConn
}

type brokerConn struct {
	mu   sync.Mutex
	nc   net.Conn
	corr int32
}

// New returns a client.
func New(clientID string) *Client {
	return &Client{ClientID: clientID, Timeout: 10 * time.Second, conns: map[string]*brokerConn{}}
}

// Close closes every connection.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for addr, bc := range c.conns {
		if bc.nc != nil {
			bc.nc.Close()
		}
		delete(c.conns, addr)
	}
}

func (c *Client) conn(addr string) *brokerConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	bc := c.conns[addr]
	if bc == nil {
		bc = &brokerConn{}
		c.conns[addr] = bc
	}
	return bc
}

// Do sends one request to the broker at addr and returns its response. A
// transport error closes the connection; the next call dials again.
func (c *Client) Do(ctx context.Context, addr string, key, version int16, req kmsg.Message) (kmsg.Message, error) {
	bc := c.conn(addr)
	bc.mu.Lock()
	defer bc.mu.Unlock()
	deadline := time.Now().Add(c.Timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if bc.nc == nil {
		d := net.Dialer{Deadline: deadline}
		nc, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		bc.nc = nc
	}
	resp, err := bc.roundTrip(c.ClientID, deadline, key, version, req)
	if err != nil {
		bc.nc.Close()
		bc.nc = nil
	}
	return resp, err
}

func (bc *brokerConn) roundTrip(clientID string, deadline time.Time, key, version int16, req kmsg.Message) (kmsg.Message, error) {
	bc.corr++
	corr := bc.corr
	w := kmsg.Writer{B: make([]byte, 4, 256)}
	hdr := kmsg.RequestHeader{RequestApiKey: key, RequestApiVersion: version, CorrelationId: corr, ClientId: &clientID}
	hdr.Encode(&w, kmsg.RequestHeaderVersion(key, version))
	req.Encode(&w, version)
	binary.BigEndian.PutUint32(w.B, uint32(len(w.B)-4))
	bc.nc.SetDeadline(deadline)
	if _, err := bc.nc.Write(w.B); err != nil {
		return nil, err
	}
	var size [4]byte
	if _, err := io.ReadFull(bc.nc, size[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(size[:])
	if n > 256<<20 {
		return nil, fmt.Errorf("kclient: response of %d bytes", n)
	}
	frame := make([]byte, n)
	if _, err := io.ReadFull(bc.nc, frame); err != nil {
		return nil, err
	}
	r := kmsg.NewReader(frame)
	var rh kmsg.ResponseHeader
	rh.Decode(r, kmsg.ResponseHeaderVersion(key, version))
	if r.Err() == nil && rh.CorrelationId != corr {
		return nil, fmt.Errorf("kclient: response to correlation id %d, expected %d", rh.CorrelationId, corr)
	}
	resp := kmsg.NewResponse(key)
	resp.Decode(r, version)
	if r.Err() != nil {
		return nil, fmt.Errorf("kclient: decoding %d v%d response: %w", key, version, r.Err())
	}
	return resp, nil
}
