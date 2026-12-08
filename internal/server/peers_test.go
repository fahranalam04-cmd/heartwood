package server

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// The tests in this file are about one failure (docs/BUILD_NOTES.md 26): on
// Kubernetes a replaced pod comes back with a new IP, and a peer link still
// connected to the old IP is dead in a way TCP does not report. The old process
// closed its end, so a FIN arrived, but the outgoing link never reads, so nothing
// saw it; once the old pod's network namespace is gone, writes to that IP are
// neither acknowledged nor refused, they only fill the socket's send buffer. A node
// that leads nothing writes to its peers only when it campaigns, so such a link can
// sit unnoticed until the moment it is needed.

// fakePeer is the receiving end of one node's outgoing link, scripted by serve.
type fakePeer struct {
	ln       net.Listener
	accepted chan net.Conn
}

func newFakePeer(t *testing.T, serve func(net.Conn)) *fakePeer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakePeer{ln: ln, accepted: make(chan net.Conn, 16)}
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			f.accepted <- nc
			go serve(nc)
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return f
}

// readHello reads the frame that opens a link and checks it. A read error is not
// the sender's fault here (the test may have closed the connection), so it only
// ends the script; a wrong hello fails the test.
func readHello(t *testing.T, nc net.Conn) bool {
	var size [4]byte
	if _, err := io.ReadFull(nc, size[:]); err != nil {
		return false
	}
	hello := make([]byte, int(size[0])<<24|int(size[1])<<16|int(size[2])<<8|int(size[3]))
	if _, err := io.ReadFull(nc, hello); err != nil {
		return false
	}
	if len(hello) != len(peerMagic)+4 || string(hello[:len(peerMagic)]) != peerMagic {
		t.Errorf("bad hello %q", hello)
		return false
	}
	return true
}

// startLink runs one outgoing link of a bare server (node 1, election base 200 ms)
// to addr, with nothing queued on it.
func startLink(t *testing.T, addr string) {
	t.Helper()
	s := &Server{cfg: Config{Core: core.Config{NodeID: 1, ElectionTimeoutMs: 200}}, log: testLogger(),
		quit: make(chan struct{}), metrics: newMetrics()}
	l := &peerLink{id: 2, addr: addr, out: make(chan []byte, peerQueue)}
	s.wg.Add(1)
	go s.peerSend(l)
	t.Cleanup(func() {
		close(s.quit)
		s.wg.Wait()
	})
}

func waitAccept(t *testing.T, f *fakePeer, within time.Duration, what string) net.Conn {
	t.Helper()
	select {
	case nc := <-f.accepted:
		return nc
	case <-time.After(within):
		t.Fatalf("%s: no connection within %s", what, within)
		return nil
	}
}

// An idle link whose peer closes it must be redialled without waiting for something
// to send: the FIN is all the warning there will be before the peer's address goes
// silent.
func TestPeerLinkRedialsWhenThePeerCloses(t *testing.T) {
	f := newFakePeer(t, func(nc net.Conn) {
		if readHello(t, nc) {
			nc.Close()
		}
	})
	startLink(t, f.ln.Addr().String())
	waitAccept(t, f, 5*time.Second, "first dial")
	nc := waitAccept(t, f, 3*time.Second, "redial after the peer closed an idle link")
	nc.Close()
}

// A link whose peer stops answering without closing anything (a node gone with its
// network) must be redialled within the idle limit, again with nothing to send.
func TestPeerLinkRedialsWhenThePeerGoesSilent(t *testing.T) {
	var first atomic.Bool
	f := newFakePeer(t, func(nc net.Conn) {
		if !readHello(t, nc) || first.Swap(true) {
			return // later connections: leave them be
		}
		// Behave like a live receiver for a while, then fall silent but keep the
		// connection open and keep taking whatever arrives.
		for i := 0; i < 10; i++ {
			if _, err := nc.Write([]byte{peerPing}); err != nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		io.Copy(io.Discard, nc)
	})
	startLink(t, f.ln.Addr().String())
	waitAccept(t, f, 5*time.Second, "first dial")
	nc := waitAccept(t, f, 3*time.Second, "redial after the peer went silent")
	nc.Close()
}

// A receiver of the previous version never pings. Its links must stay up: the idle
// limit only applies once a peer has shown that it pings.
func TestPeerLinkToAReceiverThatNeverPingsStaysUp(t *testing.T) {
	f := newFakePeer(t, func(nc net.Conn) {
		if readHello(t, nc) {
			io.Copy(io.Discard, nc)
		}
	})
	startLink(t, f.ln.Addr().String())
	nc := waitAccept(t, f, 5*time.Second, "first dial")
	defer nc.Close()
	select {
	case again := <-f.accepted:
		again.Close()
		t.Fatal("the link was redialled although its peer never claimed to ping")
	case <-time.After(2 * time.Second): // ten idle limits
	}
}

// ---------------------------------------------------------------- the rolling restart

// linkProxy carries one node's outgoing link to another node, the way a pod IP does
// on Kubernetes. vanish turns every connection it carries into a link to a deleted
// pod. With a FIN: the old process closed its end, and for a short while (linger)
// its network namespace still exists, so anything written in that window is
// answered with a reset; after that, nothing. Without: nothing from the start, a
// node gone with its network. "Nothing" means what the sender writes is taken and
// dropped, as a black hole does until the send buffer fills, and nothing comes
// back. New connections reach the target again, as a new pod's IP would.
type linkProxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	pairs  []*proxyPair
}

type proxyPair struct {
	client, backend net.Conn
	vanished        atomic.Bool
	resetUntil      atomic.Int64 // UnixNano: until then a write from the sender is answered with a reset
}

func newLinkProxy(t *testing.T, target string) *linkProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &linkProxy{ln: ln, target: target}
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			backend, err := net.DialTimeout("tcp", target, time.Second)
			if err != nil {
				client.Close() // nobody there: refused
				continue
			}
			pr := &proxyPair{client: client, backend: backend}
			p.mu.Lock()
			p.pairs = append(p.pairs, pr)
			p.mu.Unlock()
			go pr.pump(client, backend)
			go pr.pump(backend, client)
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, pr := range p.pairs {
			pr.client.Close()
			pr.backend.Close()
		}
	})
	return p
}

func (pr *proxyPair) pump(from, to net.Conn) {
	buf := make([]byte, 32<<10)
	for {
		n, err := from.Read(buf)
		if n > 0 && pr.vanished.Load() && from == pr.client && time.Now().UnixNano() < pr.resetUntil.Load() {
			pr.client.(*net.TCPConn).SetLinger(0) // close with a reset
			pr.client.Close()
			return
		}
		if n > 0 && !pr.vanished.Load() {
			to.Write(buf[:n])
		}
		if err != nil {
			if !pr.vanished.Load() {
				pr.client.Close()
				pr.backend.Close()
			}
			return
		}
	}
}

func (p *linkProxy) vanish(fin bool, linger time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pr := range p.pairs {
		if fin {
			pr.resetUntil.Store(time.Now().Add(linger).UnixNano())
		}
		if pr.vanished.Swap(true) {
			continue
		}
		if fin {
			pr.client.(*net.TCPConn).CloseWrite()
		}
		pr.backend.Close()
	}
}

// liveAndReady says whether node i is ready (snapshot.readiness) and believes every
// group is led by a running node.
func (c *testCluster) liveAndReady(i int) (bool, string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sn, err := c.nodes[i].snapshot(ctx)
	if err != nil {
		return false, err.Error()
	}
	if ok, why := sn.readiness(); !ok {
		return false, why
	}
	for _, g := range sn.groups {
		if c.nodes[g.leader-1] == nil {
			return false, fmt.Sprintf("%s: its leader, node %d, is stopped", g.name, g.leader)
		}
	}
	return true, ""
}

// TestRollingRestartWhenReplacedPeersVanish is the Kubernetes rolling restart of
// BUILD_NOTES 26 on loopback: each node in turn, highest first, is stopped while
// every link to it vanishes as a deleted pod's IP does, then started again behind a
// new address; after each stop the other two must elect, commit and acknowledge a
// record, and after each start all three must be ready again, each within a bound
// of a few election timeouts. Two ways to vanish: "pod-deleted" is a graceful pod
// deletion (FIN, then resets for 300 ms while the namespace is torn down, then
// silence), "silence" a node lost with its network. Before the fix, a link that
// was idle through the reset window stays pointed at the vanished address and
// nothing ever tells the sender: in "silence" the leader's link to the restarted
// node already, in "pod-deleted" typically when the third node is stopped and the
// two survivors cannot both reach each other.
func TestRollingRestartWhenReplacedPeersVanish(t *testing.T) {
	for _, mode := range []string{"pod-deleted", "silence"} {
		t.Run(mode, func(t *testing.T) { rollingWithVanishingPeers(t, mode == "pod-deleted") })
	}
}

func rollingWithVanishingPeers(t *testing.T, fin bool) {
	const n = 3
	c := &testCluster{t: t, ports: freePorts(t, 2*n), nodes: make([]*Server, n)}
	for i := 0; i < n; i++ {
		c.dirs = append(c.dirs, t.TempDir())
	}
	proxies := make([][]*linkProxy, n)
	for i := range proxies {
		proxies[i] = make([]*linkProxy, n)
		for j := 0; j < n; j++ {
			if i != j {
				proxies[i][j] = newLinkProxy(t, fmt.Sprintf("127.0.0.1:%d", c.ports[n+j]))
			}
		}
	}
	c.peerAddr = func(from, to int) string { return proxies[from][to].ln.Addr().String() }
	for i := 0; i < n; i++ {
		c.start(i)
	}
	defer func() {
		for i := range c.nodes {
			c.stop(i)
		}
	}()
	// The election timeout is 200 ms (testCluster.start): an election takes at most
	// 400 ms plus a retry after a split vote. Eight seconds is twenty times that and
	// still far below "never".
	const bound = 8 * time.Second
	within := func(what string, cond func() (bool, string)) {
		t.Helper()
		deadline := time.Now().Add(bound)
		why := ""
		for {
			ok, w := cond()
			if ok {
				return
			}
			why = w
			if time.Now().After(deadline) {
				t.Fatalf("%s: not within %s (last reason: %s)", what, bound, why)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	ready := func(nodes ...int) func() (bool, string) {
		return func() (bool, string) {
			for _, i := range nodes {
				if ok, why := c.liveAndReady(i); !ok {
					return false, fmt.Sprintf("node %d: %s", i+1, why)
				}
			}
			return true, ""
		}
	}
	const topic = "rolling"
	c.waitFor("the topic to be created", func() bool {
		controller, _ := c.metadata(topic)
		if controller < 1 || c.nodes[controller-1] == nil {
			return false
		}
		req := &kmsg.CreateTopicsRequest{}
		req.SetDefaults()
		req.TimeoutMs = 5000
		req.Topics = []kmsg.CreateTopicsRequestCreatableTopic{{Name: topic, NumPartitions: 1, ReplicationFactor: 3}}
		var resp kmsg.CreateTopicsResponse
		c.call(int(controller-1), 5, req, &resp)
		return len(resp.Topics) == 1 && (resp.Topics[0].ErrorCode == 0 || resp.Topics[0].ErrorCode == 36)
	})
	seq := int32(0)
	acked := func() (bool, string) {
		_, leader := c.metadata(topic)
		if leader < 1 || c.nodes[leader-1] == nil {
			return false, fmt.Sprintf("the topic's leader is %d", leader)
		}
		b := record.Build(time.Now().UnixMilli(), false, []record.SimpleRecord{{Key: []byte(fmt.Sprint(seq)), Value: []byte("v")}})
		record.SetProducer(b, 7, 0, seq)
		var resp kmsg.ProduceResponse
		c.call(int(leader-1), 9, produceTo(topic, b), &resp)
		if code := resp.Responses[0].PartitionResponses[0].ErrorCode; code != 0 {
			return false, fmt.Sprintf("produce to node %d: error %d", leader, code)
		}
		seq++
		return true, ""
	}
	within("all three ready at the start", ready(0, 1, 2))
	within("a record acknowledged at the start", acked)
	for _, j := range []int{2, 1, 0} { // a StatefulSet replaces the highest ordinal first
		var others []int
		for i := 0; i < n; i++ {
			if i != j {
				others = append(others, i)
				proxies[i][j].vanish(fin, 300*time.Millisecond)
			}
		}
		c.stop(j)
		within(fmt.Sprintf("with node %d stopped, the other two ready", j+1), ready(others...))
		within(fmt.Sprintf("with node %d stopped, a record acknowledged", j+1), acked)
		c.start(j)
		within(fmt.Sprintf("after node %d restarted, all three ready", j+1), ready(0, 1, 2))
		within(fmt.Sprintf("after node %d restarted, a record acknowledged", j+1), acked)
	}
}
