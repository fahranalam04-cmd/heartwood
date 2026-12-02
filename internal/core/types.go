// Package core is Heartwood's broker logic as a deterministic, single-threaded
// state machine (docs/DESIGN.md, section 2). A Node is fed events (a client
// request, a closed connection, a tick), each stamped with the current time, and
// produces outputs (responses and connection actions). It reaches the disk only
// through storage.FS and randomness only through its own seeded generator. It
// never blocks, starts no goroutines and reads no clock.
//
// Hosts: internal/server wires a Node to TCP, files and timers. The simulator (M3)
// will wire many Nodes to a seeded virtual world; the browser build (M5) to a page.
//
// internal/detlint enforces the rules that keep this package deterministic.
package core

import "github.com/fahranalam04-cmd/heartwood/kmsg"

// Time is the current time, supplied by the host with every event.
type Time struct {
	Mono int64 // nanoseconds on a monotonic clock; drives every timer and timeout
	Wall int64 // milliseconds since the Unix epoch; used for record and retention time
}

// Common durations in Mono units.
const (
	Millisecond int64 = 1_000_000
	Second            = 1000 * Millisecond
)

// ConnID identifies a client connection. Hosts assign them; they never repeat.
type ConnID uint64

// Event is an input to Node.Handle.
type Event interface{ isEvent() }

// Request is a decoded client request. ParseRequest builds one from a frame.
type Request struct {
	Conn          ConnID
	Key, Version  int16
	CorrelationID int32
	ClientID      string
	Body          kmsg.Message
	// Unsupported is set on an ApiVersions request whose version the broker does
	// not serve. The protocol answers that one case with an error response (so the
	// client can learn the supported range) instead of closing the connection.
	Unsupported bool
}

// ConnClosed tells the node a connection is gone, so anything parked on its
// behalf (a long-poll fetch, a produce awaiting commit) can be dropped.
type ConnClosed struct{ Conn ConnID }

// Tick asks the node to run whatever is due at the event's time. Hosts send one
// when NextDeadline passes.
type Tick struct{}

// PeerMessage is a message from another node of the cluster: one of the kmsg.Peer*
// types (docs/DESIGN.md 6). Hosts deliver them in any order, late, twice or not at
// all; the core assumes nothing else about the network.
type PeerMessage struct {
	From int32
	Msg  kmsg.Message
}

func (*Request) isEvent()     {}
func (ConnClosed) isEvent()   {}
func (Tick) isEvent()         {}
func (*PeerMessage) isEvent() {}

// Peer is one node of the cluster as every node is told about it at start: its id
// and the address clients reach it at.
type Peer struct {
	ID   int32
	Host string
	Port int32
}

// OutputKind says what the host should do with an Output.
type OutputKind int8

const (
	// Respond: encode Body and send it; the connection may then submit its next request.
	Respond OutputKind = iota
	// Release: the request needs no response (produce with acks=0); the connection
	// may submit its next request.
	Release
	// Close: close the connection.
	Close
	// SendPeer: deliver Body to the node Peer, best effort.
	SendPeer
)

// Output is something the node wants done. Hosts take them with TakeOutputs.
type Output struct {
	Conn          ConnID
	Kind          OutputKind
	Key, Version  int16
	CorrelationID int32
	Body          kmsg.Message
	Peer          int32 // SendPeer: the destination node
}

// Rand is the node's source of randomness: a small deterministic generator
// (SplitMix64) seeded by the host. The simulator seeds every node from the
// simulation seed; the real server seeds from the operating system.
type Rand struct{ state uint64 }

// NewRand returns a generator with the given seed.
func NewRand(seed uint64) *Rand { return &Rand{state: seed} }

// Uint64 returns the next value.
func (r *Rand) Uint64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// IntN returns a value in [0, n).
func (r *Rand) IntN(n int) int {
	if n <= 0 {
		return 0
	}
	return int(r.Uint64() % uint64(n))
}

// UUID returns a random version-4 UUID, never the all-zero one.
func (r *Rand) UUID() (u [16]byte) {
	for i := 0; i < 16; i += 8 {
		v := r.Uint64()
		for j := 0; j < 8; j++ {
			u[i+j] = byte(v >> (8 * j))
		}
	}
	u[6] = u[6]&0x0f | 0x40
	u[8] = u[8]&0x3f | 0x80
	return u
}

// Kafka protocol error codes used by the broker. The numbers are part of the
// protocol (they are not in the JSON definitions, so they are listed here).
const (
	errNone                      int16 = 0
	errUnknownServerError        int16 = -1
	errOffsetOutOfRange          int16 = 1
	errCorruptMessage            int16 = 2
	errUnknownTopicOrPartition   int16 = 3
	errLeaderNotAvailable        int16 = 5
	errNotLeaderOrFollower       int16 = 6
	errRequestTimedOut           int16 = 7
	errMessageTooLarge           int16 = 10
	errOffsetMetadataTooLarge    int16 = 12
	errCoordinatorLoadInProgress int16 = 14
	errCoordinatorNotAvailable   int16 = 15
	errNotCoordinator            int16 = 16
	errInvalidTopic              int16 = 17
	errInvalidRequiredAcks       int16 = 21
	errIllegalGeneration         int16 = 22
	errInconsistentGroupProtocol int16 = 23
	errInvalidGroupID            int16 = 24
	errUnknownMemberID           int16 = 25
	errInvalidSessionTimeout     int16 = 26
	errRebalanceInProgress       int16 = 27
	errUnsupportedVersion        int16 = 35
	errTopicAlreadyExists        int16 = 36
	errInvalidPartitions         int16 = 37
	errInvalidReplicationFactor  int16 = 38
	errInvalidReplicaAssignment  int16 = 39
	errInvalidConfig             int16 = 40
	errNotController             int16 = 41
	errInvalidRequest            int16 = 42
	errOutOfOrderSequence        int16 = 45
	errInvalidProducerEpoch      int16 = 47
	errInvalidTxnState           int16 = 48
	errUnsupportedForMessageFmt  int16 = 43
	errKafkaStorageError         int16 = 56
	errUnknownProducerID         int16 = 59
	errGroupIDNotFound           int16 = 69
	errFetchSessionIDNotFound    int16 = 70
	errFencedLeaderEpoch         int16 = 74
	errUnknownLeaderEpoch        int16 = 75
	errMemberIDRequired          int16 = 79
	errInvalidRecord             int16 = 87
	errUnknownTopicID            int16 = 100
	errRebootstrapRequired       int16 = 129
)
