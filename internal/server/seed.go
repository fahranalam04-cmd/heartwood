package server

import (
	"crypto/rand"
	"encoding/binary"
)

// seedFromOS seeds the node's random generator for a real run. A simulator passes
// its own seed instead and never gets here.
func seedFromOS() uint64 {
	var b [8]byte
	rand.Read(b[:])
	return binary.LittleEndian.Uint64(b[:]) | 1
}
