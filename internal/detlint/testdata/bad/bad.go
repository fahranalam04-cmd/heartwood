// Package bad breaks every rule detlint enforces. It is the negative control for
// the checker: if detlint stopped reporting these, it would be reporting nothing.
package bad

import (
	"math/rand"
	"os"
	"sync"
	"time"
)

var mu sync.Mutex

func Clock() int64 { return time.Now().UnixNano() }

func Env() string { return os.Getenv("HOME") }

func Dice() int { return rand.Intn(6) }

func Spawn(work func()) {
	done := make(chan struct{})
	go func() { work(); close(done) }()
	select {
	case <-done:
	}
}

func FirstKey(m map[string]int) string {
	for k := range m {
		return k
	}
	return ""
}

func Sum(m map[string]int) int {
	total := 0
	for _, v := range m { // detlint:ordered addition is commutative
		total += v
	}
	return total
}
