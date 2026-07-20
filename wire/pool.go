package wire

import (
	"math/bits"
	"sync"
)

// Pool allocates payload buffers.
// Get returns a slice with len == n; Put recycles it. Implementations
// must tolerate Put of buffers they did not allocate.
type Pool interface {
	Get(n int) []byte
	Put(b []byte)
}

// NopPool allocates from the heap and never recycles. Useful in tests.
var NopPool Pool = nopPool{}

type nopPool struct{}

func (nopPool) Get(n int) []byte { return make([]byte, n) }
func (nopPool) Put([]byte)       {}

// NewPool returns the default size-class-bucket pool: buffers are
// bucketed by power-of-two capacity from 64 B up to 1 MiB; larger
// buffers bypass the pool.
func NewPool() Pool {
	p := &classPool{}
	for i := range p.classes {
		size := 1 << (i + minClassShift)
		p.classes[i].New = func() any {
			b := make([]byte, size)
			return &b
		}
	}

	return p
}

const (
	minClassShift = 6  // 64 B
	maxClassShift = 20 // 1 MiB
	numClasses    = maxClassShift - minClassShift + 1
)

type classPool struct {
	classes [numClasses]sync.Pool
}

func classFor(n int) int {
	if n <= 1<<minClassShift {
		return 0
	}

	c := bits.Len(uint(n-1)) - minClassShift
	if c >= numClasses {
		return -1
	}

	return c
}

func (p *classPool) Get(n int) []byte {
	if n == 0 {
		return nil
	}

	if c := classFor(n); c >= 0 {
		b := *(p.classes[c].Get().(*[]byte))
		return b[:n]
	}

	return make([]byte, n)
}

func (p *classPool) Put(b []byte) {
	n := cap(b)
	if n < 1<<minClassShift {
		return
	}
	// Only recycle exact class-sized buffers to keep Get's len/cap math valid.
	c := classFor(n)
	if c < 0 || 1<<(c+minClassShift) != n {
		return
	}

	b = b[:n]
	p.classes[c].Put(&b)
}
