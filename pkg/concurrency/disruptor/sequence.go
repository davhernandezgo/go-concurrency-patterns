package disruptor

import (
	"math"
	"sync/atomic"
)

const (
	// InitialSequenceValue is the initial sequence value before any events are published (-1).
	InitialSequenceValue int64 = -1
)

// Sequence represents a cache-line padded 64-bit atomic counter.
// Explicit padding prevents false sharing across adjacent CPU cache lines,
// ensuring that high-frequency atomic reads and writes on different cores
// do not invalidate L1/L2 caches unnecessarily.
type Sequence struct {
	_p1   [7]int64 // 56 bytes leading pad
	value int64    // 8 bytes (target atomic value)
	_p2   [7]int64 // 56 bytes trailing pad
}

// NewSequence initializes a cache-line padded Sequence with an initial value.
func NewSequence(initial int64) *Sequence {
	s := &Sequence{}
	s.value = initial
	return s
}

// Get atomically loads and returns the current sequence value.
func (s *Sequence) Get() int64 {
	return atomic.LoadInt64(&s.value)
}

// Set atomically stores a new value into the sequence.
func (s *Sequence) Set(v int64) {
	atomic.StoreInt64(&s.value, v)
}

// CompareAndSwap executes an atomic compare-and-swap operation.
func (s *Sequence) CompareAndSwap(old, new int64) bool {
	return atomic.CompareAndSwapInt64(&s.value, old, new)
}

// Add atomically adds delta to the sequence and returns the new value.
func (s *Sequence) Add(delta int64) int64 {
	return atomic.AddInt64(&s.value, delta)
}

// MinSequence returns the minimum sequence value among a list of sequences.
// If the slice is empty, it returns math.MaxInt64.
func MinSequence(sequences ...*Sequence) int64 {
	if len(sequences) == 0 {
		return math.MaxInt64
	}

	minVal := int64(math.MaxInt64)
	for _, s := range sequences {
		if s == nil {
			continue
		}
		val := s.Get()
		if val < minVal {
			minVal = val
		}
	}
	return minVal
}
