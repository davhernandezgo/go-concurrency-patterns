package disruptor

import (
	"errors"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
)

var (
	// ErrBufferFull is returned by non-blocking operations when the ring buffer is saturated.
	ErrBufferFull = errors.New("disruptor: ring buffer is full")

	// ErrInvalidBufferSize is returned when buffer size is not a power of two >= 2.
	ErrInvalidBufferSize = errors.New("disruptor: buffer size must be a power of two >= 2")

	// ErrInvalidBatchSize is returned when requested sequence claim count is <= 0.
	ErrInvalidBatchSize = errors.New("disruptor: batch size must be greater than zero")
)

// ProducerType indicates whether single or multiple concurrent producers publish to the Disruptor.
type ProducerType int

const (
	// ProducerTypeSingle optimizes sequence claiming for a single publishing goroutine (zero atomic contention).
	ProducerTypeSingle ProducerType = iota
	// ProducerTypeMulti uses atomic CAS operations to support multiple concurrent publishing goroutines.
	ProducerTypeMulti
)

// Sequencer coordinates sequence claiming and prevents overwriting unconsumed ring buffer slots.
type Sequencer interface {
	BufferSize() int64
	Cursor() *Sequence
	WaitStrategy() WaitStrategy
	AddGatingSequences(seqs ...*Sequence)
	RemoveGatingSequence(seq *Sequence)
	GatingSequences() []*Sequence
	HasAvailableCapacity(required int64) bool
	RemainingCapacity() int64
	Next(n int64) (int64, error)
	TryNext(n int64) (int64, error)
	Publish(seq int64)
	PublishRange(lo, hi int64)
	IsAvailable(seq int64) bool
	HighestPublishedSequence(lowerBound, availableSeq int64) int64
}

// SingleProducerSequencer provides high-speed, contention-free sequence claiming for single-goroutine publishers.
type SingleProducerSequencer struct {
	bufferSize           int64
	cursor               *Sequence
	waitStrategy         WaitStrategy
	mu                   sync.RWMutex
	gatingSequences      []*Sequence
	nextValue            int64
	cachedGatingSequence int64
}

// NewSingleProducerSequencer constructs a SingleProducerSequencer.
func NewSingleProducerSequencer(bufferSize int64, waitStrategy WaitStrategy) (*SingleProducerSequencer, error) {
	if bufferSize < 2 || (bufferSize&(bufferSize-1)) != 0 {
		return nil, ErrInvalidBufferSize
	}
	if waitStrategy == nil {
		waitStrategy = NewBlockingWaitStrategy()
	}

	return &SingleProducerSequencer{
		bufferSize:           bufferSize,
		cursor:               NewSequence(InitialSequenceValue),
		waitStrategy:         waitStrategy,
		nextValue:            InitialSequenceValue,
		cachedGatingSequence: InitialSequenceValue,
	}, nil
}

func (s *SingleProducerSequencer) BufferSize() int64 {
	return s.bufferSize
}

func (s *SingleProducerSequencer) Cursor() *Sequence {
	return s.cursor
}

func (s *SingleProducerSequencer) WaitStrategy() WaitStrategy {
	return s.waitStrategy
}

func (s *SingleProducerSequencer) AddGatingSequences(seqs ...*Sequence) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gatingSequences = append(s.gatingSequences, seqs...)
}

func (s *SingleProducerSequencer) RemoveGatingSequence(target *Sequence) {
	s.mu.Lock()
	defer s.mu.Unlock()
	filtered := make([]*Sequence, 0, len(s.gatingSequences))
	for _, seq := range s.gatingSequences {
		if seq != target {
			filtered = append(filtered, seq)
		}
	}
	s.gatingSequences = filtered
}

func (s *SingleProducerSequencer) GatingSequences() []*Sequence {
	s.mu.RLock()
	defer s.mu.RUnlock()
	copied := make([]*Sequence, len(s.gatingSequences))
	copy(copied, s.gatingSequences)
	return copied
}

func (s *SingleProducerSequencer) HasAvailableCapacity(required int64) bool {
	nextVal := s.nextValue + required
	wrapPoint := nextVal - s.bufferSize
	cachedGating := s.cachedGatingSequence

	if wrapPoint > cachedGating || cachedGating > s.nextValue {
		minGating := MinSequence(s.GatingSequences()...)
		s.cachedGatingSequence = minGating
		if wrapPoint > minGating {
			return false
		}
	}
	return true
}

func (s *SingleProducerSequencer) RemainingCapacity() int64 {
	gating := s.GatingSequences()
	if len(gating) == 0 {
		return s.bufferSize
	}
	consumed := MinSequence(gating...)
	produced := s.cursor.Get()
	return s.bufferSize - (produced - consumed)
}

func (s *SingleProducerSequencer) Next(n int64) (int64, error) {
	if n <= 0 {
		return 0, ErrInvalidBatchSize
	}

	nextVal := s.nextValue + n
	wrapPoint := nextVal - s.bufferSize
	cachedGating := s.cachedGatingSequence

	if wrapPoint > cachedGating || cachedGating > s.nextValue {
		for {
			minGating := MinSequence(s.GatingSequences()...)
			if wrapPoint <= minGating {
				s.cachedGatingSequence = minGating
				break
			}
			runtime.Gosched()
		}
	}

	s.nextValue = nextVal
	return nextVal, nil
}

func (s *SingleProducerSequencer) TryNext(n int64) (int64, error) {
	if n <= 0 {
		return 0, ErrInvalidBatchSize
	}

	if !s.HasAvailableCapacity(n) {
		return 0, ErrBufferFull
	}

	s.nextValue += n
	return s.nextValue, nil
}

func (s *SingleProducerSequencer) Publish(seq int64) {
	s.cursor.Set(seq)
	s.waitStrategy.SignalAllWhenBlocking()
}

func (s *SingleProducerSequencer) PublishRange(lo, hi int64) {
	s.cursor.Set(hi)
	s.waitStrategy.SignalAllWhenBlocking()
}

func (s *SingleProducerSequencer) IsAvailable(seq int64) bool {
	return seq <= s.cursor.Get()
}

func (s *SingleProducerSequencer) HighestPublishedSequence(lowerBound, availableSeq int64) int64 {
	return availableSeq
}

// MultiProducerSequencer coordinates safe, concurrent sequence allocation and publication across multiple goroutines.
type MultiProducerSequencer struct {
	bufferSize           int64
	cursor               *Sequence
	claimSequence        *Sequence
	waitStrategy         WaitStrategy
	mu                   sync.RWMutex
	gatingSequences      []*Sequence
	availableBuffer      []int32
	indexMask            int64
	indexShift           uint
	cachedGatingSequence *Sequence
}

// NewMultiProducerSequencer constructs a MultiProducerSequencer.
func NewMultiProducerSequencer(bufferSize int64, waitStrategy WaitStrategy) (*MultiProducerSequencer, error) {
	if bufferSize < 2 || (bufferSize&(bufferSize-1)) != 0 {
		return nil, ErrInvalidBufferSize
	}
	if waitStrategy == nil {
		waitStrategy = NewBlockingWaitStrategy()
	}

	shift := uint(bits.TrailingZeros64(uint64(bufferSize)))
	available := make([]int32, bufferSize)
	for i := range available {
		available[i] = -1
	}

	return &MultiProducerSequencer{
		bufferSize:           bufferSize,
		cursor:               NewSequence(InitialSequenceValue),
		claimSequence:        NewSequence(InitialSequenceValue),
		waitStrategy:         waitStrategy,
		availableBuffer:      available,
		indexMask:            bufferSize - 1,
		indexShift:           shift,
		cachedGatingSequence: NewSequence(InitialSequenceValue),
	}, nil
}

func (s *MultiProducerSequencer) BufferSize() int64 {
	return s.bufferSize
}

func (s *MultiProducerSequencer) Cursor() *Sequence {
	return s.cursor
}

func (s *MultiProducerSequencer) WaitStrategy() WaitStrategy {
	return s.waitStrategy
}

func (s *MultiProducerSequencer) AddGatingSequences(seqs ...*Sequence) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gatingSequences = append(s.gatingSequences, seqs...)
}

func (s *MultiProducerSequencer) RemoveGatingSequence(target *Sequence) {
	s.mu.Lock()
	defer s.mu.Unlock()
	filtered := make([]*Sequence, 0, len(s.gatingSequences))
	for _, seq := range s.gatingSequences {
		if seq != target {
			filtered = append(filtered, seq)
		}
	}
	s.gatingSequences = filtered
}

func (s *MultiProducerSequencer) GatingSequences() []*Sequence {
	s.mu.RLock()
	defer s.mu.RUnlock()
	copied := make([]*Sequence, len(s.gatingSequences))
	copy(copied, s.gatingSequences)
	return copied
}

func (s *MultiProducerSequencer) HasAvailableCapacity(required int64) bool {
	currentClaim := s.claimSequence.Get()
	nextVal := currentClaim + required
	wrapPoint := nextVal - s.bufferSize
	cachedGating := s.cachedGatingSequence.Get()

	if wrapPoint > cachedGating || cachedGating > currentClaim {
		minGating := MinSequence(s.GatingSequences()...)
		s.cachedGatingSequence.Set(minGating)
		if wrapPoint > minGating {
			return false
		}
	}
	return true
}

func (s *MultiProducerSequencer) RemainingCapacity() int64 {
	gating := s.GatingSequences()
	if len(gating) == 0 {
		return s.bufferSize
	}
	consumed := MinSequence(gating...)
	produced := s.cursor.Get()
	return s.bufferSize - (produced - consumed)
}

func (s *MultiProducerSequencer) Next(n int64) (int64, error) {
	if n <= 0 {
		return 0, ErrInvalidBatchSize
	}

	for {
		current := s.claimSequence.Get()
		nextVal := current + n
		wrapPoint := nextVal - s.bufferSize
		cachedGating := s.cachedGatingSequence.Get()

		if wrapPoint > cachedGating || cachedGating > current {
			minGating := MinSequence(s.GatingSequences()...)
			if wrapPoint > minGating {
				runtime.Gosched()
				continue
			}
			s.cachedGatingSequence.Set(minGating)
		}

		if s.claimSequence.CompareAndSwap(current, nextVal) {
			return nextVal, nil
		}
	}
}

func (s *MultiProducerSequencer) TryNext(n int64) (int64, error) {
	if n <= 0 {
		return 0, ErrInvalidBatchSize
	}

	for {
		current := s.claimSequence.Get()
		nextVal := current + n
		wrapPoint := nextVal - s.bufferSize
		cachedGating := s.cachedGatingSequence.Get()

		if wrapPoint > cachedGating || cachedGating > current {
			minGating := MinSequence(s.GatingSequences()...)
			if wrapPoint > minGating {
				return 0, ErrBufferFull
			}
			s.cachedGatingSequence.Set(minGating)
		}

		if s.claimSequence.CompareAndSwap(current, nextVal) {
			return nextVal, nil
		}
	}
}

func (s *MultiProducerSequencer) Publish(seq int64) {
	s.setAvailable(seq)
	s.cursor.Set(seq)
	s.waitStrategy.SignalAllWhenBlocking()
}

func (s *MultiProducerSequencer) PublishRange(lo, hi int64) {
	for seq := lo; seq <= hi; seq++ {
		s.setAvailable(seq)
	}
	s.cursor.Set(hi)
	s.waitStrategy.SignalAllWhenBlocking()
}

func (s *MultiProducerSequencer) setAvailable(seq int64) {
	idx := seq & s.indexMask
	flag := int32(seq >> s.indexShift)
	atomic.StoreInt32(&s.availableBuffer[idx], flag)
}

func (s *MultiProducerSequencer) IsAvailable(seq int64) bool {
	idx := seq & s.indexMask
	flag := int32(seq >> s.indexShift)
	return atomic.LoadInt32(&s.availableBuffer[idx]) == flag
}

func (s *MultiProducerSequencer) HighestPublishedSequence(lowerBound, availableSeq int64) int64 {
	for seq := lowerBound; seq <= availableSeq; seq++ {
		if !s.IsAvailable(seq) {
			return seq - 1
		}
	}
	return availableSeq
}
