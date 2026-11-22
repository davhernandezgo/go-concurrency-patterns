package disruptor

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrAlerted is returned when a sequence barrier has been alerted (e.g. during shutdown).
	ErrAlerted = errors.New("disruptor: sequence barrier alerted")

	// ErrTimeout is returned when a wait operation exceeds its allocated deadline.
	ErrTimeout = errors.New("disruptor: wait strategy timed out")
)

// WaitStrategy defines the algorithm used by consumers to wait for sequences to become available.
type WaitStrategy interface {
	// WaitFor blocks until targetSeq is available or context/alert cancels the operation.
	// cursor is the producer cursor sequence.
	// dependents are preceding consumer sequences that must be satisfied first (for DAGs/pipelines).
	WaitFor(ctx context.Context, targetSeq int64, cursor *Sequence, dependents []*Sequence, alert *atomic.Bool) (int64, error)

	// SignalAllWhenBlocking signals any waiting consumers if the strategy uses blocking synchronization.
	SignalAllWhenBlocking()
}

// BusySpinWaitStrategy provides the lowest possible latency by aggressively spinning in a tight loop.
// Recommended only when latency is critical and dedicated CPU cores are pinned.
type BusySpinWaitStrategy struct{}

// NewBusySpinWaitStrategy creates a new BusySpinWaitStrategy.
func NewBusySpinWaitStrategy() *BusySpinWaitStrategy {
	return &BusySpinWaitStrategy{}
}

func (s *BusySpinWaitStrategy) WaitFor(ctx context.Context, targetSeq int64, cursor *Sequence, dependents []*Sequence, alert *atomic.Bool) (int64, error) {
	var availableSeq int64

	for {
		if alert != nil && alert.Load() {
			return 0, ErrAlerted
		}

		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		default:
		}

		if len(dependents) == 0 {
			availableSeq = cursor.Get()
		} else {
			availableSeq = MinSequence(dependents...)
		}

		if availableSeq >= targetSeq {
			return availableSeq, nil
		}
	}
}

func (s *BusySpinWaitStrategy) SignalAllWhenBlocking() {}

// YieldWaitStrategy spins initially, then yields the processor using runtime.Gosched().
// Offers excellent balance between low latency and cooperative CPU scheduling.
type YieldWaitStrategy struct {
	spinTries int
}

// NewYieldWaitStrategy creates a YieldWaitStrategy with default spin count.
func NewYieldWaitStrategy() *YieldWaitStrategy {
	return &YieldWaitStrategy{spinTries: 100}
}

func (s *YieldWaitStrategy) WaitFor(ctx context.Context, targetSeq int64, cursor *Sequence, dependents []*Sequence, alert *atomic.Bool) (int64, error) {
	var availableSeq int64
	counter := s.spinTries

	for {
		if alert != nil && alert.Load() {
			return 0, ErrAlerted
		}

		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		default:
		}

		if len(dependents) == 0 {
			availableSeq = cursor.Get()
		} else {
			availableSeq = MinSequence(dependents...)
		}

		if availableSeq >= targetSeq {
			return availableSeq, nil
		}

		if counter > 0 {
			counter--
		} else {
			runtime.Gosched()
		}
	}
}

func (s *YieldWaitStrategy) SignalAllWhenBlocking() {}

// SleepingWaitStrategy uses progressive backoff: spinning, yielding, and then micro-sleeping.
// Best suited when throughput is high but CPU consumption during idle periods must be minimized.
type SleepingWaitStrategy struct {
	spinTries  int
	yieldTries int
	sleepTime  time.Duration
}

// NewSleepingWaitStrategy creates a SleepingWaitStrategy with progressive backoff.
func NewSleepingWaitStrategy() *SleepingWaitStrategy {
	return &SleepingWaitStrategy{
		spinTries:  100,
		yieldTries: 100,
		sleepTime:  100 * time.Microsecond,
	}
}

func (s *SleepingWaitStrategy) WaitFor(ctx context.Context, targetSeq int64, cursor *Sequence, dependents []*Sequence, alert *atomic.Bool) (int64, error) {
	var availableSeq int64
	spins := s.spinTries
	yields := s.yieldTries

	for {
		if alert != nil && alert.Load() {
			return 0, ErrAlerted
		}

		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		default:
		}

		if len(dependents) == 0 {
			availableSeq = cursor.Get()
		} else {
			availableSeq = MinSequence(dependents...)
		}

		if availableSeq >= targetSeq {
			return availableSeq, nil
		}

		if spins > 0 {
			spins--
		} else if yields > 0 {
			yields--
			runtime.Gosched()
		} else {
			time.Sleep(s.sleepTime)
		}
	}
}

func (s *SleepingWaitStrategy) SignalAllWhenBlocking() {}

// BlockingWaitStrategy uses sync.Cond to block waiting consumers with near-zero CPU overhead.
// Consumers are unblocked when producers call SignalAllWhenBlocking().
type BlockingWaitStrategy struct {
	mu   sync.Mutex
	cond *sync.Cond
}

// NewBlockingWaitStrategy creates a new BlockingWaitStrategy.
func NewBlockingWaitStrategy() *BlockingWaitStrategy {
	b := &BlockingWaitStrategy{}
	b.cond = sync.NewCond(&b.mu)
	return b
}

func (s *BlockingWaitStrategy) WaitFor(ctx context.Context, targetSeq int64, cursor *Sequence, dependents []*Sequence, alert *atomic.Bool) (int64, error) {
	var availableSeq int64

	// Fast path without acquiring mutex
	if len(dependents) == 0 {
		availableSeq = cursor.Get()
	} else {
		availableSeq = MinSequence(dependents...)
	}
	if availableSeq >= targetSeq {
		return availableSeq, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for {
		if alert != nil && alert.Load() {
			return 0, ErrAlerted
		}

		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		default:
		}

		if len(dependents) == 0 {
			availableSeq = cursor.Get()
		} else {
			availableSeq = MinSequence(dependents...)
		}

		if availableSeq >= targetSeq {
			return availableSeq, nil
		}

		s.cond.Wait()
	}
}

func (s *BlockingWaitStrategy) SignalAllWhenBlocking() {
	s.cond.Broadcast()
}
