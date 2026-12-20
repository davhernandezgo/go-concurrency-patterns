package semaphore

import (
	"container/list"
	"context"
	"errors"
	"sync"
)

var (
	// ErrInvalidCapacity is returned when semaphore capacity is <= 0.
	ErrInvalidCapacity = errors.New("semaphore: capacity must be positive")

	// ErrInvalidWeight is returned when an acquire or release weight is <= 0.
	ErrInvalidWeight = errors.New("semaphore: weight must be positive")

	// ErrExceedsCapacity is returned when a requested weight exceeds the semaphore's maximum capacity.
	ErrExceedsCapacity = errors.New("semaphore: requested weight exceeds capacity")

	// ErrReleaseExceedsAcquired is returned when releasing more permits than currently acquired.
	ErrReleaseExceedsAcquired = errors.New("semaphore: release exceeds currently acquired permits")
)

type waiter struct {
	n     int64
	ready chan struct{}
}

// StatsSnapshot captures an atomic point-in-time view of semaphore utilization and telemetry.
type StatsSnapshot struct {
	Capacity      int64
	InUse         int64
	Available     int64
	Waiters       int
	TotalAcquired uint64
	TotalReleased uint64
	TotalRejected uint64
	TotalTimeouts uint64
}

// WeightedSemaphore coordinates bounded concurrent access using weighted permits
// and a strict FIFO waiter queue to prevent starvation of high-weight callers.
type WeightedSemaphore struct {
	mu       sync.Mutex
	capacity int64
	cur      int64
	waiters  list.List

	totalAcquired uint64
	totalReleased uint64
	totalRejected uint64
	totalTimeouts uint64
}

// New creates a WeightedSemaphore with the specified positive capacity.
func New(capacity int64) (*WeightedSemaphore, error) {
	if capacity <= 0 {
		return nil, ErrInvalidCapacity
	}
	return &WeightedSemaphore{
		capacity: capacity,
	}, nil
}

// MustNew creates a WeightedSemaphore and panics if capacity <= 0.
func MustNew(capacity int64) *WeightedSemaphore {
	s, err := New(capacity)
	if err != nil {
		panic(err)
	}
	return s
}

// Acquire blocks until n permits are available or ctx is cancelled.
// Callers are served in strict FIFO order so large-weight requests are not starved
// by a continuous stream of small-weight requests.
func (s *WeightedSemaphore) Acquire(ctx context.Context, n int64) error {
	if err := ctx.Err(); err != nil {
		s.mu.Lock()
		s.totalTimeouts++
		s.mu.Unlock()
		return err
	}
	if n <= 0 {
		return ErrInvalidWeight
	}

	s.mu.Lock()
	if n > s.capacity {
		s.totalRejected++
		s.mu.Unlock()
		return ErrExceedsCapacity
	}

	if s.waiters.Len() == 0 && s.capacity-s.cur >= n {
		s.cur += n
		s.totalAcquired++
		s.mu.Unlock()
		return nil
	}

	w := &waiter{
		n:     n,
		ready: make(chan struct{}),
	}
	elem := s.waiters.PushBack(w)
	s.mu.Unlock()

	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
		err := ctx.Err()
		s.mu.Lock()
		select {
		case <-w.ready:
			// Permits were already granted concurrently with cancellation; hand them back cleanly.
			s.cur -= n
			s.totalReleased++
			s.notifyWaitersLocked()
		default:
			s.waiters.Remove(elem)
			s.notifyWaitersLocked()
		}
		s.totalTimeouts++
		s.mu.Unlock()
		return err
	}
}

// TryAcquire attempts to acquire n permits immediately without blocking.
// To preserve FIFO fairness, it returns false if other callers are already queued.
func (s *WeightedSemaphore) TryAcquire(n int64) bool {
	if n <= 0 {
		return false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.waiters.Len() == 0 && s.capacity-s.cur >= n {
		s.cur += n
		s.totalAcquired++
		return true
	}

	s.totalRejected++
	return false
}

// Release returns n permits to the semaphore and wakes eligible queued waiters in FIFO order.
func (s *WeightedSemaphore) Release(n int64) error {
	if n <= 0 {
		return ErrInvalidWeight
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if n > s.cur {
		return ErrReleaseExceedsAcquired
	}

	s.cur -= n
	s.totalReleased++
	s.notifyWaitersLocked()
	return nil
}

// SetCapacity dynamically adjusts the maximum permit capacity and wakes eligible waiters
// if additional capacity becomes available.
func (s *WeightedSemaphore) SetCapacity(newCapacity int64) error {
	if newCapacity <= 0 {
		return ErrInvalidCapacity
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.capacity = newCapacity
	s.notifyWaitersLocked()
	return nil
}

// Stats returns a consistent point-in-time snapshot of semaphore metrics.
func (s *WeightedSemaphore) Stats() StatsSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	available := s.capacity - s.cur
	if available < 0 {
		available = 0
	}

	return StatsSnapshot{
		Capacity:      s.capacity,
		InUse:         s.cur,
		Available:     available,
		Waiters:       s.waiters.Len(),
		TotalAcquired: s.totalAcquired,
		TotalReleased: s.totalReleased,
		TotalRejected: s.totalRejected,
		TotalTimeouts: s.totalTimeouts,
	}
}

func (s *WeightedSemaphore) notifyWaitersLocked() {
	for {
		front := s.waiters.Front()
		if front == nil {
			return
		}
		w := front.Value.(*waiter)
		if s.capacity-s.cur < w.n {
			// Strict FIFO head-of-line: block subsequent callers so heavy requests do not starve.
			return
		}
		s.cur += w.n
		s.totalAcquired++
		s.waiters.Remove(front)
		close(w.ready)
	}
}
