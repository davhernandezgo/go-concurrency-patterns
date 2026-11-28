package batcher

import (
	"errors"
	"fmt"
	"time"
)

var (
	// ErrInvalidConfig is returned by New when configuration parameters are invalid.
	ErrInvalidConfig = errors.New("batcher: invalid configuration")

	// ErrBatcherClosed is returned when submitting to a closed or shutting-down Batcher.
	ErrBatcherClosed = errors.New("batcher: batcher is closed")

	// ErrQueueFull is returned when OverflowReject is active and the pending queue is full.
	ErrQueueFull = errors.New("batcher: queue is full")

	// ErrDropped is returned to an Execute caller whose item was evicted by OverflowDropOldest.
	ErrDropped = errors.New("batcher: item dropped due to queue overflow")

	// ErrItemTooLarge is returned when an item's weight exceeds MaxBatchWeight.
	ErrItemTooLarge = errors.New("batcher: item weight exceeds max batch weight")

	// ErrResultMismatch is returned when BatchFunc returns a result slice whose length differs from the input batch.
	ErrResultMismatch = errors.New("batcher: result slice length mismatch")
)

// OverflowStrategy defines how the Batcher behaves when the pending queue reaches MaxQueueSize.
type OverflowStrategy uint8

const (
	// OverflowBlock blocks callers until queue capacity is available, ctx expires, or the Batcher closes.
	OverflowBlock OverflowStrategy = iota

	// OverflowReject immediately rejects new submissions with ErrQueueFull.
	OverflowReject

	// OverflowDropOldest evicts the oldest pending item to admit the newest submission.
	OverflowDropOldest
)

// String returns the human-readable name of an OverflowStrategy.
func (s OverflowStrategy) String() string {
	switch s {
	case OverflowBlock:
		return "BLOCK"
	case OverflowReject:
		return "REJECT"
	case OverflowDropOldest:
		return "DROP_OLDEST"
	default:
		return "UNKNOWN"
	}
}

// PanicError wraps a recovered panic value and stack trace from a BatchFunc invocation.
type PanicError struct {
	Value any
	Stack []byte
}

// Error implements the error interface.
func (e *PanicError) Error() string {
	return fmt.Sprintf("batcher: panic recovered in batch handler: %v", e.Value)
}

// Stats captures a point-in-time telemetry snapshot of a Batcher.
type Stats struct {
	Submitted       uint64
	Rejected        uint64
	Dropped         uint64
	BatchesFlushed  uint64
	ItemsProcessed  uint64
	SizeFlushes     uint64
	WeightFlushes   uint64
	TimerFlushes    uint64
	ManualFlushes   uint64
	ShutdownFlushes uint64
	FlushErrors     uint64
	Panics          uint64
	ActiveFlushes   int64
	PendingItems    int
	IsClosed        bool
}

type config[T any] struct {
	maxBatchSize         int
	maxBatchWeight       int
	sizer                func(T) int
	maxWait              time.Duration
	maxQueueSize         int
	maxConcurrentFlushes int
	overflow             OverflowStrategy
	onDrop               func(T, error)
}

func defaultConfig[T any]() config[T] {
	return config[T]{
		maxBatchSize:         64,
		maxWait:              10 * time.Millisecond,
		maxQueueSize:         1024,
		maxConcurrentFlushes: 1,
		overflow:             OverflowBlock,
	}
}

func (c *config[T]) validate() error {
	if c.maxBatchSize <= 0 {
		return fmt.Errorf("%w: maxBatchSize must be > 0 (got %d)", ErrInvalidConfig, c.maxBatchSize)
	}
	if c.maxQueueSize <= 0 {
		return fmt.Errorf("%w: maxQueueSize must be > 0 (got %d)", ErrInvalidConfig, c.maxQueueSize)
	}
	if c.maxConcurrentFlushes <= 0 {
		return fmt.Errorf("%w: maxConcurrentFlushes must be > 0 (got %d)", ErrInvalidConfig, c.maxConcurrentFlushes)
	}
	if c.maxWait < 0 {
		return fmt.Errorf("%w: maxWait must be >= 0 (got %v)", ErrInvalidConfig, c.maxWait)
	}
	if c.maxBatchWeight < 0 {
		return fmt.Errorf("%w: maxBatchWeight must be >= 0 (got %d)", ErrInvalidConfig, c.maxBatchWeight)
	}
	if c.maxBatchWeight > 0 && c.sizer == nil {
		return fmt.Errorf("%w: sizer function is required when maxBatchWeight > 0", ErrInvalidConfig)
	}
	if c.overflow > OverflowDropOldest {
		return fmt.Errorf("%w: unknown overflow strategy %d", ErrInvalidConfig, c.overflow)
	}
	return nil
}

// Option configures a Batcher.
type Option[T any, R any] func(*config[T])

// WithMaxBatchSize sets the maximum number of items dispatched in a single batch.
// Default is 64.
func WithMaxBatchSize[T any, R any](size int) Option[T, R] {
	return func(c *config[T]) {
		c.maxBatchSize = size
	}
}

// WithMaxBatchWeight configures a maximum cumulative item weight (e.g. byte size) per batch.
// Any single item whose sizer(item) exceeds maxWeight is rejected with ErrItemTooLarge.
func WithMaxBatchWeight[T any, R any](maxWeight int, sizer func(T) int) Option[T, R] {
	return func(c *config[T]) {
		c.maxBatchWeight = maxWeight
		c.sizer = sizer
	}
}

// WithMaxWait sets the maximum linger duration before a partial batch is flushed.
// A duration of 0 flushes immediately without waiting for additional items. Default is 10ms.
func WithMaxWait[T any, R any](d time.Duration) Option[T, R] {
	return func(c *config[T]) {
		c.maxWait = d
	}
}

// WithMaxQueueSize sets the maximum number of items buffered in the pending queue.
// Default is 1024.
func WithMaxQueueSize[T any, R any](size int) Option[T, R] {
	return func(c *config[T]) {
		c.maxQueueSize = size
	}
}

// WithMaxConcurrentFlushes sets the maximum number of concurrent BatchFunc invocations.
// Default is 1 (strictly ordered group commit).
func WithMaxConcurrentFlushes[T any, R any](n int) Option[T, R] {
	return func(c *config[T]) {
		c.maxConcurrentFlushes = n
	}
}

// WithOverflowStrategy sets the backpressure policy when the pending queue is full.
// Default is OverflowBlock.
func WithOverflowStrategy[T any, R any](s OverflowStrategy) Option[T, R] {
	return func(c *config[T]) {
		c.overflow = s
	}
}

// WithOnDrop registers a callback invoked outside internal locks whenever an item is rejected or evicted.
func WithOnDrop[T any, R any](fn func(item T, reason error)) Option[T, R] {
	return func(c *config[T]) {
		c.onDrop = fn
	}
}
