package fairscheduler

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidConfig is returned by New when configuration parameters are invalid.
	ErrInvalidConfig = errors.New("fairscheduler: invalid configuration")

	// ErrSchedulerClosed is returned when submitting to a closed or shutting-down Scheduler.
	ErrSchedulerClosed = errors.New("fairscheduler: scheduler is closed")

	// ErrQueueFull is returned when OverflowReject is active and a tenant's queue is full.
	ErrQueueFull = errors.New("fairscheduler: tenant queue is full")

	// ErrDropped is returned to an Execute caller whose task was evicted by OverflowDropOldest
	// or discarded by ShutdownNow.
	ErrDropped = errors.New("fairscheduler: task dropped")

	// ErrInvalidWeight is returned when configuring a non-positive tenant weight.
	ErrInvalidWeight = errors.New("fairscheduler: weight must be positive")

	// ErrInvalidCost is returned when a task cost is non-positive.
	ErrInvalidCost = errors.New("fairscheduler: task cost must be positive")
)

// OverflowStrategy defines how a tenant's bounded queue behaves when full.
type OverflowStrategy uint8

const (
	// OverflowBlock blocks callers until space is available in the tenant's queue, ctx expires,
	// or the Scheduler closes.
	OverflowBlock OverflowStrategy = iota

	// OverflowReject immediately rejects new submissions for that tenant with ErrQueueFull.
	OverflowReject

	// OverflowDropOldest evicts the oldest queued task for that tenant to admit the newest task.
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

// PanicError wraps a recovered panic value and stack trace from a TaskFunc invocation.
type PanicError struct {
	Value any
	Stack []byte
}

// Error implements the error interface.
func (e *PanicError) Error() string {
	return fmt.Sprintf("fairscheduler: panic recovered in task handler: %v", e.Value)
}

// Stats captures a point-in-time global telemetry snapshot of a Scheduler.
type Stats struct {
	Submitted      uint64
	Rejected       uint64
	Dropped        uint64
	Dispatched     uint64
	Completed      uint64
	Skipped        uint64
	Errors         uint64
	Panics         uint64
	ActiveWorkers  int64
	PendingTasks   int
	ActiveTenants  int
	TrackedTenants int
	IsClosed       bool
}

// TenantStats captures per-tenant queue and fairness telemetry.
type TenantStats struct {
	Weight    int
	Deficit   int
	Pending   int
	InFlight  int
	Submitted uint64
	Rejected  uint64
	Dropped   uint64
	Completed uint64
}

// CostFunc computes the scheduling cost (in quantum units) of a task item.
type CostFunc[T any] func(item T) int

type config[K comparable, T any] struct {
	workers           int
	maxQueuePerTenant int
	maxTenantInFlight int
	baseQuantum       int
	defaultWeight     int
	tenantWeights     map[K]int
	costFunc          CostFunc[T]
	overflow          OverflowStrategy
	onDrop            func(K, T, error)
}

func defaultConfig[K comparable, T any]() config[K, T] {
	return config[K, T]{
		workers:           4,
		maxQueuePerTenant: 256,
		maxTenantInFlight: 0, // unlimited (bounded by global workers)
		baseQuantum:       1,
		defaultWeight:     1,
		overflow:          OverflowBlock,
	}
}

func (c *config[K, T]) validate() error {
	if c.workers <= 0 {
		return fmt.Errorf("%w: workers (%d) must be positive", ErrInvalidConfig, c.workers)
	}
	if c.maxQueuePerTenant <= 0 {
		return fmt.Errorf("%w: maxQueuePerTenant (%d) must be positive", ErrInvalidConfig, c.maxQueuePerTenant)
	}
	if c.maxTenantInFlight < 0 {
		return fmt.Errorf("%w: maxTenantInFlight (%d) must not be negative", ErrInvalidConfig, c.maxTenantInFlight)
	}
	if c.baseQuantum <= 0 {
		return fmt.Errorf("%w: baseQuantum (%d) must be positive", ErrInvalidConfig, c.baseQuantum)
	}
	if c.defaultWeight <= 0 {
		return fmt.Errorf("%w: defaultWeight (%d) must be positive", ErrInvalidConfig, c.defaultWeight)
	}
	for _, w := range c.tenantWeights {
		if w <= 0 {
			return fmt.Errorf("%w: tenant weight (%d) must be positive", ErrInvalidConfig, w)
		}
	}
	if c.overflow > OverflowDropOldest {
		return fmt.Errorf("%w: unknown overflow strategy %d", ErrInvalidConfig, c.overflow)
	}
	return nil
}

// Option configures a Scheduler instance.
type Option[K comparable, T any, R any] func(*config[K, T])

// WithWorkers sets the number of concurrent worker goroutines draining tenant queues.
func WithWorkers[K comparable, T any, R any](n int) Option[K, T, R] {
	return func(c *config[K, T]) {
		c.workers = n
	}
}

// WithMaxQueuePerTenant sets the bounded queue capacity for each individual tenant.
func WithMaxQueuePerTenant[K comparable, T any, R any](n int) Option[K, T, R] {
	return func(c *config[K, T]) {
		c.maxQueuePerTenant = n
	}
}

// WithMaxTenantInFlight caps the maximum number of concurrently executing tasks for any single tenant.
// Setting 0 disables the per-tenant cap, allowing full work conservation up to global Workers.
func WithMaxTenantInFlight[K comparable, T any, R any](n int) Option[K, T, R] {
	return func(c *config[K, T]) {
		c.maxTenantInFlight = n
	}
}

// WithBaseQuantum sets the base scheduling credit granted per unit of tenant weight in each DRR round.
func WithBaseQuantum[K comparable, T any, R any](quantum int) Option[K, T, R] {
	return func(c *config[K, T]) {
		c.baseQuantum = quantum
	}
}

// WithDefaultWeight sets the default scheduling weight assigned to newly seen tenants.
func WithDefaultWeight[K comparable, T any, R any](weight int) Option[K, T, R] {
	return func(c *config[K, T]) {
		c.defaultWeight = weight
	}
}

// WithTenantWeight pre-registers a specific scheduling weight for tenant.
func WithTenantWeight[K comparable, T any, R any](tenant K, weight int) Option[K, T, R] {
	return func(c *config[K, T]) {
		if c.tenantWeights == nil {
			c.tenantWeights = make(map[K]int)
		}
		c.tenantWeights[tenant] = weight
	}
}

// WithCostFunc sets a custom cost estimator for task items so heavier tasks consume proportional deficit.
func WithCostFunc[K comparable, T any, R any](fn CostFunc[T]) Option[K, T, R] {
	return func(c *config[K, T]) {
		c.costFunc = fn
	}
}

// WithOverflowStrategy sets the backpressure policy when a tenant's queue reaches MaxQueuePerTenant.
func WithOverflowStrategy[K comparable, T any, R any](strategy OverflowStrategy) Option[K, T, R] {
	return func(c *config[K, T]) {
		c.overflow = strategy
	}
}

// WithOnDrop registers an optional callback invoked when a task is rejected or evicted due to overflow.
// Note: invoked synchronously under the scheduler lock, so keep it fast and non-blocking.
func WithOnDrop[K comparable, T any, R any](fn func(tenant K, item T, reason error)) Option[K, T, R] {
	return func(c *config[K, T]) {
		c.onDrop = fn
	}
}
