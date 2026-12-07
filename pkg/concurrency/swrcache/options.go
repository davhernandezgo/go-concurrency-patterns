package swrcache

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var (
	// ErrInvalidConfig is returned by New when cache configuration parameters are invalid.
	ErrInvalidConfig = errors.New("swrcache: invalid configuration")

	// ErrCacheClosed is returned when operating on a closed Cache.
	ErrCacheClosed = errors.New("swrcache: cache is closed")
)

// PanicError wraps a recovered panic value and stack trace from a LoaderFunc invocation.
type PanicError struct {
	Value any
	Stack []byte
}

// Error implements the error interface.
func (e *PanicError) Error() string {
	return fmt.Sprintf("swrcache: panic recovered in loader: %v", e.Value)
}

// EntryState describes the freshness lifecycle state of a cached entry.
type EntryState uint8

const (
	// StateMissing indicates no entry is present for the key.
	StateMissing EntryState = iota
	// StateFresh indicates the entry is within FreshTTL and can be served without revalidation.
	StateFresh
	// StateStale indicates FreshTTL elapsed but StaleTTL has not; served immediately while revalidating asynchronously.
	StateStale
	// StateExpired indicates both FreshTTL and StaleTTL elapsed; callers must wait for a fresh load.
	StateExpired
)

// String returns the human-readable name of an EntryState.
func (s EntryState) String() string {
	switch s {
	case StateMissing:
		return "MISSING"
	case StateFresh:
		return "FRESH"
	case StateStale:
		return "STALE"
	case StateExpired:
		return "EXPIRED"
	default:
		return "UNKNOWN"
	}
}

// EvictReason indicates why an entry was removed from the cache.
type EvictReason uint8

const (
	// EvictCapacity indicates eviction due to shard LRU capacity limit.
	EvictCapacity EvictReason = iota
	// EvictInvalidate indicates explicit invalidation via Invalidate or InvalidateAll.
	EvictInvalidate
)

// Stats captures a point-in-time telemetry snapshot of the Cache.
type Stats struct {
	Entries             int
	Hits                uint64
	StaleHits           uint64
	Misses              uint64
	Coalesced           uint64
	BackgroundRefreshes uint64
	RefreshErrors       uint64
	Panics              uint64
	Evictions           uint64
	Closed              bool
}

// LoaderFunc loads the authoritative value for key.
type LoaderFunc[K comparable, V any] func(ctx context.Context, key K) (V, error)

// Option configures a Cache instance.
type Option[K comparable, V any] func(*config[K, V])

type config[K comparable, V any] struct {
	shards                 int
	maxEntries             int
	freshTTL               time.Duration
	staleTTL               time.Duration
	negativeTTL            time.Duration
	maxBackgroundRefreshes int
	refreshTimeout         time.Duration
	nowFunc                func() time.Time
	onEvict                func(key K, val V, reason EvictReason)
}

func defaultConfig[K comparable, V any]() config[K, V] {
	return config[K, V]{
		shards:                 16,
		maxEntries:             1024,
		freshTTL:               30 * time.Second,
		staleTTL:               60 * time.Second,
		negativeTTL:            0,
		maxBackgroundRefreshes: 32,
		refreshTimeout:         10 * time.Second,
		nowFunc:                time.Now,
	}
}

func (c *config[K, V]) validate() error {
	if c.shards <= 0 || (c.shards&(c.shards-1)) != 0 {
		return fmt.Errorf("%w: shards must be a positive power of 2 (got %d)", ErrInvalidConfig, c.shards)
	}
	if c.maxEntries < 0 {
		return fmt.Errorf("%w: maxEntries must be non-negative (got %d)", ErrInvalidConfig, c.maxEntries)
	}
	if c.freshTTL <= 0 {
		return fmt.Errorf("%w: freshTTL must be positive (got %v)", ErrInvalidConfig, c.freshTTL)
	}
	if c.staleTTL < 0 {
		return fmt.Errorf("%w: staleTTL must be non-negative (got %v)", ErrInvalidConfig, c.staleTTL)
	}
	if c.negativeTTL < 0 {
		return fmt.Errorf("%w: negativeTTL must be non-negative (got %v)", ErrInvalidConfig, c.negativeTTL)
	}
	if c.maxBackgroundRefreshes <= 0 {
		return fmt.Errorf("%w: maxBackgroundRefreshes must be positive (got %d)", ErrInvalidConfig, c.maxBackgroundRefreshes)
	}
	if c.refreshTimeout <= 0 {
		return fmt.Errorf("%w: refreshTimeout must be positive (got %v)", ErrInvalidConfig, c.refreshTimeout)
	}
	if c.nowFunc == nil {
		return fmt.Errorf("%w: nowFunc must not be nil", ErrInvalidConfig)
	}
	return nil
}

// WithShards sets the number of independent cache shards (must be a power of 2).
func WithShards[K comparable, V any](shards int) Option[K, V] {
	return func(c *config[K, V]) { c.shards = shards }
}

// WithMaxEntries sets the global maximum number of cached entries across all shards (0 = unbounded).
func WithMaxEntries[K comparable, V any](maxEntries int) Option[K, V] {
	return func(c *config[K, V]) { c.maxEntries = maxEntries }
}

// WithFreshTTL sets how long a loaded value is considered fresh.
func WithFreshTTL[K comparable, V any](d time.Duration) Option[K, V] {
	return func(c *config[K, V]) { c.freshTTL = d }
}

// WithStaleTTL sets the stale-while-revalidate grace window after FreshTTL expires.
func WithStaleTTL[K comparable, V any](d time.Duration) Option[K, V] {
	return func(c *config[K, V]) { c.staleTTL = d }
}

// WithNegativeTTL caches loader errors for d to shield failing origins from retry storms.
func WithNegativeTTL[K comparable, V any](d time.Duration) Option[K, V] {
	return func(c *config[K, V]) { c.negativeTTL = d }
}

// WithMaxBackgroundRefreshes caps concurrent asynchronous SWR background reloads.
func WithMaxBackgroundRefreshes[K comparable, V any](limit int) Option[K, V] {
	return func(c *config[K, V]) { c.maxBackgroundRefreshes = limit }
}

// WithRefreshTimeout sets the per-load timeout applied to loader invocations.
func WithRefreshTimeout[K comparable, V any](d time.Duration) Option[K, V] {
	return func(c *config[K, V]) { c.refreshTimeout = d }
}

// WithNowFunc overrides the clock source (useful for deterministic unit tests).
func WithNowFunc[K comparable, V any](fn func() time.Time) Option[K, V] {
	return func(c *config[K, V]) { c.nowFunc = fn }
}

// WithOnEvict registers a callback invoked whenever an entry is evicted or invalidated.
func WithOnEvict[K comparable, V any](fn func(key K, val V, reason EvictReason)) Option[K, V] {
	return func(c *config[K, V]) { c.onEvict = fn }
}
