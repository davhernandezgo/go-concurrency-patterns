package swrcache

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// Cache is a sharded, bounded-LRU, singleflight-coalescing Stale-While-Revalidate (SWR) cache.
//
// Fresh entries are served directly from per-shard memory with zero heap allocations.
// Stale entries (past FreshTTL, within StaleTTL) are returned immediately while a single
// bounded-concurrency background goroutine refreshes the key.
// Expired or missing keys coalesce concurrent callers via per-key singleflight so only
// one loader invocation runs per key under thundering-herd traffic.
type Cache[K comparable, V any] struct {
	cfg        config[K, V]
	loader     LoaderFunc[K, V]
	shards     []shard[K, V]
	shardMask  uint64
	baseCtx    context.Context
	cancelBase context.CancelFunc
	bgSem      chan struct{}
	wg         sync.WaitGroup
	closed     atomic.Bool

	hits          atomic.Uint64
	staleHits     atomic.Uint64
	misses        atomic.Uint64
	coalesced     atomic.Uint64
	bgRefreshes   atomic.Uint64
	refreshErrors atomic.Uint64
	panics        atomic.Uint64
	evictions     atomic.Uint64
}

// New constructs a Cache backed by loader and functional options.
func New[K comparable, V any](loader LoaderFunc[K, V], opts ...Option[K, V]) (*Cache[K, V], error) {
	if loader == nil {
		return nil, fmt.Errorf("%w: loader function must not be nil", ErrInvalidConfig)
	}
	cfg := defaultConfig[K, V]()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	perShardMax := 0
	if cfg.maxEntries > 0 {
		perShardMax = (cfg.maxEntries + cfg.shards - 1) / cfg.shards
		if perShardMax < 1 {
			perShardMax = 1
		}
	}

	shards := make([]shard[K, V], cfg.shards)
	for i := range shards {
		shards[i] = newShard[K, V](perShardMax)
	}

	baseCtx, cancelBase := context.WithCancel(context.Background())

	return &Cache[K, V]{
		cfg:        cfg,
		loader:     loader,
		shards:     shards,
		shardMask:  uint64(cfg.shards - 1),
		baseCtx:    baseCtx,
		cancelBase: cancelBase,
		bgSem:      make(chan struct{}, cfg.maxBackgroundRefreshes),
	}, nil
}

func (c *Cache[K, V]) shardFor(key K) *shard[K, V] {
	return &c.shards[hashKey(key)&c.shardMask]
}

// Get retrieves the value for key using Stale-While-Revalidate semantics and singleflight coalescing.
func (c *Cache[K, V]) Get(ctx context.Context, key K) (V, error) {
	var zero V
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if c.closed.Load() {
		return zero, ErrCacheClosed
	}

	sh := c.shardFor(key)
	now := c.cfg.nowFunc()

	sh.mu.Lock()
	if entry, ok := sh.items[key]; ok {
		if entry.isNegative {
			if now.Before(entry.hardExpiry) {
				sh.moveToFront(entry)
				err := entry.err
				sh.mu.Unlock()
				c.hits.Add(1)
				return zero, err
			}
		} else if now.Before(entry.softExpiry) {
			sh.moveToFront(entry)
			val := entry.val
			sh.mu.Unlock()
			c.hits.Add(1)
			return val, nil
		} else if now.Before(entry.hardExpiry) {
			sh.moveToFront(entry)
			val := entry.val
			c.maybeTriggerBackgroundRefreshLocked(sh, key)
			sh.mu.Unlock()
			c.staleHits.Add(1)
			return val, nil
		}
	}

	// Hard miss or expired entry: coalesce via per-key singleflight.
	c.misses.Add(1)
	if call, ok := sh.inflight[key]; ok {
		c.coalesced.Add(1)
		sh.mu.Unlock()
		return c.awaitCall(ctx, call)
	}

	if c.closed.Load() {
		sh.mu.Unlock()
		return zero, ErrCacheClosed
	}

	call := &inflightCall[V]{done: make(chan struct{})}
	sh.inflight[key] = call
	c.wg.Add(1)
	sh.mu.Unlock()

	go func() {
		defer c.wg.Done()
		c.executeLoad(sh, key, call)
	}()

	return c.awaitCall(ctx, call)
}

func (c *Cache[K, V]) maybeTriggerBackgroundRefreshLocked(sh *shard[K, V], key K) {
	if c.closed.Load() {
		return
	}
	if _, exists := sh.inflight[key]; exists {
		return
	}
	select {
	case c.bgSem <- struct{}{}:
		call := &inflightCall[V]{done: make(chan struct{})}
		sh.inflight[key] = call
		c.bgRefreshes.Add(1)
		c.wg.Add(1)
		go func() {
			defer func() {
				<-c.bgSem
				c.wg.Done()
			}()
			c.executeLoad(sh, key, call)
		}()
	default:
		// Background concurrency cap reached; skip async trigger and serve stale.
	}
}

func (c *Cache[K, V]) awaitCall(ctx context.Context, call *inflightCall[V]) (V, error) {
	var zero V
	select {
	case <-call.done:
		return call.val, call.err
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

func (c *Cache[K, V]) executeLoad(sh *shard[K, V], key K, call *inflightCall[V]) {
	loadCtx, cancel := context.WithTimeout(c.baseCtx, c.cfg.refreshTimeout)
	defer cancel()

	val, err := c.invokeLoaderSafe(loadCtx, key)

	var (
		evKey   K
		evVal   V
		evicted bool
	)

	sh.mu.Lock()
	delete(sh.inflight, key)

	if err == nil {
		now := c.cfg.nowFunc()
		softExp := now.Add(c.cfg.freshTTL)
		hardExp := softExp.Add(c.cfg.staleTTL)
		evKey, evVal, evicted = sh.put(key, val, nil, false, softExp, hardExp)
		call.val = val
		call.err = nil
	} else {
		c.refreshErrors.Add(1)
		call.err = err
		if c.cfg.negativeTTL > 0 {
			now := c.cfg.nowFunc()
			existing, exists := sh.items[key]
			// Preserve still-valid stale positive entries if a background SWR reload fails.
			if !exists || existing.isNegative || !now.Before(existing.hardExpiry) {
				var zero V
				negExp := now.Add(c.cfg.negativeTTL)
				evKey, evVal, evicted = sh.put(key, zero, err, true, negExp, negExp)
			}
		}
	}

	close(call.done)
	sh.mu.Unlock()

	if evicted {
		c.evictions.Add(1)
		if c.cfg.onEvict != nil {
			c.cfg.onEvict(evKey, evVal, EvictCapacity)
		}
	}
}

func (c *Cache[K, V]) invokeLoaderSafe(ctx context.Context, key K) (val V, err error) {
	defer func() {
		if r := recover(); r != nil {
			c.panics.Add(1)
			err = &PanicError{
				Value: r,
				Stack: debug.Stack(),
			}
		}
	}()
	return c.loader(ctx, key)
}

// Peek inspects a cached entry without triggering a refresh or altering LRU order.
func (c *Cache[K, V]) Peek(key K) (V, EntryState, bool) {
	var zero V
	sh := c.shardFor(key)
	now := c.cfg.nowFunc()

	sh.mu.Lock()
	entry, ok := sh.items[key]
	if !ok || entry.isNegative {
		sh.mu.Unlock()
		return zero, StateMissing, false
	}
	val := entry.val
	softExp := entry.softExpiry
	hardExp := entry.hardExpiry
	sh.mu.Unlock()

	if now.Before(softExp) {
		return val, StateFresh, true
	}
	if now.Before(hardExp) {
		return val, StateStale, true
	}
	return val, StateExpired, true
}

// Set inserts or updates key with the configured FreshTTL and StaleTTL.
func (c *Cache[K, V]) Set(key K, val V) error {
	return c.SetWithTTL(key, val, c.cfg.freshTTL, c.cfg.staleTTL)
}

// SetWithTTL inserts or updates key with explicit freshTTL and staleTTL durations.
func (c *Cache[K, V]) SetWithTTL(key K, val V, freshTTL, staleTTL time.Duration) error {
	if c.closed.Load() {
		return ErrCacheClosed
	}
	if freshTTL <= 0 || staleTTL < 0 {
		return fmt.Errorf("%w: freshTTL must be positive and staleTTL non-negative", ErrInvalidConfig)
	}

	sh := c.shardFor(key)
	now := c.cfg.nowFunc()
	softExp := now.Add(freshTTL)
	hardExp := softExp.Add(staleTTL)

	sh.mu.Lock()
	evKey, evVal, evicted := sh.put(key, val, nil, false, softExp, hardExp)
	sh.mu.Unlock()

	if evicted {
		c.evictions.Add(1)
		if c.cfg.onEvict != nil {
			c.cfg.onEvict(evKey, evVal, EvictCapacity)
		}
	}
	return nil
}

// Invalidate removes key from the cache if present and returns true if an entry existed.
func (c *Cache[K, V]) Invalidate(key K) bool {
	sh := c.shardFor(key)

	sh.mu.Lock()
	entry, ok := sh.items[key]
	if !ok {
		sh.mu.Unlock()
		return false
	}
	sh.unlink(entry)
	delete(sh.items, key)
	val := entry.val
	isNeg := entry.isNegative
	sh.mu.Unlock()

	if !isNeg {
		c.evictions.Add(1)
		if c.cfg.onEvict != nil {
			c.cfg.onEvict(key, val, EvictInvalidate)
		}
	}
	return true
}

// InvalidateAll clears all entries across every shard.
func (c *Cache[K, V]) InvalidateAll() {
	type evictedItem struct {
		key K
		val V
	}
	var notified []evictedItem

	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		for k, e := range sh.items {
			if !e.isNegative {
				c.evictions.Add(1)
				if c.cfg.onEvict != nil {
					notified = append(notified, evictedItem{key: k, val: e.val})
				}
			}
		}
		clear(sh.items)
		sh.head = nil
		sh.tail = nil
		sh.mu.Unlock()
	}

	for _, item := range notified {
		c.cfg.onEvict(item.key, item.val, EvictInvalidate)
	}
}

// Stats returns a snapshot of cache telemetry counters.
func (c *Cache[K, V]) Stats() Stats {
	totalEntries := 0
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		totalEntries += len(sh.items)
		sh.mu.Unlock()
	}

	return Stats{
		Entries:             totalEntries,
		Hits:                c.hits.Load(),
		StaleHits:           c.staleHits.Load(),
		Misses:              c.misses.Load(),
		Coalesced:           c.coalesced.Load(),
		BackgroundRefreshes: c.bgRefreshes.Load(),
		RefreshErrors:       c.refreshErrors.Load(),
		Panics:              c.panics.Load(),
		Evictions:           c.evictions.Load(),
		Closed:              c.closed.Load(),
	}
}

// Close stops accepting new operations, cancels in-flight refreshes, and waits for them to finish or ctx to expire.
func (c *Cache[K, V]) Close(ctx context.Context) error {
	if c.closed.CompareAndSwap(false, true) {
		c.cancelBase()
	}

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
