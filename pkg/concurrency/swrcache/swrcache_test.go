package swrcache_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/swrcache"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestNew_Validation(t *testing.T) {
	noop := func(ctx context.Context, k string) (int, error) { return 0, nil }

	if _, err := swrcache.New[string, int](nil); !errors.Is(err, swrcache.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil loader, got %v", err)
	}
	if _, err := swrcache.New(noop, swrcache.WithShards[string, int](3)); !errors.Is(err, swrcache.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for non-power-of-2 shards, got %v", err)
	}
	if _, err := swrcache.New(noop, swrcache.WithFreshTTL[string, int](0)); !errors.Is(err, swrcache.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for zero freshTTL, got %v", err)
	}
	if _, err := swrcache.New(noop, swrcache.WithStaleTTL[string, int](-time.Second)); !errors.Is(err, swrcache.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for negative staleTTL, got %v", err)
	}
	if _, err := swrcache.New(noop, swrcache.WithMaxBackgroundRefreshes[string, int](0)); !errors.Is(err, swrcache.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for zero bg refreshes, got %v", err)
	}
}

func TestCache_FreshStaleExpiredLifecycle(t *testing.T) {
	clk := newFakeClock()
	var loads atomic.Int32
	refreshStarted := make(chan struct{}, 4)
	releaseRefresh := make(chan struct{})

	cache, err := swrcache.New(func(ctx context.Context, key string) (int, error) {
		n := int(loads.Add(1))
		if n == 2 {
			refreshStarted <- struct{}{}
			<-releaseRefresh
		}
		return n * 100, nil
	},
		swrcache.WithNowFunc[string, int](clk.Now),
		swrcache.WithFreshTTL[string, int](10*time.Second),
		swrcache.WithStaleTTL[string, int](20*time.Second),
		swrcache.WithShards[string, int](4),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer func() { _ = cache.Close(context.Background()) }()

	ctx := context.Background()

	// 1. Cold miss -> loads value 100.
	v, err := cache.Get(ctx, "user:1")
	if err != nil || v != 100 {
		t.Fatalf("cold miss got (%d, %v), want (100, nil)", v, err)
	}
	if _, state, ok := cache.Peek("user:1"); !ok || state != swrcache.StateFresh {
		t.Fatalf("expected StateFresh, got (%v, %v)", state, ok)
	}

	// 2. Within FreshTTL -> fresh hit, no additional load.
	clk.Advance(5 * time.Second)
	v, err = cache.Get(ctx, "user:1")
	if err != nil || v != 100 {
		t.Fatalf("fresh hit got (%d, %v), want (100, nil)", v, err)
	}
	if loads.Load() != 1 {
		t.Fatalf("expected 1 load on fresh hit, got %d", loads.Load())
	}

	// 3. Past FreshTTL (10s), within StaleTTL (30s) -> returns stale 100 immediately & refreshes in background.
	clk.Advance(6 * time.Second) // t = 11s
	if _, state, ok := cache.Peek("user:1"); !ok || state != swrcache.StateStale {
		t.Fatalf("expected StateStale, got (%v, %v)", state, ok)
	}

	v, err = cache.Get(ctx, "user:1")
	if err != nil || v != 100 {
		t.Fatalf("stale hit should immediately return 100, got (%d, %v)", v, err)
	}

	// Wait for background refresh to start, verify second stale call doesn't spawn duplicate refresh.
	<-refreshStarted
	v2, err := cache.Get(ctx, "user:1")
	if err != nil || v2 != 100 {
		t.Fatalf("second stale hit got (%d, %v), want (100, nil)", v2, err)
	}

	close(releaseRefresh)

	// Poll briefly until background refresh commits 200.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		val, state, ok := cache.Peek("user:1")
		if ok && state == swrcache.StateFresh && val == 200 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	v, err = cache.Get(ctx, "user:1")
	if err != nil || v != 200 {
		t.Fatalf("post-SWR fresh hit got (%d, %v), want (200, nil)", v, err)
	}

	// 4. Past FreshTTL + StaleTTL -> StateExpired, blocks for fresh load 300.
	clk.Advance(35 * time.Second)
	if _, state, ok := cache.Peek("user:1"); !ok || state != swrcache.StateExpired {
		t.Fatalf("expected StateExpired, got (%v, %v)", state, ok)
	}

	v, err = cache.Get(ctx, "user:1")
	if err != nil || v != 300 {
		t.Fatalf("expired miss got (%d, %v), want (300, nil)", v, err)
	}

	stats := cache.Stats()
	if stats.BackgroundRefreshes != 1 {
		t.Fatalf("expected 1 background refresh, got %d", stats.BackgroundRefreshes)
	}
	if stats.StaleHits != 2 {
		t.Fatalf("expected 2 stale hits, got %d", stats.StaleHits)
	}
}

func TestCache_SingleflightCoalescingAndWaiterCancellation(t *testing.T) {
	var loads atomic.Int32
	gate := make(chan struct{})
	started := make(chan struct{}, 1)

	cache, err := swrcache.New(func(ctx context.Context, key string) (string, error) {
		loads.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		<-gate
		return "loaded:" + key, nil
	}, swrcache.WithShards[string, string](8))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer func() { _ = cache.Close(context.Background()) }()

	// Caller 1 initiates the load with a cancellable context.
	c1Ctx, cancelC1 := context.WithCancel(context.Background())
	c1Done := make(chan error, 1)
	go func() {
		_, err := cache.Get(c1Ctx, "hot-key")
		c1Done <- err
	}()

	<-started

	// Launch 50 concurrent waiters on the same hot key.
	const waiters = 50
	var wg sync.WaitGroup
	results := make([]string, waiters)
	errs := make([]error, waiters)
	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = cache.Get(context.Background(), "hot-key")
		}(i)
	}

	// Cancel Caller 1 while others are waiting; others must still succeed!
	cancelC1()
	if err := <-c1Done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled for caller 1, got %v", err)
	}

	// Release loader.
	close(gate)
	wg.Wait()

	if loads.Load() != 1 {
		t.Fatalf("expected exactly 1 coalesced load, got %d", loads.Load())
	}
	for i := 0; i < waiters; i++ {
		if errs[i] != nil || results[i] != "loaded:hot-key" {
			t.Fatalf("waiter %d failed: (%q, %v)", i, results[i], errs[i])
		}
	}

	stats := cache.Stats()
	if stats.Coalesced < 1 {
		t.Fatalf("expected coalesced count >= 1, got %d", stats.Coalesced)
	}
}

func TestCache_BoundedLRUEvictionAndCallbacks(t *testing.T) {
	var evicted []string
	var mu sync.Mutex

	cache, err := swrcache.New(func(ctx context.Context, key string) (int, error) {
		return len(key), nil
	},
		swrcache.WithShards[string, int](1), // single shard to test exact LRU order
		swrcache.WithMaxEntries[string, int](2),
		swrcache.WithOnEvict[string, int](func(k string, v int, reason swrcache.EvictReason) {
			mu.Lock()
			defer mu.Unlock()
			evicted = append(evicted, k)
		}),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer func() { _ = cache.Close(context.Background()) }()

	ctx := context.Background()
	_ = cache.Set("a", 1)
	_ = cache.Set("b", 2)

	// Touch "a" so "b" becomes LRU.
	v, err := cache.Get(ctx, "a")
	if err != nil || v != 1 {
		t.Fatalf("Get(a) got (%d, %v)", v, err)
	}

	// Insert "c" -> should evict "b".
	_ = cache.Set("c", 3)

	if _, _, ok := cache.Peek("b"); ok {
		t.Fatal("expected 'b' to be evicted by LRU")
	}
	if _, _, ok := cache.Peek("a"); !ok {
		t.Fatal("expected 'a' to remain cached")
	}

	mu.Lock()
	if len(evicted) != 1 || evicted[0] != "b" {
		mu.Unlock()
		t.Fatalf("expected evicted=[b], got %v", evicted)
	}
	mu.Unlock()

	if !cache.Invalidate("a") {
		t.Fatal("expected Invalidate(a) to return true")
	}
	if cache.Invalidate("a") {
		t.Fatal("expected second Invalidate(a) to return false")
	}
	cache.InvalidateAll()
	if cache.Stats().Entries != 0 {
		t.Fatalf("expected 0 entries after InvalidateAll, got %d", cache.Stats().Entries)
	}
}

func TestCache_NegativeCachingAndStalePreservationOnError(t *testing.T) {
	clk := newFakeClock()
	sentinel := errors.New("upstream 503")
	var failMode atomic.Bool
	var loads atomic.Int32

	cache, err := swrcache.New(func(ctx context.Context, key string) (string, error) {
		loads.Add(1)
		if failMode.Load() {
			return "", sentinel
		}
		return "ok", nil
	},
		swrcache.WithNowFunc[string, string](clk.Now),
		swrcache.WithFreshTTL[string, string](5*time.Second),
		swrcache.WithStaleTTL[string, string](10*time.Second),
		swrcache.WithNegativeTTL[string, string](4*time.Second),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer func() { _ = cache.Close(context.Background()) }()

	ctx := context.Background()

	// 1. Negative caching shields failing origin for missing key.
	failMode.Store(true)
	_, err = cache.Get(ctx, "neg")
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}
	_, err = cache.Get(ctx, "neg")
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected cached negative error, got %v", err)
	}
	if loads.Load() != 1 {
		t.Fatalf("expected negative cache to shield origin (1 load), got %d", loads.Load())
	}

	// Advance past negativeTTL -> recovers when origin recovers.
	clk.Advance(5 * time.Second)
	failMode.Store(false)
	val, err := cache.Get(ctx, "neg")
	if err != nil || val != "ok" {
		t.Fatalf("expected recovery 'ok', got (%q, %v)", val, err)
	}

	// 2. Background SWR error must NOT overwrite valid stale positive entry.
	clk.Advance(6 * time.Second) // into stale window
	failMode.Store(true)
	val, err = cache.Get(ctx, "neg")
	if err != nil || val != "ok" {
		t.Fatalf("expected stale 'ok', got (%q, %v)", val, err)
	}

	// Wait for background refresh error to be recorded.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cache.Stats().RefreshErrors >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Stale positive entry should still be intact!
	if v, state, ok := cache.Peek("neg"); !ok || state != swrcache.StateStale || v != "ok" {
		t.Fatalf("expected stale positive entry preserved, got (%q, %v, %v)", v, state, ok)
	}
}

func TestCache_PanicRecoveryAndClose(t *testing.T) {
	cache, err := swrcache.New(func(ctx context.Context, key string) (int, error) {
		panic("boom")
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	_, err = cache.Get(context.Background(), "k")
	var panicErr *swrcache.PanicError
	if !errors.As(err, &panicErr) {
		t.Fatalf("expected *PanicError, got %v", err)
	}
	if cache.Stats().Panics != 1 {
		t.Fatalf("expected Panics == 1, got %d", cache.Stats().Panics)
	}

	if err := cache.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if _, err := cache.Get(context.Background(), "k"); !errors.Is(err, swrcache.ErrCacheClosed) {
		t.Fatalf("expected ErrCacheClosed after Close, got %v", err)
	}
}
