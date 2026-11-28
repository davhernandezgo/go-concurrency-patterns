package batcher_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/batcher"
)

func TestNew_Validation(t *testing.T) {
	t.Parallel()

	noop := func(ctx context.Context, items []int) ([]int, error) { return items, nil }

	cases := []struct {
		name string
		fn   batcher.BatchFunc[int, int]
		opts []batcher.Option[int, int]
	}{
		{"nil func", nil, nil},
		{"zero batch size", noop, []batcher.Option[int, int]{batcher.WithMaxBatchSize[int, int](0)}},
		{"negative batch size", noop, []batcher.Option[int, int]{batcher.WithMaxBatchSize[int, int](-1)}},
		{"zero queue size", noop, []batcher.Option[int, int]{batcher.WithMaxQueueSize[int, int](0)}},
		{"zero concurrent flushes", noop, []batcher.Option[int, int]{batcher.WithMaxConcurrentFlushes[int, int](0)}},
		{"negative maxWait", noop, []batcher.Option[int, int]{batcher.WithMaxWait[int, int](-time.Millisecond)}},
		{"negative maxWeight", noop, []batcher.Option[int, int]{batcher.WithMaxBatchWeight[int, int](-10, nil)}},
		{"weight without sizer", noop, []batcher.Option[int, int]{batcher.WithMaxBatchWeight[int, int](100, nil)}},
		{"invalid overflow", noop, []batcher.Option[int, int]{batcher.WithOverflowStrategy[int, int](batcher.OverflowStrategy(99))}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := batcher.New(tc.fn, tc.opts...)
			if !errors.Is(err, batcher.ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig, got %v (b=%v)", err, b)
			}
		})
	}

	if _, err := batcher.NewAsync[int](nil); !errors.Is(err, batcher.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil NewAsync func, got %v", err)
	}
}

func TestBatcher_SizeTriggeredFlushAndOrder(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var batches [][]int

	b, err := batcher.NewAsync(func(ctx context.Context, items []int) error {
		cp := make([]int, len(items))
		copy(cp, items)
		mu.Lock()
		batches = append(batches, cp)
		mu.Unlock()
		return nil
	},
		batcher.WithMaxBatchSize[int, struct{}](4),
		batcher.WithMaxWait[int, struct{}](time.Hour), // ensure only size triggers before shutdown
	)
	if err != nil {
		t.Fatalf("NewAsync failed: %v", err)
	}

	for i := 0; i < 10; i++ {
		if err := b.Submit(context.Background(), i); err != nil {
			t.Fatalf("Submit(%d) failed: %v", i, err)
		}
	}

	// Wait until first 2 full batches (8 items) are flushed by size.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if b.Stats().SizeFlushes >= 2 && b.Stats().ItemsProcessed >= 8 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	if stats := b.Stats(); stats.SizeFlushes != 2 || stats.ItemsProcessed != 8 {
		t.Fatalf("expected 2 size flushes / 8 items before shutdown, got %+v", stats)
	}

	// Shutdown flushes the remaining 2 items.
	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 3 {
		t.Fatalf("expected 3 batches, got %d: %v", len(batches), batches)
	}
	if len(batches[0]) != 4 || len(batches[1]) != 4 || len(batches[2]) != 2 {
		t.Fatalf("unexpected batch sizes: %v", batches)
	}

	flat := make([]int, 0, 10)
	for _, batch := range batches {
		flat = append(flat, batch...)
	}
	for i := 0; i < 10; i++ {
		if flat[i] != i {
			t.Fatalf("order mismatch at %d: got %d", i, flat[i])
		}
	}
}

func TestBatcher_TimerTriggeredFlush(t *testing.T) {
	t.Parallel()

	flushed := make(chan []string, 4)
	b, err := batcher.NewAsync(func(ctx context.Context, items []string) error {
		cp := append([]string(nil), items...)
		flushed <- cp
		return nil
	},
		batcher.WithMaxBatchSize[string, struct{}](100),
		batcher.WithMaxWait[string, struct{}](20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewAsync failed: %v", err)
	}
	defer func() { _ = b.Shutdown(context.Background()) }()

	for _, s := range []string{"a", "b", "c"} {
		if err := b.Submit(context.Background(), s); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	select {
	case got := <-flushed:
		if len(got) != 3 {
			t.Fatalf("expected 3 items in timer flush, got %v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for linger timer flush")
	}

	if stats := b.Stats(); stats.TimerFlushes < 1 {
		t.Fatalf("expected TimerFlushes >= 1, got %+v", stats)
	}
}

func TestBatcher_WeightLimitAndItemTooLarge(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var batches [][]string

	b, err := batcher.NewAsync(func(ctx context.Context, items []string) error {
		cp := append([]string(nil), items...)
		mu.Lock()
		batches = append(batches, cp)
		mu.Unlock()
		return nil
	},
		batcher.WithMaxBatchSize[string, struct{}](10),
		batcher.WithMaxBatchWeight[string, struct{}](10, func(s string) int { return len(s) }),
		batcher.WithMaxWait[string, struct{}](time.Hour),
	)
	if err != nil {
		t.Fatalf("NewAsync failed: %v", err)
	}

	// Single item exceeding weight limit must fail fast.
	if err := b.Submit(context.Background(), "01234567890"); !errors.Is(err, batcher.ErrItemTooLarge) {
		t.Fatalf("expected ErrItemTooLarge, got %v", err)
	}

	// Total weights: 6 + 6 = 12 >= 10 -> split into [aaaaaa] (6) and [bbbbbb, cccc] (10).
	for _, s := range []string{"aaaaaa", "bbbbbb", "cccc"} {
		if err := b.Submit(context.Background(), s); err != nil {
			t.Fatalf("Submit(%q) failed: %v", s, err)
		}
	}

	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 2 {
		t.Fatalf("expected 2 weight-split batches, got %d: %v", len(batches), batches)
	}
	if len(batches[0]) != 1 || batches[0][0] != "aaaaaa" {
		t.Fatalf("unexpected first batch: %v", batches[0])
	}
	if len(batches[1]) != 2 || batches[1][0] != "bbbbbb" || batches[1][1] != "cccc" {
		t.Fatalf("unexpected second batch: %v", batches[1])
	}
}

func TestBatcher_Execute_GroupCommitCoalescing(t *testing.T) {
	t.Parallel()

	var flushCount atomic.Int32
	b, err := batcher.New(func(ctx context.Context, items []int) ([]string, error) {
		flushCount.Add(1)
		res := make([]string, len(items))
		for i, v := range items {
			res[i] = fmt.Sprintf("val:%d", v*2)
		}
		return res, nil
	},
		batcher.WithMaxBatchSize[int, string](16),
		batcher.WithMaxWait[int, string](15*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer func() { _ = b.Shutdown(context.Background()) }()

	const callers = 32
	var wg sync.WaitGroup
	wg.Add(callers)

	for i := 0; i < callers; i++ {
		i := i
		go func() {
			defer wg.Done()
			got, err := b.Execute(context.Background(), i)
			if err != nil {
				t.Errorf("Execute(%d) failed: %v", i, err)
				return
			}
			want := fmt.Sprintf("val:%d", i*2)
			if got != want {
				t.Errorf("Execute(%d) = %q, want %q", i, got, want)
			}
		}()
	}
	wg.Wait()

	if fc := flushCount.Load(); fc == 0 || fc >= callers {
		t.Fatalf("expected coalesced batching (1 <= flushes < %d), got %d", callers, fc)
	}
}

func TestBatcher_Execute_ErrorAndMismatchAndPanicRecovery(t *testing.T) {
	t.Parallel()

	t.Run("error propagation", func(t *testing.T) {
		sentinel := errors.New("db write failed")
		b, err := batcher.New(func(ctx context.Context, items []int) ([]int, error) {
			return nil, sentinel
		}, batcher.WithMaxBatchSize[int, int](2), batcher.WithMaxWait[int, int](5*time.Millisecond))
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		defer func() { _ = b.Shutdown(context.Background()) }()

		_, gotErr := b.Execute(context.Background(), 42)
		if !errors.Is(gotErr, sentinel) {
			t.Fatalf("expected sentinel error, got %v", gotErr)
		}
		if b.Stats().FlushErrors != 1 {
			t.Fatalf("expected FlushErrors=1, got %d", b.Stats().FlushErrors)
		}
	})

	t.Run("result length mismatch", func(t *testing.T) {
		b, err := batcher.New(func(ctx context.Context, items []int) ([]int, error) {
			return []int{}, nil // wrong length
		}, batcher.WithMaxBatchSize[int, int](2), batcher.WithMaxWait[int, int](5*time.Millisecond))
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		defer func() { _ = b.Shutdown(context.Background()) }()

		_, gotErr := b.Execute(context.Background(), 1)
		if !errors.Is(gotErr, batcher.ErrResultMismatch) {
			t.Fatalf("expected ErrResultMismatch, got %v", gotErr)
		}
	})

	t.Run("panic recovery", func(t *testing.T) {
		var calls atomic.Int32
		b, err := batcher.New(func(ctx context.Context, items []int) ([]int, error) {
			if calls.Add(1) == 1 {
				panic("boom")
			}
			out := make([]int, len(items))
			for i, v := range items {
				out[i] = v + 1
			}
			return out, nil
		}, batcher.WithMaxBatchSize[int, int](1), batcher.WithMaxWait[int, int](5*time.Millisecond))
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		defer func() { _ = b.Shutdown(context.Background()) }()

		_, gotErr := b.Execute(context.Background(), 10)
		var pe *batcher.PanicError
		if !errors.As(gotErr, &pe) {
			t.Fatalf("expected *PanicError, got %v", gotErr)
		}

		// Batcher remains healthy for subsequent batches.
		val, err := b.Execute(context.Background(), 10)
		if err != nil || val != 11 {
			t.Fatalf("expected recovery to (11, nil), got (%d, %v)", val, err)
		}
		if b.Stats().Panics != 1 {
			t.Fatalf("expected Panics=1, got %d", b.Stats().Panics)
		}
	})
}

func TestBatcher_Execute_ContextCancellationSkipsPending(t *testing.T) {
	t.Parallel()

	gate := make(chan struct{})
	var seen []int
	var mu sync.Mutex

	b, err := batcher.New(func(ctx context.Context, items []int) ([]int, error) {
		<-gate
		mu.Lock()
		seen = append(seen, items...)
		mu.Unlock()
		return items, nil
	},
		batcher.WithMaxBatchSize[int, int](1),
		batcher.WithMaxConcurrentFlushes[int, int](1),
		batcher.WithMaxWait[int, int](time.Hour),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	// Occupy the sole flush worker.
	firstDone := make(chan error, 1)
	go func() {
		_, err := b.Execute(context.Background(), 1)
		firstDone <- err
	}()
	// Give worker a moment to enter BatchFunc.
	time.Sleep(15 * time.Millisecond)

	// Enqueue a second item that cancels before the flush worker becomes free.
	cctx, cancel := context.WithCancel(context.Background())
	secondDone := make(chan error, 1)
	go func() {
		_, err := b.Execute(cctx, 2)
		secondDone <- err
	}()
	time.Sleep(15 * time.Millisecond)
	cancel()

	if err := <-secondDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Unblock the flush worker and shut down.
	close(gate)
	if err := <-firstDone; err != nil {
		t.Fatalf("first Execute failed: %v", err)
	}
	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 || seen[0] != 1 {
		t.Fatalf("expected cancelled pending item 2 to be skipped, got seen=%v", seen)
	}
}

func TestBatcher_OverflowStrategies(t *testing.T) {
	t.Parallel()

	t.Run("OverflowReject and TrySubmit", func(t *testing.T) {
		gate := make(chan struct{})
		var droppedCount atomic.Int32

		b, err := batcher.NewAsync(func(ctx context.Context, items []int) error {
			<-gate
			return nil
		},
			batcher.WithMaxBatchSize[int, struct{}](1),
			batcher.WithMaxQueueSize[int, struct{}](2),
			batcher.WithMaxConcurrentFlushes[int, struct{}](1),
			batcher.WithOverflowStrategy[int, struct{}](batcher.OverflowReject),
			batcher.WithOnDrop[int, struct{}](func(item int, reason error) {
				droppedCount.Add(1)
			}),
		)
		if err != nil {
			t.Fatalf("NewAsync failed: %v", err)
		}

		// Item 1 enters the blocking flusher.
		if err := b.Submit(context.Background(), 1); err != nil {
			t.Fatalf("Submit 1 failed: %v", err)
		}
		time.Sleep(15 * time.Millisecond)

		// Queue capacity is 2: items 2 and 3 fill the queue.
		if err := b.Submit(context.Background(), 2); err != nil {
			t.Fatalf("Submit 2 failed: %v", err)
		}
		if err := b.Submit(context.Background(), 3); err != nil {
			t.Fatalf("Submit 3 failed: %v", err)
		}
		// Item 4 must be rejected.
		if err := b.TrySubmit(4); !errors.Is(err, batcher.ErrQueueFull) {
			t.Fatalf("expected ErrQueueFull, got %v", err)
		}

		close(gate)
		if err := b.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown failed: %v", err)
		}
		if droppedCount.Load() != 1 || b.Stats().Rejected != 1 {
			t.Fatalf("expected 1 rejection, dropped=%d rejected=%d", droppedCount.Load(), b.Stats().Rejected)
		}
	})

	t.Run("OverflowDropOldest wakes Execute waiter", func(t *testing.T) {
		gate := make(chan struct{})
		var mu sync.Mutex
		var processed []int

		b, err := batcher.New(func(ctx context.Context, items []int) ([]int, error) {
			<-gate
			mu.Lock()
			processed = append(processed, items...)
			mu.Unlock()
			return items, nil
		},
			batcher.WithMaxBatchSize[int, int](1),
			batcher.WithMaxQueueSize[int, int](2),
			batcher.WithMaxConcurrentFlushes[int, int](1),
			batcher.WithOverflowStrategy[int, int](batcher.OverflowDropOldest),
		)
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		// Occupy flusher.
		_ = b.Submit(context.Background(), 100)
		time.Sleep(15 * time.Millisecond)

		evictedErr := make(chan error, 1)
		go func() {
			_, err := b.Execute(context.Background(), 1)
			evictedErr <- err
		}()
		time.Sleep(15 * time.Millisecond)

		// Fill remaining slot and overflow once to evict item 1.
		if err := b.Submit(context.Background(), 2); err != nil {
			t.Fatalf("Submit 2 failed: %v", err)
		}
		if err := b.Submit(context.Background(), 3); err != nil {
			t.Fatalf("Submit 3 failed: %v", err)
		}

		select {
		case err := <-evictedErr:
			if !errors.Is(err, batcher.ErrDropped) {
				t.Fatalf("expected ErrDropped for evicted Execute caller, got %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for evicted Execute caller")
		}

		close(gate)
		if err := b.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown failed: %v", err)
		}
		if b.Stats().Dropped != 1 {
			t.Fatalf("expected Dropped=1, got %d", b.Stats().Dropped)
		}
	})

	t.Run("OverflowBlock unblocks on space and TrySubmit fails fast", func(t *testing.T) {
		gate := make(chan struct{})
		b, err := batcher.NewAsync(func(ctx context.Context, items []int) error {
			<-gate
			return nil
		},
			batcher.WithMaxBatchSize[int, struct{}](1),
			batcher.WithMaxQueueSize[int, struct{}](1),
			batcher.WithMaxConcurrentFlushes[int, struct{}](1),
			batcher.WithOverflowStrategy[int, struct{}](batcher.OverflowBlock),
		)
		if err != nil {
			t.Fatalf("NewAsync failed: %v", err)
		}

		_ = b.Submit(context.Background(), 1)
		time.Sleep(15 * time.Millisecond)
		_ = b.Submit(context.Background(), 2) // fills queue of size 1

		if err := b.TrySubmit(3); !errors.Is(err, batcher.ErrQueueFull) {
			t.Fatalf("expected ErrQueueFull from TrySubmit, got %v", err)
		}

		// Blocked Submit with short timeout fails with DeadlineExceeded.
		tctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := b.Submit(tctx, 3); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}

		close(gate)
		if err := b.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown failed: %v", err)
		}
	})
}

func TestBatcher_FlushBarrierAndConcurrentFlushes(t *testing.T) {
	t.Parallel()

	var active atomic.Int32
	var maxObserved atomic.Int32
	var totalItems atomic.Int32

	b, err := batcher.NewAsync(func(ctx context.Context, items []int) error {
		cur := active.Add(1)
		for {
			prev := maxObserved.Load()
			if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		totalItems.Add(int32(len(items)))
		active.Add(-1)
		return nil
	},
		batcher.WithMaxBatchSize[int, struct{}](4),
		batcher.WithMaxQueueSize[int, struct{}](64),
		batcher.WithMaxConcurrentFlushes[int, struct{}](3),
		batcher.WithMaxWait[int, struct{}](time.Hour),
	)
	if err != nil {
		t.Fatalf("NewAsync failed: %v", err)
	}

	// Empty Flush returns immediately.
	if err := b.Flush(context.Background()); err != nil {
		t.Fatalf("empty Flush failed: %v", err)
	}

	for i := 0; i < 14; i++ {
		if err := b.Submit(context.Background(), i); err != nil {
			t.Fatalf("Submit(%d) failed: %v", i, err)
		}
	}

	if err := b.Flush(context.Background()); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	if got := totalItems.Load(); got != 14 {
		t.Fatalf("expected all 14 items processed after Flush, got %d", got)
	}
	if maxObserved.Load() < 2 || maxObserved.Load() > 3 {
		t.Fatalf("expected concurrent flushes in [2,3], got %d", maxObserved.Load())
	}

	// Idempotent shutdown and closed submission check.
	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown 1 failed: %v", err)
	}
	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown 2 failed: %v", err)
	}
	if err := b.Submit(context.Background(), 99); !errors.Is(err, batcher.ErrBatcherClosed) {
		t.Fatalf("expected ErrBatcherClosed, got %v", err)
	}
	if _, err := b.Execute(context.Background(), 99); !errors.Is(err, batcher.ErrBatcherClosed) {
		t.Fatalf("expected ErrBatcherClosed on Execute, got %v", err)
	}
}

func TestOverflowStrategy_String(t *testing.T) {
	t.Parallel()
	if batcher.OverflowBlock.String() != "BLOCK" {
		t.Fatalf("unexpected BLOCK string: %s", batcher.OverflowBlock.String())
	}
	if batcher.OverflowReject.String() != "REJECT" {
		t.Fatalf("unexpected REJECT string: %s", batcher.OverflowReject.String())
	}
	if batcher.OverflowDropOldest.String() != "DROP_OLDEST" {
		t.Fatalf("unexpected DROP_OLDEST string: %s", batcher.OverflowDropOldest.String())
	}
	if batcher.OverflowStrategy(99).String() != "UNKNOWN" {
		t.Fatalf("unexpected UNKNOWN string: %s", batcher.OverflowStrategy(99).String())
	}
}

func TestBatcher_NewAsyncExecute_MaxWaitZero_And_CancelledFlush(t *testing.T) {
	t.Parallel()

	t.Run("NewAsync supports Execute and MaxWait zero", func(t *testing.T) {
		var count atomic.Int32
		b, err := batcher.NewAsync(func(ctx context.Context, items []int) error {
			count.Add(int32(len(items)))
			return nil
		},
			batcher.WithMaxBatchSize[int, struct{}](16),
			batcher.WithMaxWait[int, struct{}](0),
		)
		if err != nil {
			t.Fatalf("NewAsync failed: %v", err)
		}
		defer func() { _ = b.Shutdown(context.Background()) }()

		if _, err := b.Execute(context.Background(), 7); err != nil {
			t.Fatalf("Execute on NewAsync failed: %v", err)
		}
		if count.Load() != 1 {
			t.Fatalf("expected 1 processed item, got %d", count.Load())
		}
	})

	t.Run("Flush respects context deadline", func(t *testing.T) {
		gate := make(chan struct{})
		b, err := batcher.NewAsync(func(ctx context.Context, items []int) error {
			<-gate
			return nil
		},
			batcher.WithMaxBatchSize[int, struct{}](1),
			batcher.WithMaxConcurrentFlushes[int, struct{}](1),
		)
		if err != nil {
			t.Fatalf("NewAsync failed: %v", err)
		}
		defer func() {
			close(gate)
			_ = b.Shutdown(context.Background())
		}()

		_ = b.Submit(context.Background(), 1)
		_ = b.Submit(context.Background(), 2)

		fctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := b.Flush(fctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded from Flush, got %v", err)
		}
	})
}
