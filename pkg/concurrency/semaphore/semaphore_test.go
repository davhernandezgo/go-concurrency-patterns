package semaphore

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewValidation(t *testing.T) {
	if _, err := New(0); !errors.Is(err, ErrInvalidCapacity) {
		t.Fatalf("expected ErrInvalidCapacity for 0, got %v", err)
	}
	if _, err := New(-5); !errors.Is(err, ErrInvalidCapacity) {
		t.Fatalf("expected ErrInvalidCapacity for -5, got %v", err)
	}
	sem, err := New(10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	stats := sem.Stats()
	if stats.Capacity != 10 || stats.Available != 10 || stats.InUse != 0 {
		t.Fatalf("unexpected initial stats: %+v", stats)
	}
}

func TestAcquireReleaseAndEdgeCases(t *testing.T) {
	sem := MustNew(10)
	ctx := context.Background()

	if err := sem.Acquire(ctx, 0); !errors.Is(err, ErrInvalidWeight) {
		t.Fatalf("expected ErrInvalidWeight, got %v", err)
	}
	if err := sem.Acquire(ctx, 11); !errors.Is(err, ErrExceedsCapacity) {
		t.Fatalf("expected ErrExceedsCapacity, got %v", err)
	}
	if sem.TryAcquire(0) {
		t.Fatal("expected TryAcquire(0) to return false")
	}
	if err := sem.Release(0); !errors.Is(err, ErrInvalidWeight) {
		t.Fatalf("expected ErrInvalidWeight on Release(0), got %v", err)
	}
	if err := sem.Release(1); !errors.Is(err, ErrReleaseExceedsAcquired) {
		t.Fatalf("expected ErrReleaseExceedsAcquired, got %v", err)
	}

	if err := sem.Acquire(ctx, 6); err != nil {
		t.Fatalf("Acquire(6) failed: %v", err)
	}
	if !sem.TryAcquire(4) {
		t.Fatal("expected TryAcquire(4) to succeed")
	}
	if sem.TryAcquire(1) {
		t.Fatal("expected TryAcquire(1) to fail when full")
	}

	if err := sem.Release(10); err != nil {
		t.Fatalf("Release(10) failed: %v", err)
	}

	stats := sem.Stats()
	if stats.InUse != 0 || stats.Available != 10 || stats.TotalAcquired != 2 || stats.TotalReleased != 1 || stats.TotalRejected != 2 {
		t.Fatalf("unexpected stats after release: %+v", stats)
	}
}

func TestFIFOAntiStarvation(t *testing.T) {
	sem := MustNew(5)
	ctx := context.Background()

	// Hold 3 permits so only 2 remain.
	if err := sem.Acquire(ctx, 3); err != nil {
		t.Fatalf("initial Acquire(3) failed: %v", err)
	}

	// Queue a heavy request (weight 4) that cannot fit yet.
	heavyStarted := make(chan struct{})
	heavyAcquired := make(chan error, 1)
	go func() {
		close(heavyStarted)
		heavyAcquired <- sem.Acquire(ctx, 4)
	}()
	<-heavyStarted

	// Wait briefly until heavy waiter is enqueued.
	deadline := time.Now().Add(time.Second)
	for sem.Stats().Waiters == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if sem.Stats().Waiters != 1 {
		t.Fatalf("expected 1 queued waiter, got %d", sem.Stats().Waiters)
	}

	// Small TryAcquire must be rejected because heavy waiter is ahead in FIFO order.
	if sem.TryAcquire(1) {
		t.Fatal("expected TryAcquire(1) to respect queued FIFO waiter")
	}

	// Small blocking Acquire(2) would fit in the 2 currently available permits,
	// but must queue behind the heavy waiter instead of jumping ahead and starving it.
	order := make(chan string, 2)
	smallDone := make(chan error, 1)
	go func() {
		err := sem.Acquire(ctx, 2)
		if err == nil {
			order <- "small"
		}
		smallDone <- err
	}()

	for sem.Stats().Waiters < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	// Releasing 3 frees all 5 permits -> heavy waiter must wake BEFORE small waiter.
	if err := sem.Release(3); err != nil {
		t.Fatalf("Release(3) failed: %v", err)
	}

	if err := <-heavyAcquired; err != nil {
		t.Fatalf("heavy Acquire failed: %v", err)
	}
	order <- "heavy"

	// Small waiter (weight=2) stays blocked (only 1 permit free) until heavy releases.
	select {
	case got := <-smallDone:
		t.Fatalf("small waiter should not acquire before heavy releases, got err=%v", got)
	case <-time.After(25 * time.Millisecond):
	}

	if err := sem.Release(4); err != nil {
		t.Fatalf("Release(4) failed: %v", err)
	}
	if err := <-smallDone; err != nil {
		t.Fatalf("small Acquire failed: %v", err)
	}
	if err := sem.Release(2); err != nil {
		t.Fatalf("Release(2) failed: %v", err)
	}

	first := <-order
	second := <-order
	if first != "heavy" || second != "small" {
		t.Fatalf("expected FIFO order [heavy, small], got [%s, %s]", first, second)
	}
}

func TestContextCancellationWakesSubsequentWaiters(t *testing.T) {
	sem := MustNew(4)
	bg := context.Background()

	if err := sem.Acquire(bg, 3); err != nil {
		t.Fatalf("Acquire(3) failed: %v", err)
	}

	// Head waiter asks for 3 (blocked), cancels shortly after.
	cancellableCtx, cancel := context.WithTimeout(bg, 30*time.Millisecond)
	defer cancel()

	headErr := make(chan error, 1)
	go func() {
		headErr <- sem.Acquire(cancellableCtx, 3)
	}()

	deadline := time.Now().Add(time.Second)
	for sem.Stats().Waiters == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	// Second waiter asks for 1, which fits in the remaining 1 permit once head cancels!
	secondErr := make(chan error, 1)
	go func() {
		secondErr <- sem.Acquire(bg, 1)
	}()

	if err := <-headErr; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded for head waiter, got %v", err)
	}
	if err := <-secondErr; err != nil {
		t.Fatalf("expected second waiter to wake after head cancellation, got %v", err)
	}

	if err := sem.Release(4); err != nil {
		t.Fatalf("Release(4) failed: %v", err)
	}
}

func TestSetCapacityWakesWaiters(t *testing.T) {
	sem := MustNew(2)
	ctx := context.Background()

	if err := sem.Acquire(ctx, 2); err != nil {
		t.Fatalf("Acquire(2) failed: %v", err)
	}

	if err := sem.SetCapacity(0); !errors.Is(err, ErrInvalidCapacity) {
		t.Fatalf("expected ErrInvalidCapacity, got %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- sem.Acquire(ctx, 2)
	}()

	deadline := time.Now().Add(time.Second)
	for sem.Stats().Waiters == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	if err := sem.SetCapacity(4); err != nil {
		t.Fatalf("SetCapacity(4) failed: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("expected waiter to wake after SetCapacity(4), got %v", err)
	}
	if err := sem.Release(4); err != nil {
		t.Fatalf("Release(4) failed: %v", err)
	}
}

func TestConcurrentInvariantsRace(t *testing.T) {
	const capacity = int64(16)
	sem := MustNew(capacity)
	ctx := context.Background()

	var currentWeight atomic.Int64
	var maxObserved atomic.Int64
	var wg sync.WaitGroup

	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			weight := int64((id % 5) + 1)
			for iter := 0; iter < 25; iter++ {
				if err := sem.Acquire(ctx, weight); err != nil {
					t.Errorf("Acquire failed: %v", err)
					return
				}
				cur := currentWeight.Add(weight)
				for {
					prev := maxObserved.Load()
					if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur > capacity {
					t.Errorf("capacity invariant violated: inUse=%d > capacity=%d", cur, capacity)
				}
				time.Sleep(50 * time.Microsecond)
				currentWeight.Add(-weight)
				if err := sem.Release(weight); err != nil {
					t.Errorf("Release failed: %v", err)
					return
				}
			}
		}(g)
	}

	wg.Wait()

	stats := sem.Stats()
	if stats.InUse != 0 || stats.Available != capacity || stats.Waiters != 0 {
		t.Fatalf("expected clean post-test stats, got %+v", stats)
	}
	if maxObserved.Load() <= 0 || maxObserved.Load() > capacity {
		t.Fatalf("unexpected maxObserved=%d", maxObserved.Load())
	}
}
