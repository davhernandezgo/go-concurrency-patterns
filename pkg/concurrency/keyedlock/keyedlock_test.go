package keyedlock

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewValidation(t *testing.T) {
	if _, err := New[string](WithShardCount[string](0)); !errors.Is(err, ErrInvalidShardCount) {
		t.Fatalf("expected ErrInvalidShardCount, got %v", err)
	}
	kl := MustNew[string](WithShardCount[string](10))
	if got := kl.Stats().ShardCount; got != 16 {
		t.Fatalf("expected power-of-two shard count 16, got %d", got)
	}
}

func TestKeyedLock_MutualExclusionAndZeroLeak(t *testing.T) {
	kl := MustNew[string]()
	ctx := context.Background()

	const workers = 24
	const incrementsPerWorker = 50

	var sharedCounter int
	var wg sync.WaitGroup
	wg.Add(workers)

	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < incrementsPerWorker; j++ {
				err := kl.Do(ctx, "account:42", func(context.Context) error {
					sharedCounter++
					return nil
				})
				if err != nil {
					t.Errorf("Do returned unexpected error: %v", err)
				}
			}
		}()
	}

	wg.Wait()

	expected := workers * incrementsPerWorker
	if sharedCounter != expected {
		t.Fatalf("expected counter %d, got %d", expected, sharedCounter)
	}

	st := kl.Stats()
	if st.ActiveKeys != 0 {
		t.Fatalf("expected 0 active keys after all unlocks (zero-leak), got %d", st.ActiveKeys)
	}
	if st.TotalAcquired != uint64(expected) || st.TotalReleased != uint64(expected) {
		t.Fatalf("unexpected telemetry: acquired=%d released=%d", st.TotalAcquired, st.TotalReleased)
	}
}

func TestKeyedLock_IndependentKeysRunInParallel(t *testing.T) {
	kl := MustNew[int](WithShardCount[int](16))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Two goroutines hold distinct keys and synchronize on a barrier.
	// If keys blocked each other, this would deadlock until timeout.
	entered := make(chan struct{}, 2)
	release := make(chan struct{})

	var wg sync.WaitGroup
	wg.Add(2)
	for _, key := range []int{101, 202} {
		key := key
		go func() {
			defer wg.Done()
			unlock, err := kl.Lock(ctx, key)
			if err != nil {
				t.Errorf("Lock(%d) failed: %v", key, err)
				return
			}
			defer unlock()
			entered <- struct{}{}
			<-release
		}()
	}

	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("independent keys appear serialized; timed out waiting for parallel entry")
		}
	}
	close(release)
	wg.Wait()

	if kl.Stats().ActiveKeys != 0 {
		t.Fatalf("expected 0 active keys, got %d", kl.Stats().ActiveKeys)
	}
}

func TestKeyedLock_ContextCancellationAndFIFOWakeup(t *testing.T) {
	kl := MustNew[string]()

	unlockHolder, err := kl.Lock(context.Background(), "order:99")
	if err != nil {
		t.Fatalf("initial lock failed: %v", err)
	}

	// Waiter 1 cancels before lock is released.
	waiter1Ctx, cancel1 := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel1()

	errCh1 := make(chan error, 1)
	go func() {
		_, lockErr := kl.Lock(waiter1Ctx, "order:99")
		errCh1 <- lockErr
	}()

	// Ensure Waiter 1 is queued first, then queue Waiter 2.
	time.Sleep(10 * time.Millisecond)

	waiter2Acquired := make(chan struct{})
	go func() {
		unlock2, lockErr := kl.Lock(context.Background(), "order:99")
		if lockErr != nil {
			t.Errorf("waiter 2 failed: %v", lockErr)
			return
		}
		close(waiter2Acquired)
		unlock2()
	}()

	if err1 := <-errCh1; !errors.Is(err1, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded for waiter 1, got %v", err1)
	}

	unlockHolder()

	select {
	case <-waiter2Acquired:
	case <-time.After(time.Second):
		t.Fatal("waiter 2 did not acquire lock after holder released")
	}

	st := kl.Stats()
	if st.ActiveKeys != 0 {
		t.Fatalf("expected 0 active keys after cleanup, got %d", st.ActiveKeys)
	}
	if st.TotalTimeouts != 1 {
		t.Fatalf("expected TotalTimeouts=1, got %d", st.TotalTimeouts)
	}
}

func TestKeyedLock_TryLockAndIdempotentUnlock(t *testing.T) {
	kl := MustNew[string]()

	unlock, ok := kl.TryLock("session:abc")
	if !ok {
		t.Fatal("expected initial TryLock to succeed")
	}

	if _, ok2 := kl.TryLock("session:abc"); ok2 {
		t.Fatal("expected contended TryLock to return false")
	}

	// Calling unlock twice must be idempotent and never corrupt reference counts.
	unlock()
	unlock()

	st := kl.Stats()
	if st.ActiveKeys != 0 || st.TotalReleased != 1 || st.TotalTryRejected != 1 {
		t.Fatalf("unexpected stats after double unlock: %+v", st)
	}

	unlock2, ok3 := kl.TryLock("session:abc")
	if !ok3 {
		t.Fatal("expected TryLock to succeed after release")
	}
	unlock2()
}

func TestKeyedLock_EdgeCasesAndMultiKeyStress(t *testing.T) {
	kl := MustNew[int](WithHasher(func(k int) uint64 { return uint64(k) }))

	if _, err := kl.Lock(nil, 1); !errors.Is(err, ErrNilContext) { //nolint:staticcheck
		t.Fatalf("expected ErrNilContext, got %v", err)
	}
	if err := kl.Do(context.Background(), 1, nil); !errors.Is(err, ErrNilFunc) {
		t.Fatalf("expected ErrNilFunc, got %v", err)
	}

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := kl.Lock(cancelledCtx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	const goroutines = 64
	const numKeys = 8
	const rounds = 40
	var counters [numKeys]atomic.Int64

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				key := (id + r) % numKeys
				if err := kl.Do(context.Background(), key, func(context.Context) error {
					prev := counters[key].Load()
					counters[key].Store(prev + 1)
					return nil
				}); err != nil {
					t.Errorf("Do failed: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()

	var total int64
	for k := 0; k < numKeys; k++ {
		total += counters[k].Load()
	}
	if total != goroutines*rounds {
		t.Fatalf("expected %d total updates, got %d", goroutines*rounds, total)
	}
	if kl.Stats().ActiveKeys != 0 {
		t.Fatalf("expected 0 active keys after stress, got %d", kl.Stats().ActiveKeys)
	}
}
