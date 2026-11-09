package future

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestFuture_SpawnAndGet_Success(t *testing.T) {
	ctx := context.Background()
	fut := Spawn(ctx, func(ctx context.Context) (string, error) {
		time.Sleep(10 * time.Millisecond)
		return "hello future", nil
	})

	if fut.IsCompleted() {
		t.Fatalf("expected future to be pending initially")
	}

	val, err := fut.Get(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if val != "hello future" {
		t.Fatalf("expected 'hello future', got '%s'", val)
	}

	if fut.State() != StateFulfilled {
		t.Fatalf("expected state FULFILLED, got %s", fut.State())
	}

	// Repeated Get returns memoized value instantly
	val2, err2 := fut.Get(ctx)
	if err2 != nil || val2 != val {
		t.Fatalf("memoized Get failed: %v, %s", err2, val2)
	}
}

func TestFuture_Spawn_Error(t *testing.T) {
	ctx := context.Background()
	expectedErr := errors.New("database connection failed")
	fut := Spawn(ctx, func(ctx context.Context) (int, error) {
		return 0, expectedErr
	})

	val, err := fut.Get(ctx)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected error %v, got %v", expectedErr, err)
	}
	if val != 0 {
		t.Fatalf("expected zero value, got %d", val)
	}
	if fut.State() != StateRejected {
		t.Fatalf("expected state REJECTED, got %s", fut.State())
	}
}

func TestFuture_Promise_ResolveReject(t *testing.T) {
	prom, fut := NewPromise[int]()

	if fut.State() != StatePending {
		t.Fatalf("expected PENDING, got %s", fut.State())
	}

	if !prom.Resolve(42) {
		t.Fatalf("expected first resolve to succeed")
	}

	// Second resolve should be a no-op
	if prom.Resolve(99) {
		t.Fatalf("expected second resolve to return false")
	}

	// Rejecting resolved promise should be a no-op
	if prom.Reject(errors.New("late err")) {
		t.Fatalf("expected reject on resolved promise to return false")
	}

	val, err := fut.Get(context.Background())
	if err != nil || val != 42 {
		t.Fatalf("expected 42, nil; got %d, %v", val, err)
	}
	if fut.State() != StateFulfilled {
		t.Fatalf("expected FULFILLED, got %s", fut.State())
	}
}

func TestFuture_Resolved_And_Rejected(t *testing.T) {
	f1 := Resolved("instant-value")
	if f1.State() != StateFulfilled || !f1.IsCompleted() {
		t.Fatalf("expected fulfilled state")
	}
	val, err := f1.Get(context.Background())
	if err != nil || val != "instant-value" {
		t.Fatalf("unexpected result: %s, %v", val, err)
	}

	sampleErr := errors.New("instant-err")
	f2 := Rejected[string](sampleErr)
	if f2.State() != StateRejected || !f2.IsCompleted() {
		t.Fatalf("expected rejected state")
	}
	_, err2 := f2.Get(context.Background())
	if !errors.Is(err2, sampleErr) {
		t.Fatalf("expected %v, got %v", sampleErr, err2)
	}
}

func TestFuture_GetTimeout(t *testing.T) {
	fut := Spawn(context.Background(), func(ctx context.Context) (int, error) {
		time.Sleep(100 * time.Millisecond)
		return 100, nil
	})

	_, err := fut.GetTimeout(10 * time.Millisecond)
	if !errors.Is(err, ErrFutureTimeout) {
		t.Fatalf("expected ErrFutureTimeout, got %v", err)
	}

	// Waiting with enough time succeeds
	val, err := fut.GetTimeout(200 * time.Millisecond)
	if err != nil || val != 100 {
		t.Fatalf("expected 100, got %d, err: %v", val, err)
	}
}

func TestFuture_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fut := Spawn(ctx, func(ctx context.Context) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	})

	cancel()
	_, err := fut.Get(context.Background())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if fut.State() != StateCancelled {
		t.Fatalf("expected state CANCELLED, got %s", fut.State())
	}
}

func TestFuture_Cancel_Method(t *testing.T) {
	fut := Spawn(context.Background(), func(ctx context.Context) (int, error) {
		time.Sleep(50 * time.Millisecond)
		return 1, nil
	})

	fut.Cancel()

	_, err := fut.Get(context.Background())
	if !errors.Is(err, ErrFutureCancelled) {
		t.Fatalf("expected ErrFutureCancelled, got %v", err)
	}
	if fut.State() != StateCancelled {
		t.Fatalf("expected CANCELLED, got %s", fut.State())
	}
}

func TestFuture_Then_Chaining(t *testing.T) {
	f1 := Spawn(context.Background(), func(ctx context.Context) (int, error) {
		return 21, nil
	})

	f2 := Then(f1, func(val int) (string, error) {
		return fmt.Sprintf("result: %d", val*2), nil
	})

	res, err := f2.Get(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res != "result: 42" {
		t.Fatalf("expected 'result: 42', got '%s'", res)
	}

	// Test propagation of failure through Then
	errOriginal := errors.New("initial failure")
	fFail := Spawn(context.Background(), func(ctx context.Context) (int, error) {
		return 0, errOriginal
	})

	fChained := Then(fFail, func(val int) (string, error) {
		return "should not run", nil
	})

	_, errPropagated := fChained.Get(context.Background())
	if !errors.Is(errPropagated, errOriginal) {
		t.Fatalf("expected propagated error %v, got %v", errOriginal, errPropagated)
	}
}

func TestFuture_Catch_Recovery(t *testing.T) {
	// Case 1: Error caught and recovered
	fFail := Rejected[int](errors.New("downstream timeout"))
	fRecovered := Catch(fFail, func(err error) (int, error) {
		return 999, nil // fallback default
	})

	val, err := fRecovered.Get(context.Background())
	if err != nil || val != 999 {
		t.Fatalf("expected recovery with 999, got %d, err: %v", val, err)
	}

	// Case 2: Success bypasses catch
	fSuccess := Resolved(123)
	fBypass := Catch(fSuccess, func(err error) (int, error) {
		return 0, errors.New("should not be called")
	})

	val2, err2 := fBypass.Get(context.Background())
	if err2 != nil || val2 != 123 {
		t.Fatalf("expected 123, got %d, err: %v", val2, err2)
	}
}

func TestFuture_All_SuccessAndFastFail(t *testing.T) {
	ctx := context.Background()

	// Case 1: Empty slice returns empty slice immediately
	emptyFut := All[int](ctx)
	emptyRes, err := emptyFut.Get(ctx)
	if err != nil || len(emptyRes) != 0 {
		t.Fatalf("expected empty slice, got %v, %v", emptyRes, err)
	}

	// Case 2: All succeed
	f1 := Spawn(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(10 * time.Millisecond)
		return 10, nil
	})
	f2 := Spawn(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(5 * time.Millisecond)
		return 20, nil
	})
	f3 := Resolved(30)

	allFut := All(ctx, f1, f2, f3)
	results, err := allFut.Get(ctx)
	if err != nil {
		t.Fatalf("unexpected error in All: %v", err)
	}
	if len(results) != 3 || results[0] != 10 || results[1] != 20 || results[2] != 30 {
		t.Fatalf("expected [10, 20, 30], got %v", results)
	}

	// Case 3: Fast-fail on one error
	failErr := errors.New("node failure")
	fSlow := Spawn(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(200 * time.Millisecond)
		return 99, nil
	})
	fFastFail := Spawn(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(10 * time.Millisecond)
		return 0, failErr
	})

	start := time.Now()
	allFailFut := All(ctx, fSlow, fFastFail)
	_, err = allFailFut.Get(ctx)
	elapsed := time.Since(start)

	if !errors.Is(err, failErr) {
		t.Fatalf("expected error %v, got %v", failErr, err)
	}
	if elapsed > 150*time.Millisecond {
		t.Fatalf("expected fast-fail without waiting for slow future, took %v", elapsed)
	}
}

func TestFuture_Race_FirstToSettle(t *testing.T) {
	ctx := context.Background()

	// Empty
	emptyRace := Race[string](ctx)
	_, err := emptyRace.Get(ctx)
	if !errors.Is(err, ErrEmptyFutures) {
		t.Fatalf("expected ErrEmptyFutures, got %v", err)
	}

	fSlow := Spawn(ctx, func(ctx context.Context) (string, error) {
		time.Sleep(100 * time.Millisecond)
		return "slow", nil
	})
	fFast := Spawn(ctx, func(ctx context.Context) (string, error) {
		time.Sleep(10 * time.Millisecond)
		return "fast", nil
	})

	winnerFut := Race(ctx, fSlow, fFast)
	res, err := winnerFut.Get(ctx)
	if err != nil || res != "fast" {
		t.Fatalf("expected 'fast', got '%s', err: %v", res, err)
	}
}

func TestFuture_Any_SuccessAndAggregateError(t *testing.T) {
	ctx := context.Background()

	// Empty
	emptyAny := Any[int](ctx)
	_, err := emptyAny.Get(ctx)
	if !errors.Is(err, ErrEmptyFutures) {
		t.Fatalf("expected ErrEmptyFutures, got %v", err)
	}

	// One succeeds while others fail
	err1 := errors.New("fail 1")
	err2 := errors.New("fail 2")
	f1 := Rejected[int](err1)
	f2 := Spawn(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(15 * time.Millisecond)
		return 777, nil
	})
	f3 := Rejected[int](err2)

	anyFut := Any(ctx, f1, f2, f3)
	val, err := anyFut.Get(ctx)
	if err != nil || val != 777 {
		t.Fatalf("expected 777, got %d, err: %v", val, err)
	}

	// All fail -> AggregateError
	fAllFail := Any(ctx, f1, f3)
	_, err = fAllFail.Get(ctx)
	var aggErr *AggregateError
	if !errors.As(err, &aggErr) {
		t.Fatalf("expected AggregateError, got %v", err)
	}
	if len(aggErr.Errors) != 2 {
		t.Fatalf("expected 2 aggregated errors, got %d", len(aggErr.Errors))
	}
}

func TestFuture_AllSettled_MixedOutcomes(t *testing.T) {
	ctx := context.Background()

	errExpected := errors.New("partial err")
	f1 := Resolved(100)
	f2 := Rejected[int](errExpected)
	f3 := Spawn(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(10 * time.Millisecond)
		return 300, nil
	})

	settledFut := AllSettled(ctx, f1, f2, f3)
	results, err := settledFut.Get(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(results))
	}

	if results[0].State != StateFulfilled || results[0].Value != 100 {
		t.Fatalf("unexpected result 0: %+v", results[0])
	}
	if results[1].State != StateRejected || !errors.Is(results[1].Err, errExpected) {
		t.Fatalf("unexpected result 1: %+v", results[1])
	}
	if results[2].State != StateFulfilled || results[2].Value != 300 {
		t.Fatalf("unexpected result 2: %+v", results[2])
	}
}

func TestFuture_ConcurrentStressRace(t *testing.T) {
	ctx := context.Background()
	fut := Spawn(ctx, func(ctx context.Context) (int, error) {
		time.Sleep(15 * time.Millisecond)
		return 42, nil
	})

	const goroutines = 100
	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			select {
			case <-fut.Done():
				val, err := fut.Get(ctx)
				if err != nil || val != 42 {
					t.Errorf("expected 42, got %d, %v", val, err)
				}
			case <-time.After(100 * time.Millisecond):
				t.Errorf("timeout waiting for future")
			}

			// Call helpers under race detector
			_ = fut.State()
			_ = fut.IsCompleted()
			_, _, _ = fut.Result()
		}()
	}

	wg.Wait()
}
