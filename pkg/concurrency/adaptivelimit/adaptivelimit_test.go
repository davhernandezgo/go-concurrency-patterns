package adaptivelimit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLimiter_BasicAcquireRelease(t *testing.T) {
	limiter := New(
		WithInitialLimit(5),
		WithLimitBounds(1, 10),
	)

	ctx := context.Background()
	tok, err := limiter.Acquire(ctx)
	if err != nil {
		t.Fatalf("expected acquire to succeed, got %v", err)
	}

	snap := limiter.Snapshot()
	if snap.InFlight != 1 {
		t.Fatalf("expected InFlight to be 1, got %d", snap.InFlight)
	}
	if snap.TotalAcquired != 1 {
		t.Fatalf("expected TotalAcquired to be 1, got %d", snap.TotalAcquired)
	}

	tok.OnSuccess()

	snap = limiter.Snapshot()
	if snap.InFlight != 0 {
		t.Fatalf("expected InFlight to be 0 after release, got %d", snap.InFlight)
	}
	if snap.TotalSuccess != 1 {
		t.Fatalf("expected TotalSuccess to be 1, got %d", snap.TotalSuccess)
	}
}

func TestLimiter_TryAcquire_Saturation(t *testing.T) {
	limiter := New(
		WithInitialLimit(3),
		WithLimitBounds(1, 3),
	)

	var tokens []Token
	for i := 0; i < 3; i++ {
		tok, ok := limiter.TryAcquire()
		if !ok || tok == nil {
			t.Fatalf("expected TryAcquire #%d to succeed", i+1)
		}
		tokens = append(tokens, tok)
	}

	// 4th acquisition should fail immediately
	tok, ok := limiter.TryAcquire()
	if ok || tok != nil {
		t.Fatalf("expected 4th TryAcquire to fail due to saturation")
	}

	snap := limiter.Snapshot()
	if snap.TotalRejected != 1 {
		t.Fatalf("expected TotalRejected to be 1, got %d", snap.TotalRejected)
	}

	// Release one token and try again
	tokens[0].OnSuccess()

	tok, ok = limiter.TryAcquire()
	if !ok || tok == nil {
		t.Fatalf("expected TryAcquire to succeed after releasing a slot")
	}
	tokens = append(tokens, tok)

	for _, tk := range tokens[1:] {
		tk.OnSuccess()
	}

	snap = limiter.Snapshot()
	if snap.InFlight != 0 {
		t.Fatalf("expected InFlight to be 0, got %d", snap.InFlight)
	}
}

func TestLimiter_Vegas_LimitExpansionAndContraction(t *testing.T) {
	vegas := NewVegasAlgorithm(func(v *VegasAlgorithm) {
		v.Alpha = 2.0
		v.Beta = 4.0
		v.StepSize = 1.0
		v.MinLimit = 1.0
		v.MaxLimit = 20.0
	})

	limiter := New(
		WithInitialLimit(5),
		WithLimitBounds(1, 20),
		WithAlgorithm(vegas),
	)

	ctx := context.Background()

	// 1. Establish a fast baseline minRTT of 10ms
	tok, _ := limiter.Acquire(ctx)
	time.Sleep(10 * time.Millisecond)
	tok.OnSuccess()

	initialLimit := limiter.Snapshot().CurrentLimit

	// 2. Simulate 5 very fast requests (no queue delay, RTT <= minRTT) -> limit should expand
	for i := 0; i < 5; i++ {
		tk, err := limiter.Acquire(ctx)
		if err != nil {
			t.Fatalf("acquire failed: %v", err)
		}
		tk.OnSuccess()
	}

	expandedLimit := limiter.Snapshot().CurrentLimit
	if expandedLimit <= initialLimit {
		t.Fatalf("expected limit to expand from %.1f, got %.1f", initialLimit, expandedLimit)
	}

	// 3. Simulate queue delay: long latency requests (e.g. 100ms) with multiple in-flight
	// With minRTT=10ms and RTT=100ms, queueSize = limit * (1 - 10/100) = 0.9 * limit > Beta (4.0)
	var inFlightTokens []Token
	for i := 0; i < int(expandedLimit); i++ {
		tk, ok := limiter.TryAcquire()
		if ok {
			inFlightTokens = append(inFlightTokens, tk)
		}
	}

	// Hold artificial delay to produce large RTT
	time.Sleep(80 * time.Millisecond)
	for _, tk := range inFlightTokens {
		tk.OnSuccess()
	}

	contractedLimit := limiter.Snapshot().CurrentLimit
	if contractedLimit >= expandedLimit {
		t.Fatalf("expected limit to contract from %.1f under latency, got %.1f", expandedLimit, contractedLimit)
	}
}

func TestLimiter_Gradient_LimitAdjustment(t *testing.T) {
	gradientAlgo := NewGradientAlgorithm(func(g *GradientAlgorithm) {
		g.RttTolerance = 1.5
		g.Smoothing = 0.5
		g.MinLimit = 1.0
		g.MaxLimit = 50.0
	})

	limiter := New(
		WithInitialLimit(10),
		WithLimitBounds(1, 50),
		WithAlgorithm(gradientAlgo),
	)

	ctx := context.Background()
	tok, err := limiter.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire error: %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	tok.OnSuccess()

	snap := limiter.Snapshot()
	if snap.Algorithm != "gradient2" {
		t.Fatalf("expected algorithm name 'gradient2', got '%s'", snap.Algorithm)
	}

	// Trigger error with drop
	tok, _ = limiter.Acquire(ctx)
	tok.OnError(errors.New("backend 503 unavailable"))

	snap = limiter.Snapshot()
	if snap.TotalErrors != 1 {
		t.Fatalf("expected TotalErrors to be 1, got %d", snap.TotalErrors)
	}
}

func TestLimiter_Queueing_FIFO_And_Timeout(t *testing.T) {
	limiter := New(
		WithInitialLimit(1),
		WithLimitBounds(1, 1),
		WithQueue(2, 50*time.Millisecond),
	)

	ctx := context.Background()

	// Acquire the single available slot
	tok1, err := limiter.Acquire(ctx)
	if err != nil {
		t.Fatalf("first acquire failed: %v", err)
	}

	// Launch waiter in goroutine
	waiterDone := make(chan Token, 1)
	go func() {
		tok2, err := limiter.Acquire(ctx)
		if err != nil {
			waiterDone <- nil
			return
		}
		waiterDone <- tok2
	}()

	// Short pause to ensure goroutine is waiting in queue
	time.Sleep(10 * time.Millisecond)

	// Release first token; waiter should be awakened
	tok1.OnSuccess()

	select {
	case tok2 := <-waiterDone:
		if tok2 == nil {
			t.Fatalf("expected waiter to acquire token successfully")
		}
		tok2.OnSuccess()
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("timed out waiting for queued waiter to be signaled")
	}

	// Test queue timeout
	tokOccupied, _ := limiter.Acquire(ctx)
	_, errTimeout := limiter.Acquire(ctx)
	if !errors.Is(errTimeout, ErrLimitExceeded) {
		t.Fatalf("expected ErrLimitExceeded on queue timeout, got %v", errTimeout)
	}
	tokOccupied.OnSuccess()
}

func TestLimiter_ContextCancellation(t *testing.T) {
	limiter := New(
		WithInitialLimit(1),
		WithLimitBounds(1, 1),
		WithQueue(5, 5*time.Second),
	)

	ctx := context.Background()
	tok, err := limiter.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire failed: %v", err)
	}

	cancelCtx, cancel := context.WithCancel(context.Background())
	errChan := make(chan error, 1)

	go func() {
		_, err := limiter.Acquire(cancelCtx)
		errChan <- err
	}()

	time.Sleep(15 * time.Millisecond)
	cancel()

	err = <-errChan
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	tok.OnSuccess()

	snap := limiter.Snapshot()
	if snap.InFlight != 0 {
		t.Fatalf("expected InFlight 0 after cancellation and release, got %d", snap.InFlight)
	}
}

func TestLimiter_Execute_Helper(t *testing.T) {
	limiter := New(
		WithInitialLimit(5),
		WithLimitBounds(1, 10),
	)

	ctx := context.Background()

	// Successful execution
	res, err := Execute(ctx, limiter, func(ctx context.Context) (string, error) {
		return "hello adaptive", nil
	})
	if err != nil || res != "hello adaptive" {
		t.Fatalf("unexpected Execute result: %v, %v", res, err)
	}

	// Failed execution
	expectedErr := errors.New("business error")
	_, err = Execute(ctx, limiter, func(ctx context.Context) (string, error) {
		return "", expectedErr
	})
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected business error, got %v", err)
	}

	snap := limiter.Snapshot()
	if snap.TotalSuccess != 1 || snap.TotalErrors != 1 {
		t.Fatalf("expected 1 success and 1 error, got %d, %d", snap.TotalSuccess, snap.TotalErrors)
	}
}

func TestLimiter_Close(t *testing.T) {
	limiter := New(WithInitialLimit(5))
	limiter.Close()

	ctx := context.Background()
	_, err := limiter.Acquire(ctx)
	if !errors.Is(err, ErrLimiterClosed) {
		t.Fatalf("expected ErrLimiterClosed, got %v", err)
	}

	_, ok := limiter.TryAcquire()
	if ok {
		t.Fatalf("expected TryAcquire to return false on closed limiter")
	}
}

func TestLimiter_Concurrent_Stress_Race(t *testing.T) {
	limiter := New(
		WithInitialLimit(10),
		WithLimitBounds(2, 30),
		WithQueue(100, 100*time.Millisecond),
	)

	ctx := context.Background()
	var wg sync.WaitGroup
	var completed atomic.Uint64
	numWorkers := 40
	opsPerWorker := 30

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < opsPerWorker; j++ {
				tok, err := limiter.Acquire(ctx)
				if err != nil {
					continue
				}
				// Simulate small workload
				time.Sleep(50 * time.Microsecond)
				if (id+j)%5 == 0 {
					tok.OnError(errors.New("simulated error"))
				} else if (id+j)%7 == 0 {
					tok.OnIgnore()
				} else {
					tok.OnSuccess()
				}
				completed.Add(1)
			}
		}(i)
	}

	wg.Wait()

	if completed.Load() == 0 {
		t.Fatalf("expected some operations to complete successfully")
	}

	snap := limiter.Snapshot()
	if snap.InFlight != 0 {
		t.Fatalf("expected 0 in-flight after all goroutines finish, got %d", snap.InFlight)
	}
}
