package fairscheduler_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/fairscheduler"
)

func TestNew_Validation(t *testing.T) {
	noop := func(ctx context.Context, tenant string, item int) (int, error) {
		return item, nil
	}

	cases := []struct {
		name string
		fn   fairscheduler.TaskFunc[string, int, int]
		opts []fairscheduler.Option[string, int, int]
	}{
		{"nil fn", nil, nil},
		{"zero workers", noop, []fairscheduler.Option[string, int, int]{fairscheduler.WithWorkers[string, int, int](0)}},
		{"zero queue", noop, []fairscheduler.Option[string, int, int]{fairscheduler.WithMaxQueuePerTenant[string, int, int](0)}},
		{"negative in-flight", noop, []fairscheduler.Option[string, int, int]{fairscheduler.WithMaxTenantInFlight[string, int, int](-1)}},
		{"zero quantum", noop, []fairscheduler.Option[string, int, int]{fairscheduler.WithBaseQuantum[string, int, int](0)}},
		{"zero default weight", noop, []fairscheduler.Option[string, int, int]{fairscheduler.WithDefaultWeight[string, int, int](0)}},
		{"zero tenant weight", noop, []fairscheduler.Option[string, int, int]{fairscheduler.WithTenantWeight[string, int, int]("a", 0)}},
		{"unknown overflow", noop, []fairscheduler.Option[string, int, int]{fairscheduler.WithOverflowStrategy[string, int, int](fairscheduler.OverflowStrategy(99))}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := fairscheduler.New(tc.fn, tc.opts...)
			if !errors.Is(err, fairscheduler.ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig, got %v", err)
			}
		})
	}

	if _, err := fairscheduler.NewAsync[string, int](nil); !errors.Is(err, fairscheduler.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for NewAsync(nil), got %v", err)
	}

	if got := fairscheduler.OverflowBlock.String(); got != "BLOCK" {
		t.Fatalf("unexpected String: %s", got)
	}
	if got := fairscheduler.OverflowReject.String(); got != "REJECT" {
		t.Fatalf("unexpected String: %s", got)
	}
	if got := fairscheduler.OverflowDropOldest.String(); got != "DROP_OLDEST" {
		t.Fatalf("unexpected String: %s", got)
	}
	if got := fairscheduler.OverflowStrategy(42).String(); got != "UNKNOWN" {
		t.Fatalf("unexpected String: %s", got)
	}
}

func TestExecute_And_NewAsync(t *testing.T) {
	wantErr := errors.New("boom")
	s, err := fairscheduler.New(func(ctx context.Context, tenant string, item int) (string, error) {
		if item < 0 {
			return "", wantErr
		}
		return tenant, nil
	}, fairscheduler.WithWorkers[string, int, string](2))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer func() { _ = s.Shutdown(context.Background()) }()

	res, err := s.Execute(nil, "acme", 10)
	if err != nil || res != "acme" {
		t.Fatalf("unexpected Execute result: (%q, %v)", res, err)
	}

	_, err = s.Execute(context.Background(), "acme", -1)
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Execute(cancelledCtx, "acme", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	var count atomic.Int64
	asyncS, err := fairscheduler.NewAsync(func(ctx context.Context, tenant string, item int) error {
		count.Add(int64(item))
		return nil
	}, fairscheduler.WithWorkers[string, int, struct{}](2))
	if err != nil {
		t.Fatalf("NewAsync failed: %v", err)
	}
	if err := asyncS.Submit(nil, "t1", 7); err != nil {
		t.Fatalf("Submit failed: %v", err)
	}
	if err := asyncS.TrySubmit("t2", 5); err != nil {
		t.Fatalf("TrySubmit failed: %v", err)
	}
	if err := asyncS.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	if got := count.Load(); got != 12 {
		t.Fatalf("expected sum 12, got %d", got)
	}
}

func TestDRR_WeightedFairness(t *testing.T) {
	gate := make(chan struct{})
	var gateOnce sync.Once
	inGate := make(chan struct{})

	var mu sync.Mutex
	order := make([]string, 0, 20)

	s, err := fairscheduler.NewAsync(func(ctx context.Context, tenant string, item int) error {
		if item == -1 {
			close(inGate)
			<-gate
			return nil
		}
		mu.Lock()
		order = append(order, tenant)
		mu.Unlock()
		return nil
	},
		fairscheduler.WithWorkers[string, int, struct{}](1),
		fairscheduler.WithBaseQuantum[string, int, struct{}](1),
		fairscheduler.WithTenantWeight[string, int, struct{}]("gold", 3),
		fairscheduler.WithTenantWeight[string, int, struct{}]("silver", 1),
		fairscheduler.WithMaxQueuePerTenant[string, int, struct{}](64),
	)
	if err != nil {
		t.Fatalf("NewAsync failed: %v", err)
	}
	defer func() {
		gateOnce.Do(func() { close(gate) })
		_ = s.Shutdown(context.Background())
	}()

	// Hold the single worker so we can prefill both queues deterministically.
	if err := s.Submit(context.Background(), "blocker", -1); err != nil {
		t.Fatalf("Submit blocker failed: %v", err)
	}
	<-inGate

	for i := 0; i < 9; i++ {
		if err := s.Submit(context.Background(), "gold", i); err != nil {
			t.Fatalf("Submit gold failed: %v", err)
		}
	}
	for i := 0; i < 3; i++ {
		if err := s.Submit(context.Background(), "silver", i); err != nil {
			t.Fatalf("Submit silver failed: %v", err)
		}
	}

	gateOnce.Do(func() { close(gate) })
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	want := []string{
		"gold", "gold", "gold", "silver",
		"gold", "gold", "gold", "silver",
		"gold", "gold", "gold", "silver",
	}
	if len(order) != len(want) {
		t.Fatalf("expected %d items, got %d (%v)", len(want), len(order), order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("dispatch[%d] = %s, want %s (full order: %v)", i, order[i], want[i], order)
		}
	}
}

func TestDRR_VariableTaskCost_And_LargeCostFastForward(t *testing.T) {
	gate := make(chan struct{})
	inGate := make(chan struct{})
	var mu sync.Mutex
	counts := map[string]int{}

	s, err := fairscheduler.NewAsync(func(ctx context.Context, tenant string, cost int) error {
		if cost == 1 && tenant == "blocker" {
			close(inGate)
			<-gate
			return nil
		}
		mu.Lock()
		counts[tenant]++
		mu.Unlock()
		return nil
	},
		fairscheduler.WithWorkers[string, int, struct{}](1),
		fairscheduler.WithBaseQuantum[string, int, struct{}](10),
		fairscheduler.WithDefaultWeight[string, int, struct{}](1),
		fairscheduler.WithCostFunc[string, int, struct{}](func(cost int) int { return cost }),
		fairscheduler.WithMaxQueuePerTenant[string, int, struct{}](32),
	)
	if err != nil {
		t.Fatalf("NewAsync failed: %v", err)
	}

	if err := s.Submit(context.Background(), "blocker", 1); err != nil {
		t.Fatalf("Submit blocker failed: %v", err)
	}
	<-inGate

	// Heavy tenant: 2 tasks of cost 30 (total cost 60).
	// Light tenant: 6 tasks of cost 10 (total cost 60).
	// Also test fast-forward with a huge cost task (cost 100000).
	for i := 0; i < 2; i++ {
		_ = s.Submit(context.Background(), "heavy", 30)
	}
	for i := 0; i < 6; i++ {
		_ = s.Submit(context.Background(), "light", 10)
	}
	_ = s.Submit(context.Background(), "giant", 100000)

	close(gate)
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	if counts["heavy"] != 2 || counts["light"] != 6 || counts["giant"] != 1 {
		t.Fatalf("unexpected counts: %+v", counts)
	}

	// Non-positive cost should return ErrInvalidCost.
	s2, _ := fairscheduler.NewAsync(func(ctx context.Context, tenant string, cost int) error { return nil },
		fairscheduler.WithCostFunc[string, int, struct{}](func(cost int) int { return cost }),
	)
	defer func() { _ = s2.Shutdown(context.Background()) }()
	if err := s2.Submit(context.Background(), "t", 0); !errors.Is(err, fairscheduler.ErrInvalidCost) {
		t.Fatalf("expected ErrInvalidCost, got %v", err)
	}
}

func TestNoisyNeighbor_And_MaxTenantInFlight(t *testing.T) {
	releaseNoisy := make(chan struct{})
	noisyStarted := make(chan struct{}, 2)

	s, err := fairscheduler.New(func(ctx context.Context, tenant string, item int) (int, error) {
		if tenant == "noisy" {
			select {
			case noisyStarted <- struct{}{}:
			default:
			}
			<-releaseNoisy
		}
		return item * 2, nil
	},
		fairscheduler.WithWorkers[string, int, int](4),
		fairscheduler.WithMaxTenantInFlight[string, int, int](1),
		fairscheduler.WithMaxQueuePerTenant[string, int, int](128),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer func() {
		select {
		case <-releaseNoisy:
		default:
			close(releaseNoisy)
		}
		_ = s.Shutdown(context.Background())
	}()

	// Flood noisy tenant with blocking tasks.
	for i := 0; i < 20; i++ {
		if err := s.TrySubmit("noisy", i); err != nil {
			t.Fatalf("TrySubmit noisy failed: %v", err)
		}
	}
	<-noisyStarted

	// Because MaxTenantInFlight is 1 and there are 4 workers, 3 workers remain free
	// for well-behaved tenant "quiet" even while "noisy" is blocked!
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for i := 1; i <= 10; i++ {
		res, err := s.Execute(ctx, "quiet", i)
		if err != nil || res != i*2 {
			t.Fatalf("quiet tenant starved or failed: (%d, %v)", res, err)
		}
	}

	close(releaseNoisy)
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	st := s.Stats()
	if st.Completed != 30 {
		t.Fatalf("expected 30 completed tasks, got %d", st.Completed)
	}
}

func TestOverflowStrategies(t *testing.T) {
	t.Run("Reject", func(t *testing.T) {
		gate := make(chan struct{})
		started := make(chan struct{})
		var dropped atomic.Int64

		s, err := fairscheduler.NewAsync(func(ctx context.Context, tenant string, item int) error {
			if item == 0 {
				close(started)
				<-gate
			}
			return nil
		},
			fairscheduler.WithWorkers[string, int, struct{}](1),
			fairscheduler.WithMaxQueuePerTenant[string, int, struct{}](2),
			fairscheduler.WithOverflowStrategy[string, int, struct{}](fairscheduler.OverflowReject),
			fairscheduler.WithOnDrop[string, int, struct{}](func(tenant string, item int, reason error) {
				dropped.Add(1)
			}),
		)
		if err != nil {
			t.Fatalf("NewAsync failed: %v", err)
		}
		defer func() {
			close(gate)
			_ = s.Shutdown(context.Background())
		}()

		_ = s.Submit(context.Background(), "t1", 0)
		<-started

		if err := s.Submit(context.Background(), "t1", 1); err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if err := s.Submit(context.Background(), "t1", 2); err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if err := s.Submit(context.Background(), "t1", 3); !errors.Is(err, fairscheduler.ErrQueueFull) {
			t.Fatalf("expected ErrQueueFull, got %v", err)
		}
		if dropped.Load() != 1 {
			t.Fatalf("expected 1 onDrop call, got %d", dropped.Load())
		}
	})

	t.Run("DropOldest", func(t *testing.T) {
		gate := make(chan struct{})
		started := make(chan struct{})

		s, err := fairscheduler.New(func(ctx context.Context, tenant string, item int) (int, error) {
			if item == 0 {
				close(started)
				<-gate
			}
			return item, nil
		},
			fairscheduler.WithWorkers[string, int, int](1),
			fairscheduler.WithMaxQueuePerTenant[string, int, int](2),
			fairscheduler.WithOverflowStrategy[string, int, int](fairscheduler.OverflowDropOldest),
		)
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		defer func() { _ = s.Shutdown(context.Background()) }()

		_ = s.Submit(context.Background(), "t1", 0)
		<-started

		evictedErrCh := make(chan error, 1)
		go func() {
			_, err := s.Execute(context.Background(), "t1", 1)
			evictedErrCh <- err
		}()
		// Wait until item 1 is queued.
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			if ts, ok := s.TenantStats("t1"); ok && ts.Pending == 1 {
				break
			}
			time.Sleep(time.Millisecond)
		}

		// Queue capacity is 2: enqueue item 2, then item 3 which evicts item 1.
		_ = s.Submit(context.Background(), "t1", 2)
		_ = s.Submit(context.Background(), "t1", 3)

		if err := <-evictedErrCh; !errors.Is(err, fairscheduler.ErrDropped) {
			t.Fatalf("expected ErrDropped for evicted Execute caller, got %v", err)
		}
		close(gate)
	})

	t.Run("Block_And_TrySubmit", func(t *testing.T) {
		gate := make(chan struct{})
		started := make(chan struct{})

		s, err := fairscheduler.NewAsync(func(ctx context.Context, tenant string, item int) error {
			if item == 0 {
				close(started)
				<-gate
			}
			return nil
		},
			fairscheduler.WithWorkers[string, int, struct{}](1),
			fairscheduler.WithMaxQueuePerTenant[string, int, struct{}](1),
			fairscheduler.WithOverflowStrategy[string, int, struct{}](fairscheduler.OverflowBlock),
		)
		if err != nil {
			t.Fatalf("NewAsync failed: %v", err)
		}

		_ = s.Submit(context.Background(), "t1", 0)
		<-started
		_ = s.Submit(context.Background(), "t1", 1) // fills queue capacity 1

		// TrySubmit must fail immediately even under OverflowBlock.
		if err := s.TrySubmit("t1", 2); !errors.Is(err, fairscheduler.ErrQueueFull) {
			t.Fatalf("expected ErrQueueFull from TrySubmit, got %v", err)
		}

		// Blocked Submit must respect context timeout.
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := s.Submit(ctx, "t1", 2); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}

		// Blocked Submit unblocks once worker drains queue.
		done := make(chan error, 1)
		go func() {
			done <- s.Submit(context.Background(), "t1", 2)
		}()
		time.Sleep(10 * time.Millisecond)
		close(gate)
		if err := <-done; err != nil {
			t.Fatalf("expected unblocked Submit to succeed, got %v", err)
		}
		_ = s.Shutdown(context.Background())
	})
}

func TestPanicRecovery_CancellationSkip_And_TenantLifecycle(t *testing.T) {
	gate := make(chan struct{})
	started := make(chan struct{})
	var executed atomic.Int64

	s, err := fairscheduler.New(func(ctx context.Context, tenant string, item int) (int, error) {
		if item == -1 {
			close(started)
			<-gate
			return 0, nil
		}
		if item == 999 {
			panic("unexpected nil deref")
		}
		executed.Add(1)
		return item, nil
	},
		fairscheduler.WithWorkers[string, int, int](1),
		fairscheduler.WithMaxQueuePerTenant[string, int, int](16),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	if err := s.SetTenantWeight("vip", 0); !errors.Is(err, fairscheduler.ErrInvalidWeight) {
		t.Fatalf("expected ErrInvalidWeight, got %v", err)
	}
	if err := s.SetTenantWeight("vip", 5); err != nil {
		t.Fatalf("SetTenantWeight failed: %v", err)
	}

	// Test pre-dispatch cancellation skip.
	_ = s.Submit(context.Background(), "blocker", -1)
	<-started

	ctx, cancel := context.WithCancel(context.Background())
	cancelErrCh := make(chan error, 1)
	go func() {
		_, err := s.Execute(ctx, "ephemeral", 123)
		cancelErrCh <- err
	}()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if ts, ok := s.TenantStats("ephemeral"); ok && ts.Pending == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-cancelErrCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	close(gate)

	// Panic recovery check.
	_, err = s.Execute(context.Background(), "vip", 999)
	var panicErr *fairscheduler.PanicError
	if !errors.As(err, &panicErr) {
		t.Fatalf("expected *PanicError, got %v", err)
	}
	if panicErr.Error() == "" {
		t.Fatal("expected non-empty PanicError.Error()")
	}

	// Scheduler remains healthy after panic.
	res, err := s.Execute(context.Background(), "vip", 7)
	if err != nil || res != 7 {
		t.Fatalf("expected (7, nil), got (%d, %v)", res, err)
	}

	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	st := s.Stats()
	if st.Skipped != 1 || st.Panics != 1 || st.Errors != 1 || !st.IsClosed {
		t.Fatalf("unexpected stats: %+v", st)
	}
	if executed.Load() != 1 {
		t.Fatalf("expected 1 non-cancelled non-panic execution, got %d", executed.Load())
	}
	// Ephemeral tenant should be garbage collected, while "vip" (custom weight) remains.
	if _, ok := s.TenantStats("ephemeral"); ok {
		t.Fatal("expected ephemeral tenant to be cleaned up")
	}
	if ts, ok := s.TenantStats("vip"); !ok || ts.Weight != 5 {
		t.Fatalf("expected vip tenant with weight 5, got (%+v, %v)", ts, ok)
	}
}

func TestShutdownNow_And_ClosedErrors(t *testing.T) {
	gate := make(chan struct{})
	started := make(chan struct{})

	s, err := fairscheduler.New(func(ctx context.Context, tenant string, item int) (int, error) {
		if item == 0 {
			close(started)
			<-ctx.Done()
			close(gate)
			return 0, ctx.Err()
		}
		return item, nil
	},
		fairscheduler.WithWorkers[string, int, int](1),
		fairscheduler.WithMaxQueuePerTenant[string, int, int](8),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	_ = s.Submit(context.Background(), "t1", 0)
	<-started

	waiterErr := make(chan error, 1)
	go func() {
		_, err := s.Execute(context.Background(), "t1", 1)
		waiterErr <- err
	}()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if ts, ok := s.TenantStats("t1"); ok && ts.Pending == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	s.ShutdownNow()
	<-gate

	if err := <-waiterErr; !errors.Is(err, fairscheduler.ErrDropped) {
		t.Fatalf("expected ErrDropped on ShutdownNow, got %v", err)
	}
	if err := s.Submit(context.Background(), "t1", 2); !errors.Is(err, fairscheduler.ErrSchedulerClosed) {
		t.Fatalf("expected ErrSchedulerClosed, got %v", err)
	}
	if err := s.SetTenantWeight("t1", 2); !errors.Is(err, fairscheduler.ErrSchedulerClosed) {
		t.Fatalf("expected ErrSchedulerClosed from SetTenantWeight, got %v", err)
	}
}

func TestHighConcurrency_StressRace(t *testing.T) {
	s, err := fairscheduler.New(func(ctx context.Context, tenant int, item int) (int, error) {
		return tenant*1000 + item, nil
	},
		fairscheduler.WithWorkers[int, int, int](8),
		fairscheduler.WithMaxQueuePerTenant[int, int, int](64),
		fairscheduler.WithMaxTenantInFlight[int, int, int](3),
		fairscheduler.WithBaseQuantum[int, int, int](2),
		fairscheduler.WithOverflowStrategy[int, int, int](fairscheduler.OverflowBlock),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	const producers = 16
	const perProducer = 100
	var wg sync.WaitGroup
	wg.Add(producers)

	for p := 0; p < producers; p++ {
		p := p
		go func() {
			defer wg.Done()
			tenant := p % 5
			for i := 0; i < perProducer; i++ {
				if i%4 == 0 {
					res, err := s.Execute(context.Background(), tenant, i)
					if err != nil || res != tenant*1000+i {
						t.Errorf("Execute(%d, %d) = (%d, %v)", tenant, i, res, err)
						return
					}
				} else {
					if err := s.Submit(context.Background(), tenant, i); err != nil {
						t.Errorf("Submit(%d, %d) = %v", tenant, i, err)
						return
					}
				}
			}
		}()
	}

	wg.Wait()
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	st := s.Stats()
	wantTotal := uint64(producers * perProducer)
	if st.Completed != wantTotal {
		t.Fatalf("expected %d completed, got %d", wantTotal, st.Completed)
	}
}
