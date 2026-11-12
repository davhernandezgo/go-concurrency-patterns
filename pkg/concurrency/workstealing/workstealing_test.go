package workstealing

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeque_LIFOPopAndFIFOSteal(t *testing.T) {
	d := NewDeque[int](8, 0)

	for i := 1; i <= 5; i++ {
		if !d.PushBottom(i) {
			t.Fatalf("PushBottom(%d) unexpectedly failed", i)
		}
	}
	if d.Len() != 5 {
		t.Fatalf("expected len 5, got %d", d.Len())
	}

	// Thieves steal from top in FIFO order (oldest first)
	for _, want := range []int{1, 2} {
		got, ok := d.StealTop()
		if !ok || got != want {
			t.Fatalf("StealTop() = (%d, %v), want (%d, true)", got, ok, want)
		}
	}

	// Owner pops from bottom in LIFO order (newest first)
	for _, want := range []int{5, 4, 3} {
		got, ok := d.PopBottom()
		if !ok || got != want {
			t.Fatalf("PopBottom() = (%d, %v), want (%d, true)", got, ok, want)
		}
	}

	if d.Len() != 0 {
		t.Fatalf("expected empty deque, got len %d", d.Len())
	}
	if _, ok := d.PopBottom(); ok {
		t.Fatal("expected PopBottom on empty deque to return false")
	}
	if _, ok := d.StealTop(); ok {
		t.Fatal("expected StealTop on empty deque to return false")
	}
}

func TestDeque_AutoGrowWithWrapAround(t *testing.T) {
	d := NewDeque[int](4, 0)
	if d.Cap() != 4 {
		t.Fatalf("expected initial cap 4, got %d", d.Cap())
	}

	// Push 4, steal 3 so head wraps near end, then push 3 more so tail wraps around
	for i := 0; i < 4; i++ {
		d.PushBottom(i)
	}
	for i := 0; i < 3; i++ {
		got, ok := d.StealTop()
		if !ok || got != i {
			t.Fatalf("StealTop() = (%d, %v), want (%d, true)", got, ok, i)
		}
	}

	// Now head=3, count=1 (value 3). Push 100 elements to trigger wrap-around grows.
	for i := 4; i < 104; i++ {
		if !d.PushBottom(i) {
			t.Fatalf("PushBottom(%d) failed", i)
		}
	}

	if d.Len() != 101 {
		t.Fatalf("expected len 101, got %d", d.Len())
	}
	if d.Cap() < 128 {
		t.Fatalf("expected cap >= 128 after growth, got %d", d.Cap())
	}

	// Drain via StealTop to validate exact FIFO preservation across wrap-around grow
	for want := 3; want < 104; want++ {
		got, ok := d.StealTop()
		if !ok || got != want {
			t.Fatalf("StealTop() = (%d, %v), want (%d, true)", got, ok, want)
		}
	}
}

func TestDeque_StealBatchAndBoundedCapacity(t *testing.T) {
	d := NewDeque[int](4, 8)
	pushed := d.PushBatch([]int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
	if pushed != 8 {
		t.Fatalf("expected 8 items pushed into bounded deque, got %d", pushed)
	}
	if d.PushBottom(99) {
		t.Fatal("expected PushBottom to fail when bounded capacity reached")
	}

	buf := make([]int, 16)
	stolen := d.StealBatch(buf, 32)
	if stolen != 4 {
		t.Fatalf("expected half-steal of 4 from 8 items, got %d", stolen)
	}
	for i, want := range []int{1, 2, 3, 4} {
		if buf[i] != want {
			t.Fatalf("stolen[%d] = %d, want %d", i, buf[i], want)
		}
	}

	// Remaining items: 5, 6, 7, 8. Steal with maxSteal=1
	stolen = d.StealBatch(buf, 1)
	if stolen != 1 || buf[0] != 5 {
		t.Fatalf("expected 1 stolen item (5), got count=%d val=%d", stolen, buf[0])
	}

	// Clear remaining
	cleared := d.Clear()
	if cleared != 3 || d.Len() != 0 {
		t.Fatalf("expected Clear to remove 3 items, removed=%d len=%d", cleared, d.Len())
	}
}

func TestScheduler_BasicSubmitWaitAndStats(t *testing.T) {
	sched := New(WithWorkers(4), WithInitialDequeCapacity(16))
	defer sched.Stop()

	const totalTasks = 200
	var counter atomic.Int64

	for i := 0; i < totalTasks; i++ {
		if err := sched.Submit(context.Background(), func(ctx context.Context) error {
			counter.Add(1)
			return nil
		}); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	sched.Wait()

	if counter.Load() != totalTasks {
		t.Fatalf("expected %d executed tasks, got %d", totalTasks, counter.Load())
	}

	stats := sched.Stats()
	if stats.Workers != 4 {
		t.Fatalf("expected 4 workers, got %d", stats.Workers)
	}
	if stats.TotalSubmitted != totalTasks || stats.TotalExecuted != totalTasks {
		t.Fatalf("stats mismatch: submitted=%d executed=%d", stats.TotalSubmitted, stats.TotalExecuted)
	}
	if stats.QueuedTasks != 0 || stats.ActiveTasks != 0 {
		t.Fatalf("expected idle queue after Wait, queued=%d active=%d", stats.QueuedTasks, stats.ActiveTasks)
	}
}

func TestScheduler_WorkStealingSkewedLoad(t *testing.T) {
	const workers = 4
	const totalTasks = 200

	sched := New(WithWorkers(workers), WithMaxStealBatch(16))
	defer sched.Stop()

	var executed atomic.Int64
	tasks := make([]Task, totalTasks)
	for i := 0; i < totalTasks; i++ {
		tasks[i] = func(ctx context.Context) error {
			time.Sleep(250 * time.Microsecond)
			executed.Add(1)
			return nil
		}
	}

	// Submit entire workload exclusively onto worker 0 to force severe queue skew
	pushed, err := sched.SubmitBatchTo(0, context.Background(), tasks)
	if err != nil || pushed != totalTasks {
		t.Fatalf("SubmitBatchTo failed: pushed=%d err=%v", pushed, err)
	}

	sched.Wait()

	if executed.Load() != totalTasks {
		t.Fatalf("expected %d tasks executed, got %d", totalTasks, executed.Load())
	}

	stats := sched.Stats()
	if stats.TotalStolen == 0 || stats.TotalStealOps == 0 {
		t.Fatalf("expected idle peer workers to steal from worker 0, got stolen=%d ops=%d",
			stats.TotalStolen, stats.TotalStealOps)
	}

	activeWorkers := 0
	for _, count := range stats.WorkerExecuted {
		if count > 0 {
			activeWorkers++
		}
	}
	if activeWorkers < 2 {
		t.Fatalf("expected work stealing to distribute tasks across multiple workers, distribution=%v",
			stats.WorkerExecuted)
	}
}

func TestScheduler_RecursiveForkJoinSpawn(t *testing.T) {
	sched := New(WithWorkers(4))
	defer sched.Stop()

	// Spawn outside a worker context must fail explicitly
	if err := Spawn(context.Background(), func(ctx context.Context) error { return nil }); !errors.Is(err, ErrNoSchedulerInContext) {
		t.Fatalf("expected ErrNoSchedulerInContext, got %v", err)
	}

	// Depth-6 binary tree: 2^7 - 1 = 127 total nodes
	const maxDepth = 6
	var nodeCount atomic.Int64

	var spawnTree func(depth int) Task
	spawnTree = func(depth int) Task {
		return func(ctx context.Context) error {
			nodeCount.Add(1)
			if depth >= maxDepth {
				return nil
			}
			// Spawn left via package Spawn() and right via sched.Submit(ctx, ...)
			if err := Spawn(ctx, spawnTree(depth+1)); err != nil {
				return err
			}
			if err := sched.Submit(ctx, spawnTree(depth+1)); err != nil {
				return err
			}
			return nil
		}
	}

	if err := sched.Submit(context.Background(), spawnTree(0)); err != nil {
		t.Fatalf("root Submit failed: %v", err)
	}

	sched.Wait()

	const expectedNodes = 127
	if nodeCount.Load() != expectedNodes {
		t.Fatalf("expected %d recursive tree nodes, got %d", expectedNodes, nodeCount.Load())
	}
	if stats := sched.Stats(); stats.TotalExecuted != expectedNodes {
		t.Fatalf("expected TotalExecuted=%d, got %d", expectedNodes, stats.TotalExecuted)
	}
}

func TestScheduler_SubmitAsyncAndTypedHandles(t *testing.T) {
	sched := New(WithWorkers(4))
	defer sched.Stop()

	ctx := context.Background()

	// 1. Success result
	h1, err := SubmitAsync(sched, ctx, func(ctx context.Context) (string, error) {
		time.Sleep(10 * time.Millisecond)
		return "work-stealing-ok", nil
	})
	if err != nil {
		t.Fatalf("SubmitAsync failed: %v", err)
	}
	val, err := h1.Get(ctx)
	if err != nil || val != "work-stealing-ok" {
		t.Fatalf("h1.Get() = (%q, %v), want (%q, nil)", val, err, "work-stealing-ok")
	}

	// 2. Task returning error
	wantErr := errors.New("upstream failure")
	h2, err := SubmitAsync(sched, ctx, func(ctx context.Context) (int, error) {
		return 0, wantErr
	})
	if err != nil {
		t.Fatalf("SubmitAsync failed: %v", err)
	}
	if _, err := h2.Get(nil); !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}

	// 3. Get timeout while task is still running
	h3, err := SubmitAsync(sched, ctx, func(ctx context.Context) (int, error) {
		time.Sleep(80 * time.Millisecond)
		return 42, nil
	})
	if err != nil {
		t.Fatalf("SubmitAsync failed: %v", err)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if _, err := h3.Get(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	// Eventually settles cleanly
	<-h3.Done()
	if res, err := h3.Get(ctx); err != nil || res != 42 {
		t.Fatalf("expected (42, nil) after Done, got (%d, %v)", res, err)
	}

	// 4. Panic inside SubmitAsync settles handle with error instead of deadlocking
	h4, err := SubmitAsync(sched, ctx, func(ctx context.Context) (int, error) {
		panic("boom")
	})
	if err != nil {
		t.Fatalf("SubmitAsync failed: %v", err)
	}
	if _, err := h4.Get(ctx); err == nil {
		t.Fatal("expected error when SubmitAsync task panics")
	}
}

func TestScheduler_ParallelMapAndForEach(t *testing.T) {
	sched := New(WithWorkers(4))
	defer sched.Stop()

	ctx := context.Background()

	// Empty input fast-path
	emptyOut, err := ParallelMap(sched, ctx, []int{}, func(ctx context.Context, v int) (int, error) {
		return v * 2, nil
	})
	if err != nil || len(emptyOut) != 0 {
		t.Fatalf("expected empty slice, got (%v, %v)", emptyOut, err)
	}

	// Large ordered mapping
	inputs := make([]int, 300)
	for i := range inputs {
		inputs[i] = i + 1
	}
	squares, err := ParallelMap(sched, ctx, inputs, func(ctx context.Context, v int) (int, error) {
		return v * v, nil
	})
	if err != nil {
		t.Fatalf("ParallelMap failed: %v", err)
	}
	for i, got := range squares {
		want := (i + 1) * (i + 1)
		if got != want {
			t.Fatalf("squares[%d] = %d, want %d", i, got, want)
		}
	}

	// Fail-fast cancellation on error
	sentinelErr := errors.New("bad element")
	var cancelledSiblings atomic.Int64
	var seen atomic.Int64
	_, err = ParallelMap(sched, ctx, inputs[:32], func(taskCtx context.Context, v int) (int, error) {
		if seen.Add(1) == 2 {
			return 0, sentinelErr
		}
		select {
		case <-time.After(200 * time.Millisecond):
			return v, nil
		case <-taskCtx.Done():
			cancelledSiblings.Add(1)
			return 0, taskCtx.Err()
		}
	})
	if !errors.Is(err, sentinelErr) {
		t.Fatalf("expected sentinelErr, got %v", err)
	}
	if cancelledSiblings.Load() == 0 {
		t.Fatal("expected sibling tasks to observe context cancellation on fail-fast")
	}

	// ParallelForEach success, error, & panic recovery
	var sum atomic.Int64
	if err := ParallelForEach(sched, ctx, []int{10, 20, 30}, func(ctx context.Context, v int) error {
		sum.Add(int64(v))
		return nil
	}); err != nil || sum.Load() != 60 {
		t.Fatalf("ParallelForEach = (%d, %v), want (60, nil)", sum.Load(), err)
	}
	if err := ParallelForEach(sched, ctx, []int{1, 2}, func(ctx context.Context, v int) error {
		return sentinelErr
	}); !errors.Is(err, sentinelErr) {
		t.Fatalf("expected sentinelErr from ParallelForEach, got %v", err)
	}

	_, panicErr := ParallelMap(sched, ctx, []int{1, 2}, func(ctx context.Context, v int) (int, error) {
		if v == 2 {
			panic("unexpected map panic")
		}
		return v, nil
	})
	if panicErr == nil {
		t.Fatal("expected error from panicked ParallelMap item")
	}
}

func TestScheduler_ContextPropagationAndCancellation(t *testing.T) {
	sched := New(WithWorkers(2))
	defer sched.Stop()

	type ctxKey string
	const traceKey ctxKey = "trace-id"

	// 1. Value-carrying context with no Done()
	valCtx := context.WithValue(context.Background(), traceKey, "req-xyz")
	var observedVal atomic.Value
	if err := sched.Submit(valCtx, func(ctx context.Context) error {
		if v, ok := ctx.Value(traceKey).(string); ok {
			observedVal.Store(v)
		}
		return nil
	}); err != nil {
		t.Fatalf("Submit failed: %v", err)
	}
	sched.Wait()
	if observedVal.Load() != "req-xyz" {
		t.Fatalf("expected context value req-xyz, got %v", observedVal.Load())
	}

	// 2. Parent spawns child task with cancellable caller context; parent returns early
	// without cancelling the child's caller context.
	callerCtx, cancelCaller := context.WithCancel(context.Background())
	childStarted := make(chan struct{})
	childCancelled := make(chan struct{})

	if err := sched.Submit(callerCtx, func(parentCtx context.Context) error {
		return Spawn(parentCtx, func(childCtx context.Context) error {
			close(childStarted)
			<-childCtx.Done()
			close(childCancelled)
			return childCtx.Err()
		})
	}); err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	<-childStarted
	// Ensure child did NOT spuriously cancel when parent exited
	select {
	case <-childCancelled:
		t.Fatal("child task was cancelled prematurely when parent task finished")
	case <-time.After(25 * time.Millisecond):
	}

	// Now cancel callerCtx and verify child receives cancellation
	cancelCaller()
	select {
	case <-childCancelled:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("child task did not observe callerCtx cancellation")
	}
	sched.Wait()

	// 3. Submit with already-cancelled context fails immediately
	if err := sched.Submit(callerCtx, func(ctx context.Context) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// 4. WaitContext timeout vs success
	if err := sched.Submit(context.Background(), func(ctx context.Context) error {
		time.Sleep(60 * time.Millisecond)
		return nil
	}); err != nil {
		t.Fatalf("Submit failed: %v", err)
	}
	waitShort, cancelWait := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancelWait()
	if err := sched.WaitContext(waitShort); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected WaitContext DeadlineExceeded, got %v", err)
	}
	if err := sched.WaitContext(context.Background()); err != nil {
		t.Fatalf("expected WaitContext to succeed, got %v", err)
	}
}

func TestScheduler_PanicRecoveryAndErrorHooks(t *testing.T) {
	var panics atomic.Int64
	var errs atomic.Int64

	sched := New(
		WithWorkers(2),
		WithPanicHandler(func(r any) { panics.Add(1) }),
		WithErrorHandler(func(err error) { errs.Add(1) }),
	)
	defer sched.Stop()

	if err := sched.Submit(context.Background(), func(ctx context.Context) error {
		panic("kaboom")
	}); err != nil {
		t.Fatalf("Submit failed: %v", err)
	}
	if err := sched.Submit(context.Background(), func(ctx context.Context) error {
		return errors.New("normal error")
	}); err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	// Worker remains healthy and processes subsequent tasks
	var okRan atomic.Bool
	if err := sched.Submit(context.Background(), func(ctx context.Context) error {
		okRan.Store(true)
		return nil
	}); err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	sched.Wait()

	if !okRan.Load() {
		t.Fatal("expected worker to remain operational after panic")
	}
	stats := sched.Stats()
	if stats.TotalPanics != 1 || stats.TotalErrors != 2 {
		t.Fatalf("expected 1 panic and 2 errors, got panics=%d errors=%d", stats.TotalPanics, stats.TotalErrors)
	}
	if panics.Load() != 1 || errs.Load() != 2 {
		t.Fatalf("expected hooks panics=1 errs=2, got panics=%d errs=%d", panics.Load(), errs.Load())
	}
}

func TestScheduler_BoundedBackpressureAndSpillover(t *testing.T) {
	sched := New(
		WithWorkers(2),
		WithInitialDequeCapacity(2),
		WithMaxDequeCapacity(2),
	)
	defer sched.Stop()

	gate := make(chan struct{})
	started := make(chan struct{}, 2)

	// Occupy both workers
	for i := 0; i < 2; i++ {
		if err := sched.SubmitTo(i, context.Background(), func(ctx context.Context) error {
			started <- struct{}{}
			<-gate
			return nil
		}); err != nil {
			t.Fatalf("SubmitTo(%d) failed: %v", i, err)
		}
	}
	<-started
	<-started

	// Fill worker 0's bounded deque (cap 2) via SubmitTo
	for i := 0; i < 2; i++ {
		if err := sched.SubmitTo(0, context.Background(), func(ctx context.Context) error { return nil }); err != nil {
			t.Fatalf("expected SubmitTo(0) slot %d to succeed, got %v", i, err)
		}
	}
	// Third SubmitTo(0) must reject with ErrQueueFull
	if err := sched.SubmitTo(0, context.Background(), func(ctx context.Context) error { return nil }); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull on saturated worker 0, got %v", err)
	}

	// Generic Submit should spill over to worker 1 (2 slots available)
	for i := 0; i < 2; i++ {
		if err := sched.Submit(context.Background(), func(ctx context.Context) error { return nil }); err != nil {
			t.Fatalf("expected Submit spillover %d to succeed, got %v", i, err)
		}
	}
	// Now both worker deques are completely saturated -> ErrQueueFull
	if err := sched.Submit(context.Background(), func(ctx context.Context) error { return nil }); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull when all deques saturated, got %v", err)
	}

	close(gate)
	sched.Wait()
}

func TestScheduler_GracefulStopAndStopNow(t *testing.T) {
	// 1. Graceful Stop drains pending tasks before exiting
	sched1 := New(WithWorkers(3))
	var completed atomic.Int64
	for i := 0; i < 50; i++ {
		if err := sched1.Submit(context.Background(), func(ctx context.Context) error {
			time.Sleep(time.Millisecond)
			completed.Add(1)
			return nil
		}); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	// Concurrent Stop calls should be idempotent and block until drain finishes
	var stopWG sync.WaitGroup
	for i := 0; i < 3; i++ {
		stopWG.Add(1)
		go func() {
			defer stopWG.Done()
			sched1.Stop()
		}()
	}
	stopWG.Wait()

	if completed.Load() != 50 {
		t.Fatalf("expected all 50 tasks drained on Stop, got %d", completed.Load())
	}
	if err := sched1.Submit(context.Background(), func(ctx context.Context) error { return nil }); !errors.Is(err, ErrSchedulerStopped) {
		t.Fatalf("expected ErrSchedulerStopped after Stop, got %v", err)
	}

	// 2. StopNow cancels active tasks and aborts queued SubmitAsync/ParallelMap cleanly
	sched2 := New(WithWorkers(2))
	inFlightStarted := make(chan struct{}, 2)
	for i := 0; i < 2; i++ {
		_ = sched2.Submit(context.Background(), func(ctx context.Context) error {
			inFlightStarted <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		})
	}
	<-inFlightStarted
	<-inFlightStarted

	// Queue an async task that won't start before StopNow
	h, err := SubmitAsync(sched2, context.Background(), func(ctx context.Context) (int, error) {
		return 1, nil
	})
	if err != nil {
		t.Fatalf("SubmitAsync failed: %v", err)
	}

	// Also test ParallelMap aborted by StopNow
	mapDone := make(chan error, 1)
	go func() {
		_, mErr := ParallelMap(sched2, context.Background(), []int{1, 2, 3, 4}, func(ctx context.Context, v int) (int, error) {
			<-ctx.Done()
			return 0, ctx.Err()
		})
		mapDone <- mErr
	}()
	time.Sleep(10 * time.Millisecond)

	sched2.StopNow()

	if _, gErr := h.Get(context.Background()); !errors.Is(gErr, ErrSchedulerStopped) {
		t.Fatalf("expected ErrSchedulerStopped from aborted SubmitAsync, got %v", gErr)
	}
	select {
	case mErr := <-mapDone:
		if mErr == nil {
			t.Fatal("expected error from aborted ParallelMap")
		}
	case <-time.After(time.Second):
		t.Fatal("ParallelMap hung after StopNow")
	}
}

func TestScheduler_ValidationAndSingleWorker(t *testing.T) {
	sched := New(WithWorkers(1), WithMaxStealBatch(0), WithInitialDequeCapacity(0))
	defer sched.Stop()

	if err := sched.Submit(context.Background(), nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("expected ErrNilTask, got %v", err)
	}
	if err := sched.SubmitTo(-1, context.Background(), func(ctx context.Context) error { return nil }); !errors.Is(err, ErrInvalidWorkerID) {
		t.Fatalf("expected ErrInvalidWorkerID, got %v", err)
	}
	if err := sched.SubmitTo(1, context.Background(), func(ctx context.Context) error { return nil }); !errors.Is(err, ErrInvalidWorkerID) {
		t.Fatalf("expected ErrInvalidWorkerID, got %v", err)
	}
	if _, err := sched.SubmitBatchTo(0, context.Background(), nil); err != nil {
		t.Fatalf("empty batch should return nil, got %v", err)
	}
	if _, err := sched.SubmitBatchTo(0, context.Background(), []Task{nil}); !errors.Is(err, ErrNilTask) {
		t.Fatalf("expected ErrNilTask in batch, got %v", err)
	}
	if _, err := SubmitAsync[int](nil, context.Background(), func(ctx context.Context) (int, error) { return 0, nil }); !errors.Is(err, ErrSchedulerStopped) {
		t.Fatalf("expected ErrSchedulerStopped on nil scheduler, got %v", err)
	}
	if _, err := ParallelMap[int, int](sched, context.Background(), []int{1}, nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("expected ErrNilTask on nil ParallelMap fn, got %v", err)
	}
	if err := ParallelForEach[int](nil, context.Background(), []int{1}, nil); !errors.Is(err, ErrSchedulerStopped) {
		t.Fatalf("expected ErrSchedulerStopped on nil scheduler, got %v", err)
	}

	var ran atomic.Bool
	if err := sched.Submit(nil, func(ctx context.Context) error {
		ran.Store(true)
		return nil
	}); err != nil {
		t.Fatalf("Submit(nil ctx) failed: %v", err)
	}
	sched.Wait()
	if !ran.Load() {
		t.Fatal("single worker failed to execute task")
	}
}

func TestScheduler_ConcurrentStressRace(t *testing.T) {
	sched := New(WithWorkers(8), WithMaxStealBatch(16))
	defer sched.Stop()

	const producers = 8
	const tasksPerProducer = 250

	var totalExecuted atomic.Int64
	var prodWG sync.WaitGroup

	for p := 0; p < producers; p++ {
		prodWG.Add(1)
		go func(pid int) {
			defer prodWG.Done()
			for i := 0; i < tasksPerProducer; i++ {
				err := sched.Submit(context.Background(), func(ctx context.Context) error {
					totalExecuted.Add(1)
					// Periodically spawn a child subtask into local deque
					if totalExecuted.Load()%5 == 0 {
						return Spawn(ctx, func(subCtx context.Context) error {
							totalExecuted.Add(1)
							return nil
						})
					}
					return nil
				})
				if err != nil {
					t.Errorf("producer %d submit failed: %v", pid, err)
				}
			}
			_ = sched.Stats()
		}(p)
	}

	prodWG.Wait()
	sched.Wait()

	stats := sched.Stats()
	if uint64(totalExecuted.Load()) != stats.TotalExecuted {
		t.Fatalf("mismatch executed=%d vs stats.TotalExecuted=%d", totalExecuted.Load(), stats.TotalExecuted)
	}
	if stats.QueuedTasks != 0 || stats.ActiveTasks != 0 {
		t.Fatalf("expected empty scheduler after stress test, queued=%d active=%d", stats.QueuedTasks, stats.ActiveTasks)
	}
}

func TestScheduler_EdgeBranchesAndCoverage(t *testing.T) {
	// Deque tiny bounded capacity & empty batch branches
	tiny := NewDeque[int](64, 2)
	if tiny.Cap() < 4 {
		t.Fatalf("expected min cap 4, got %d", tiny.Cap())
	}
	if tiny.PushBatch(nil) != 0 {
		t.Fatal("expected 0 pushed for empty batch")
	}
	if tiny.StealBatch(nil, 4) != 0 || tiny.StealBatch(make([]int, 2), 4) != 0 {
		t.Fatal("expected 0 stolen from empty deque or nil dst")
	}
	if tiny.PushBatch([]int{1, 2, 3}) != 2 {
		t.Fatal("expected bounded push capped at 2")
	}
	if tiny.PushBatch([]int{4}) != 0 {
		t.Fatal("expected 0 pushed when bounded deque already full")
	}
	drained := tiny.DrainAll()
	if len(drained) != 2 || tiny.DrainAll() != nil {
		t.Fatalf("unexpected DrainAll result: %v", drained)
	}

	// Scheduler Deadline() propagation and WaitContext(nil / cancelled)
	sched := New(WithWorkers(2), WithMaxDequeCapacity(2))
	defer sched.Stop()

	deadCtx, cancelDead := context.WithTimeout(context.Background(), time.Second)
	defer cancelDead()
	var hasDeadline atomic.Bool
	_ = sched.Submit(deadCtx, func(ctx context.Context) error {
		_, ok := ctx.Deadline()
		hasDeadline.Store(ok)
		return nil
	})
	if err := sched.WaitContext(nil); err != nil {
		t.Fatalf("WaitContext(nil) failed: %v", err)
	}
	if !hasDeadline.Load() {
		t.Fatal("expected task context to expose parent Deadline()")
	}

	cancelledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()

	// SubmitTo & SubmitBatchTo cancelled context, bounded overflow, and Spawn error paths
	if err := sched.SubmitTo(0, cancelledCtx, func(ctx context.Context) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from SubmitTo, got %v", err)
	}
	if _, err := sched.SubmitBatchTo(0, cancelledCtx, []Task{func(ctx context.Context) error { return nil }}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from SubmitBatchTo, got %v", err)
	}
	if _, err := sched.SubmitBatchTo(-1, context.Background(), nil); !errors.Is(err, ErrInvalidWorkerID) {
		t.Fatalf("expected ErrInvalidWorkerID, got %v", err)
	}
	if err := Spawn(nil, func(ctx context.Context) error { return nil }); !errors.Is(err, ErrNoSchedulerInContext) {
		t.Fatalf("expected ErrNoSchedulerInContext for nil ctx, got %v", err)
	}
	if err := Spawn(context.Background(), nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("expected ErrNilTask for Spawn(nil), got %v", err)
	}

	// SubmitBatchTo partial acceptance when bounded capacity exceeded
	gate := make(chan struct{})
	started := make(chan struct{}, 2)
	for i := 0; i < 2; i++ {
		_ = sched.SubmitTo(i, context.Background(), func(ctx context.Context) error {
			started <- struct{}{}
			<-gate
			return nil
		})
	}
	<-started
	<-started

	batch := make([]Task, 5)
	for i := range batch {
		batch[i] = func(ctx context.Context) error { return nil }
	}
	pushed, err := sched.SubmitBatchTo(0, context.Background(), batch)
	if pushed != 2 || !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected partial batch (2, ErrQueueFull), got (%d, %v)", pushed, err)
	}

	// WaitContext with already cancelled ctx while tasks are running
	if err := sched.WaitContext(cancelledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from WaitContext, got %v", err)
	}
	close(gate)
	sched.Wait()

	// Stopped scheduler errors across all entrypoints
	sched.Stop()
	if err := sched.SubmitTo(0, context.Background(), func(ctx context.Context) error { return nil }); !errors.Is(err, ErrSchedulerStopped) {
		t.Fatalf("expected ErrSchedulerStopped from SubmitTo, got %v", err)
	}
	if _, err := sched.SubmitBatchTo(0, context.Background(), batch[:1]); !errors.Is(err, ErrSchedulerStopped) {
		t.Fatalf("expected ErrSchedulerStopped from SubmitBatchTo, got %v", err)
	}
	if _, err := SubmitAsync(sched, context.Background(), func(ctx context.Context) (int, error) { return 1, nil }); !errors.Is(err, ErrSchedulerStopped) {
		t.Fatalf("expected ErrSchedulerStopped from SubmitAsync, got %v", err)
	}
	if _, err := ParallelMap(sched, cancelledCtx, []int{1}, func(ctx context.Context, v int) (int, error) { return v, nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from ParallelMap, got %v", err)
	}
	if err := ParallelForEach(sched, context.Background(), []int{1}, nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("expected ErrNilTask from ParallelForEach, got %v", err)
	}
}
