package timingwheel_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/timingwheel"
)

func TestTimingWheel_SingleShot(t *testing.T) {
	t.Parallel()

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	var executed atomic.Bool
	start := time.Now()

	timer, err := tw.Schedule(30*time.Millisecond, func(ctx context.Context) {
		executed.Store(true)
	})
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}

	select {
	case <-timer.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timer timed out")
	}

	elapsed := time.Since(start)
	if !executed.Load() {
		t.Fatal("task was not executed")
	}
	if elapsed < 25*time.Millisecond {
		t.Fatalf("timer fired too early: %v", elapsed)
	}
	if timer.State() != timingwheel.StateFired {
		t.Fatalf("expected state FIRED, got %v", timer.State())
	}
}

func TestTimingWheel_Stop(t *testing.T) {
	t.Parallel()

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	var executed atomic.Bool
	timer, err := tw.Schedule(60*time.Millisecond, func(ctx context.Context) {
		executed.Store(true)
	})
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}

	time.Sleep(10 * time.Millisecond)

	stopped := timer.Stop()
	if !stopped {
		t.Fatal("expected Stop() to return true for armed timer")
	}

	secondStop := timer.Stop()
	if secondStop {
		t.Fatal("expected second Stop() to return false")
	}

	select {
	case <-timer.Done():
	case <-time.After(100 * time.Millisecond):
		t.Fatal("timer.Done() was not closed after Stop()")
	}

	time.Sleep(70 * time.Millisecond)
	if executed.Load() {
		t.Fatal("task must NOT run after Stop()")
	}
	if timer.State() != timingwheel.StateCancelled {
		t.Fatalf("expected state CANCELLED, got %v", timer.State())
	}
}

func TestTimingWheel_Reset_Active(t *testing.T) {
	t.Parallel()

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	var executed atomic.Bool
	start := time.Now()

	timer, err := tw.Schedule(200*time.Millisecond, func(ctx context.Context) {
		executed.Store(true)
	})
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}

	time.Sleep(15 * time.Millisecond)

	wasActive := timer.Reset(25 * time.Millisecond)
	if !wasActive {
		t.Fatal("expected Reset() to return true for active timer")
	}

	select {
	case <-timer.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("reset timer timed out")
	}

	elapsed := time.Since(start)
	if !executed.Load() {
		t.Fatal("task was not executed after reset")
	}
	// Total elapsed should be around 15ms + 25ms = 40ms, well below 200ms
	if elapsed >= 150*time.Millisecond {
		t.Fatalf("timer ran at original 200ms schedule instead of reset 25ms: %v", elapsed)
	}
}

func TestTimingWheel_Reset_Expired(t *testing.T) {
	t.Parallel()

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	var count atomic.Int32
	timer, err := tw.Schedule(20*time.Millisecond, func(ctx context.Context) {
		count.Add(1)
	})
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}

	<-timer.Done()
	if count.Load() != 1 {
		t.Fatalf("expected count 1, got %d", count.Load())
	}

	// Reset already fired timer
	wasActive := timer.Reset(25 * time.Millisecond)
	if wasActive {
		t.Fatal("expected Reset() to return false for already fired timer")
	}

	select {
	case <-timer.Done():
	case <-time.After(300 * time.Millisecond):
		t.Fatal("re-armed timer timed out")
	}

	if count.Load() != 2 {
		t.Fatalf("expected count 2 after re-arming, got %d", count.Load())
	}
}

func TestTimingWheel_Periodic(t *testing.T) {
	t.Parallel()

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	var count atomic.Int32
	var wg sync.WaitGroup
	wg.Add(4)

	timer, err := tw.SchedulePeriodic(15*time.Millisecond, func(ctx context.Context) {
		val := count.Add(1)
		if val <= 4 {
			wg.Done()
		}
	})
	if err != nil {
		t.Fatalf("SchedulePeriodic failed: %v", err)
	}

	wg.Wait()
	timer.Stop()

	snapshot := count.Load()
	if snapshot < 4 {
		t.Fatalf("expected at least 4 periodic ticks, got %d", snapshot)
	}

	time.Sleep(50 * time.Millisecond)
	if count.Load() > snapshot+1 {
		t.Fatalf("periodic timer continued firing after Stop: %d > %d", count.Load(), snapshot)
	}
}

func TestTimingWheel_ContextCancellation(t *testing.T) {
	t.Parallel()

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	ctx, cancel := context.WithCancel(context.Background())
	var executed atomic.Bool

	timer, err := tw.ScheduleWithContext(ctx, 100*time.Millisecond, func(ctx context.Context) {
		executed.Store(true)
	})
	if err != nil {
		t.Fatalf("ScheduleWithContext failed: %v", err)
	}

	time.Sleep(10 * time.Millisecond)
	cancel() // Cancel context prematurely

	select {
	case <-timer.Done():
	case <-time.After(150 * time.Millisecond):
		t.Fatal("timer.Done() was not closed after context cancel")
	}

	time.Sleep(120 * time.Millisecond)
	if executed.Load() {
		t.Fatal("task must NOT run after context cancellation")
	}
	if timer.State() != timingwheel.StateCancelled {
		t.Fatalf("expected state CANCELLED, got %v", timer.State())
	}
}

func TestTimingWheel_AfterChannel(t *testing.T) {
	t.Parallel()

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	start := time.Now()
	ch := tw.After(30 * time.Millisecond)

	select {
	case firedAt := <-ch:
		if firedAt.Before(start) {
			t.Fatal("firedAt timestamp before start")
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("tw.After channel timed out")
	}
}

func TestTimingWheel_MultiRound(t *testing.T) {
	t.Parallel()

	// WheelSize 8, Tick 5ms -> Total wheel span is 40ms.
	// Scheduling a delay of 120ms requires 3 full circular rounds of the wheel!
	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(8),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	var executed atomic.Bool
	start := time.Now()

	timer, err := tw.Schedule(120*time.Millisecond, func(ctx context.Context) {
		executed.Store(true)
	})
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}

	select {
	case <-timer.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("multi-round timer timed out")
	}

	elapsed := time.Since(start)
	if !executed.Load() {
		t.Fatal("multi-round task did not execute")
	}
	if elapsed < 110*time.Millisecond {
		t.Fatalf("multi-round timer fired too early on round 0/1: %v", elapsed)
	}
}

func TestTimingWheel_ConcurrentHighThroughput(t *testing.T) {
	t.Parallel()

	tw, err := timingwheel.New(
		timingwheel.WithTick(2*time.Millisecond),
		timingwheel.WithWheelSize(128),
		timingwheel.WithWorkers(8),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	const goroutines = 20
	const opsPerGoroutine = 100
	var wg sync.WaitGroup
	var completedCount atomic.Int64

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < opsPerGoroutine; i++ {
				if i%2 == 0 {
					// Schedule and let fire
					timer, err := tw.Schedule(5*time.Millisecond, func(ctx context.Context) {
						completedCount.Add(1)
					})
					if err == nil {
						<-timer.Done()
					}
				} else {
					// Schedule and immediately stop
					timer, err := tw.Schedule(50*time.Millisecond, func(ctx context.Context) {
						completedCount.Add(1)
					})
					if err == nil {
						timer.Stop()
					}
				}
			}
		}(g)
	}

	wg.Wait()

	stats := tw.Stats()
	if stats.TotalScheduled != int64(goroutines*opsPerGoroutine) {
		t.Fatalf("expected %d scheduled, got %d", goroutines*opsPerGoroutine, stats.TotalScheduled)
	}
}

func TestTimingWheel_PanicRecovery(t *testing.T) {
	t.Parallel()

	var recovered atomic.Bool
	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
		timingwheel.WithPanicHandler(func(r any) {
			recovered.Store(true)
		}),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	timer, err := tw.Schedule(15*time.Millisecond, func(ctx context.Context) {
		panic("intentional simulated task panic")
	})
	if err != nil {
		t.Fatalf("Schedule failed: %v", err)
	}

	select {
	case <-timer.Done():
	case <-time.After(300 * time.Millisecond):
		t.Fatal("timer timed out after panic")
	}

	time.Sleep(20 * time.Millisecond)
	if !recovered.Load() {
		t.Fatal("panic was not caught by custom panic handler")
	}

	// Verify wheel is still operational after task panic
	var normalFired atomic.Bool
	t2, err := tw.Schedule(15*time.Millisecond, func(ctx context.Context) {
		normalFired.Store(true)
	})
	if err != nil {
		t.Fatalf("Schedule failed after panic: %v", err)
	}
	<-t2.Done()
	if !normalFired.Load() {
		t.Fatal("subsequent task failed to fire after panic recovery")
	}
}

func TestTimingWheel_Generics(t *testing.T) {
	t.Parallel()

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	// Test DelayedChan
	ch := timingwheel.DelayedChan(tw, 20*time.Millisecond, "payload-ready")
	select {
	case val := <-ch:
		if val != "payload-ready" {
			t.Fatalf("unexpected value from DelayedChan: %v", val)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("DelayedChan timed out")
	}

	// Test ScheduleTask
	type OrderPayload struct {
		ID    string
		Total float64
	}

	var received OrderPayload
	timer, err := timingwheel.ScheduleTask(tw, 20*time.Millisecond, OrderPayload{ID: "ORD-99", Total: 199.95}, func(ctx context.Context, p OrderPayload) {
		received = p
	})
	if err != nil {
		t.Fatalf("ScheduleTask failed: %v", err)
	}
	<-timer.Done()

	if received.ID != "ORD-99" || received.Total != 199.95 {
		t.Fatalf("unexpected received payload: %+v", received)
	}
}

func TestTimingWheel_ShutdownAndValidation(t *testing.T) {
	t.Parallel()

	// Validation
	_, err := timingwheel.New(timingwheel.WithTick(-1))
	if err == nil {
		t.Fatal("expected error with negative tick")
	}
	_, err = timingwheel.New(timingwheel.WithWheelSize(1))
	if err == nil {
		t.Fatal("expected error with wheel size < 2")
	}

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
	)
	if err != nil {
		t.Fatalf("unexpected New() error: %v", err)
	}

	// Schedule timer for later
	t1, _ := tw.Schedule(200*time.Millisecond, func(ctx context.Context) {})

	// Stop wheel
	if err := tw.Stop(); err != nil {
		t.Fatalf("tw.Stop failed: %v", err)
	}

	// t1 should be cancelled
	select {
	case <-t1.Done():
	case <-time.After(100 * time.Millisecond):
		t.Fatal("pending timer was not cancelled on tw.Stop()")
	}

	// Scheduling on stopped wheel should return ErrWheelStopped
	_, err = tw.Schedule(10*time.Millisecond, func(ctx context.Context) {})
	if err != timingwheel.ErrWheelStopped {
		t.Fatalf("expected ErrWheelStopped, got %v", err)
	}
}

func TestTimingWheel_CoverageBonus(t *testing.T) {
	t.Parallel()

	// State strings
	if timingwheel.StateArmed.String() != "ARMED" {
		t.Fatalf("unexpected string: %v", timingwheel.StateArmed.String())
	}
	if timingwheel.StateFired.String() != "FIRED" {
		t.Fatalf("unexpected string: %v", timingwheel.StateFired.String())
	}
	if timingwheel.StateCancelled.String() != "CANCELLED" {
		t.Fatalf("unexpected string: %v", timingwheel.StateCancelled.String())
	}
	if timingwheel.TimerState(99).String() != "UNKNOWN" {
		t.Fatalf("unexpected string: %v", timingwheel.TimerState(99).String())
	}

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
		timingwheel.WithQueueSize(1024),
	)
	if err != nil {
		t.Fatalf("unexpected New error: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	if tw.Tick() != 5*time.Millisecond {
		t.Fatalf("unexpected tick: %v", tw.Tick())
	}
	if tw.WheelSize() != 64 {
		t.Fatalf("unexpected wheel size: %d", tw.WheelSize())
	}

	// ScheduleFunc with nil
	tNil, err := tw.ScheduleFunc(10*time.Millisecond, nil)
	if err != nil || tNil == nil {
		t.Fatalf("expected nil func to schedule, got err: %v", err)
	}
	<-tNil.Done()

	// ScheduleTask with nil
	tNilTask, err := timingwheel.ScheduleTask[int](tw, 10*time.Millisecond, 42, nil)
	if err != nil || tNilTask == nil {
		t.Fatalf("expected nil task to schedule, got err: %v", err)
	}
	<-tNilTask.Done()

	// SchedulePeriodic with <= 0 interval
	_, err = tw.SchedulePeriodic(0, func(ctx context.Context) {})
	if err != timingwheel.ErrInvalidTick {
		t.Fatalf("expected ErrInvalidTick, got %v", err)
	}

	// ScheduleWithContext with already-cancelled context
	ctxCanceled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = tw.ScheduleWithContext(ctxCanceled, 10*time.Millisecond, func(ctx context.Context) {})
	if err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// AfterFunc
	var afterFuncRan atomic.Bool
	tAfter := tw.AfterFunc(15*time.Millisecond, func() {
		afterFuncRan.Store(true)
	})
	if tAfter.ID() == 0 {
		t.Fatal("expected non-zero ID")
	}
	if !tAfter.IsActive() {
		t.Fatal("expected timer to be active initially")
	}
	<-tAfter.Done()
	if !afterFuncRan.Load() {
		t.Fatal("AfterFunc did not execute")
	}
	if tAfter.IsActive() {
		t.Fatal("expected timer not to be active after firing")
	}

	// Check ActiveTimers
	_ = tw.ActiveTimers()
}
