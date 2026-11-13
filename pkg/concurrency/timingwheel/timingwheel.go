package timingwheel

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrWheelStopped is returned when attempting to schedule on an inactive or stopped timing wheel.
	ErrWheelStopped = errors.New("timingwheel: wheel is stopped")

	// ErrInvalidTick is returned when a non-positive tick duration is specified.
	ErrInvalidTick = errors.New("timingwheel: tick duration must be greater than zero")

	// ErrInvalidWheelSize is returned when an invalid wheel size is configured.
	ErrInvalidWheelSize = errors.New("timingwheel: wheel size must be at least 2")
)

// TimerState represents the current state of a scheduled timer.
type TimerState uint32

const (
	// StateArmed indicates the timer is currently queued and awaiting expiration.
	StateArmed TimerState = iota
	// StateFired indicates the timer has reached its expiration and executed.
	StateFired
	// StateCancelled indicates the timer was cancelled before or during execution.
	StateCancelled
)

// String returns the human-readable string representation of the TimerState.
func (s TimerState) String() string {
	switch s {
	case StateArmed:
		return "ARMED"
	case StateFired:
		return "FIRED"
	case StateCancelled:
		return "CANCELLED"
	default:
		return "UNKNOWN"
	}
}

// Task represents a function executed when a scheduled timer expires.
type Task func(ctx context.Context)

// Timer represents an individual scheduled timer entry managed by the TimingWheel.
type Timer struct {
	id         uint64
	targetTick int64
	interval   time.Duration
	task       Task
	ctx        context.Context
	cancelFn   context.CancelFunc
	c          chan time.Time
	done       chan struct{}
	doneClosed bool
	bucket     *bucket
	prev       *Timer
	next       *Timer
	wheel      *TimingWheel
	state      atomic.Uint32
	mu         sync.Mutex
}

// ID returns the globally unique identifier of this timer.
func (t *Timer) ID() uint64 {
	return t.id
}

// State returns the current lifecycle state of the timer.
func (t *Timer) State() TimerState {
	return TimerState(t.state.Load())
}

// IsActive returns true if the timer is currently armed and pending expiration.
func (t *Timer) IsActive() bool {
	return t.State() == StateArmed
}

// Done returns a channel that is closed when the timer fires or is cancelled.
func (t *Timer) Done() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.done
}

// C returns a channel that delivers the timestamp when the timer fires.
// Mirroring the standard library's time.Timer.C channel.
func (t *Timer) C() <-chan time.Time {
	return t.c
}

// Stop cancels the timer in O(1) time.
// It returns true if the call stops the timer before it fires; false if the timer
// has already fired, was previously stopped, or if the wheel is invalid.
func (t *Timer) Stop() bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if !t.state.CompareAndSwap(uint32(StateArmed), uint32(StateCancelled)) {
		return false
	}

	if t.cancelFn != nil {
		t.cancelFn()
	}

	if b := t.bucket; b != nil {
		b.remove(t)
	}

	if t.wheel != nil {
		t.wheel.activeTimers.Add(-1)
		t.wheel.totalCancelled.Add(1)
	}

	if !t.doneClosed {
		close(t.done)
		t.doneClosed = true
	}

	return true
}

// Reset changes the timer's expiration delay.
// It returns true if the timer was active and re-armed; false if the timer had already
// expired or was stopped, in which case it is freshly armed and scheduled.
func (t *Timer) Reset(newDelay time.Duration) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.wheel == nil || t.wheel.state.Load() != stateRunning {
		return false
	}

	wasActive := t.state.Load() == uint32(StateArmed)
	if wasActive {
		if b := t.bucket; b != nil {
			b.remove(t)
		}
	} else {
		// Re-arm previously settled or cancelled timer
		t.done = make(chan struct{})
		t.doneClosed = false
		t.state.Store(uint32(StateArmed))
		t.wheel.activeTimers.Add(1)
	}

	t.wheel.scheduleTimerLocked(t, newDelay)
	return wasActive
}

const (
	stateUnstarted uint32 = iota
	stateRunning
	stateStopped
)

// TimingWheel implements a high-performance, O(1) Hashed Timing Wheel for scheduling
// millions of concurrent timers, timeouts, heartbeats, and TTL events.
// Based on the classic Varghese & Lauck timer facility algorithm.
type TimingWheel struct {
	tick           time.Duration
	wheelSize      int
	mask           int64
	slots          []*bucket
	currentTick    atomic.Int64
	startTime      time.Time
	ticker         *time.Ticker
	stopChan       chan struct{}
	wg             sync.WaitGroup
	state          atomic.Uint32
	activeTimers   atomic.Int64
	totalScheduled atomic.Int64
	totalExpired   atomic.Int64
	totalCancelled atomic.Int64
	timerIDSeq     atomic.Uint64
	taskQueue      chan *Timer
	workerCount    int
	queueSize      int
	panicHandler   func(recovered any)
}

// Option represents a configuration function for customizing a TimingWheel.
type Option func(*TimingWheel)

// WithTick sets the time resolution duration of each slot in the wheel.
// Default is 10ms.
func WithTick(d time.Duration) Option {
	return func(tw *TimingWheel) {
		tw.tick = d
	}
}

// WithWheelSize sets the number of slots in the circular buffer.
// The value is automatically rounded up to the nearest power of two for O(1) bitwise masking.
// Default is 512.
func WithWheelSize(size int) Option {
	return func(tw *TimingWheel) {
		tw.wheelSize = size
	}
}

// WithWorkers sets the number of worker goroutines consuming expired tasks from the queue.
// Default is runtime.GOMAXPROCS(0) * 2.
func WithWorkers(n int) Option {
	return func(tw *TimingWheel) {
		if n > 0 {
			tw.workerCount = n
		}
	}
}

// WithQueueSize sets the capacity of the non-blocking task execution buffer.
// Default is 4096.
func WithQueueSize(q int) Option {
	return func(tw *TimingWheel) {
		if q > 0 {
			tw.queueSize = q
		}
	}
}

// WithPanicHandler configures a callback invoked when a timer task panics,
// ensuring the timing wheel workers recover gracefully without terminating the process.
func WithPanicHandler(handler func(recovered any)) Option {
	return func(tw *TimingWheel) {
		tw.panicHandler = handler
	}
}

// New creates and initializes a TimingWheel with the provided options.
// Automatically starts the internal ticker loop and worker pool.
func New(opts ...Option) (*TimingWheel, error) {
	tw := &TimingWheel{
		tick:        10 * time.Millisecond,
		wheelSize:   512,
		workerCount: runtime.GOMAXPROCS(0) * 2,
		queueSize:   4096,
		stopChan:    make(chan struct{}),
	}

	for _, opt := range opts {
		opt(tw)
	}

	if tw.tick <= 0 {
		return nil, ErrInvalidTick
	}
	if tw.wheelSize < 2 {
		return nil, ErrInvalidWheelSize
	}

	tw.wheelSize = nextPowerOfTwo(tw.wheelSize)
	tw.mask = int64(tw.wheelSize - 1)
	tw.slots = make([]*bucket, tw.wheelSize)
	for i := 0; i < tw.wheelSize; i++ {
		tw.slots[i] = newBucket()
	}

	tw.taskQueue = make(chan *Timer, tw.queueSize)

	tw.Start()
	return tw, nil
}

// Start launches the background worker pool and the ticker loop.
// New() calls this automatically; Start() is idempotent.
func (tw *TimingWheel) Start() {
	if !tw.state.CompareAndSwap(stateUnstarted, stateRunning) {
		return
	}

	tw.startTime = time.Now()
	tw.ticker = time.NewTicker(tw.tick)

	// Launch worker pool
	for i := 0; i < tw.workerCount; i++ {
		tw.wg.Add(1)
		go tw.workerLoop()
	}

	// Launch tick driver loop
	tw.wg.Add(1)
	go tw.tickLoop()
}

// Stop gracefully shuts down the TimingWheel. It cancels all remaining active
// timers, stops the ticker, drains the task queue, and waits for worker goroutines
// to exit. Stop is idempotent.
func (tw *TimingWheel) Stop() error {
	if !tw.state.CompareAndSwap(stateRunning, stateStopped) {
		return nil
	}

	close(tw.stopChan)
	tw.ticker.Stop()

	// Drain and cancel all pending timers across all slots
	for _, b := range tw.slots {
		remaining := b.drain()
		for _, t := range remaining {
			t.mu.Lock()
			if t.state.CompareAndSwap(uint32(StateArmed), uint32(StateCancelled)) {
				tw.activeTimers.Add(-1)
				tw.totalCancelled.Add(1)
				if !t.doneClosed {
					close(t.done)
					t.doneClosed = true
				}
			}
			t.mu.Unlock()
		}
	}

	// Wait for tick loop and workers to terminate
	tw.wg.Wait()
	return nil
}

// scheduleInternal allocates and inserts a timer with a designated interval.
func (tw *TimingWheel) scheduleInternal(delay time.Duration, interval time.Duration, task Task) (*Timer, error) {
	if tw.state.Load() != stateRunning {
		return nil, ErrWheelStopped
	}

	t := &Timer{
		id:       tw.timerIDSeq.Add(1),
		interval: interval,
		task:     task,
		c:        make(chan time.Time, 1),
		done:     make(chan struct{}),
		wheel:    tw,
		ctx:      context.Background(),
	}
	t.state.Store(uint32(StateArmed))

	tw.scheduleTimer(t, delay)
	tw.activeTimers.Add(1)
	tw.totalScheduled.Add(1)

	return t, nil
}

// Schedule enqueues a Task to run after delay time has elapsed.
func (tw *TimingWheel) Schedule(delay time.Duration, task Task) (*Timer, error) {
	return tw.scheduleInternal(delay, 0, task)
}

// ScheduleWithContext enqueues a Task that will automatically cancel if ctx is cancelled
// before the timer delay elapses.
func (tw *TimingWheel) ScheduleWithContext(ctx context.Context, delay time.Duration, task Task) (*Timer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	ctxChild, cancel := context.WithCancel(ctx)
	t, err := tw.scheduleInternal(delay, 0, task)
	if err != nil {
		cancel()
		return nil, err
	}

	t.ctx = ctxChild
	t.cancelFn = cancel

	// Goroutine watches for context cancellation
	go func() {
		select {
		case <-ctx.Done():
			t.Stop()
		case <-t.Done():
		}
	}()

	return t, nil
}

// ScheduleFunc enqueues a simple parameterless callback function to execute after delay.
func (tw *TimingWheel) ScheduleFunc(delay time.Duration, fn func()) (*Timer, error) {
	if fn == nil {
		return tw.Schedule(delay, nil)
	}
	return tw.Schedule(delay, func(_ context.Context) {
		fn()
	})
}

// SchedulePeriodic enqueues a recurring Task that repeatedly runs at every interval
// until explicitly stopped via timer.Stop() or tw.Stop().
func (tw *TimingWheel) SchedulePeriodic(interval time.Duration, task Task) (*Timer, error) {
	if interval <= 0 {
		return nil, ErrInvalidTick
	}
	return tw.scheduleInternal(interval, interval, task)
}

// After returns a channel that receives the current time after delay duration has elapsed.
// It is a drop-in replacement for time.After with O(1) insertion efficiency.
func (tw *TimingWheel) After(delay time.Duration) <-chan time.Time {
	t, err := tw.Schedule(delay, nil)
	if err != nil {
		c := make(chan time.Time, 1)
		c <- time.Now()
		return c
	}
	return t.C()
}

// AfterFunc schedules a function to run after delay and returns the Timer handle.
// It is a drop-in replacement for time.AfterFunc with O(1) performance.
func (tw *TimingWheel) AfterFunc(delay time.Duration, f func()) *Timer {
	t, _ := tw.ScheduleFunc(delay, f)
	return t
}

// scheduleTimer calculates target tick and inserts into the corresponding slot bucket.
func (tw *TimingWheel) scheduleTimer(t *Timer, delay time.Duration) {
	ticks := int64(delay / tw.tick)
	if ticks < 1 {
		ticks = 1
	}

	curr := tw.currentTick.Load()
	t.targetTick = curr + ticks
	slot := t.targetTick & tw.mask
	tw.slots[slot].add(t)
}

// scheduleTimerLocked is called when the timer's own mutex is already locked (e.g. during Reset).
func (tw *TimingWheel) scheduleTimerLocked(t *Timer, delay time.Duration) {
	ticks := int64(delay / tw.tick)
	if ticks < 1 {
		ticks = 1
	}

	curr := tw.currentTick.Load()
	t.targetTick = curr + ticks
	slot := t.targetTick & tw.mask
	tw.slots[slot].add(t)
}

// tickLoop advances the timing wheel on every tick and dispatches expired timers.
func (tw *TimingWheel) tickLoop() {
	defer tw.wg.Done()

	for {
		select {
		case <-tw.stopChan:
			return
		case now := <-tw.ticker.C:
			tw.onTick(now)
		}
	}
}

// onTick processes all slots from the last processed tick up to the current wall-clock tick.
func (tw *TimingWheel) onTick(now time.Time) {
	elapsed := now.Sub(tw.startTime)
	targetTick := int64(elapsed / tw.tick)

	curr := tw.currentTick.Load()
	for curr < targetTick {
		curr++
		tw.currentTick.Store(curr)
		slot := curr & tw.mask
		expired := tw.slots[slot].flushExpired(curr)
		for _, t := range expired {
			tw.dispatchTimer(t)
		}
	}
}

// dispatchTimer attempts to fire the timer and route it to the worker pool.
func (tw *TimingWheel) dispatchTimer(t *Timer) {
	if !t.state.CompareAndSwap(uint32(StateArmed), uint32(StateFired)) {
		// Cancelled before firing
		return
	}

	tw.totalExpired.Add(1)
	if t.interval == 0 {
		tw.activeTimers.Add(-1)
	}

	select {
	case tw.taskQueue <- t:
	default:
		// Queue full: spawn dedicated goroutine to avoid blocking the tick loop
		go tw.executeTimer(t)
	}
}

// workerLoop consumes expired timers from the taskQueue and executes them.
func (tw *TimingWheel) workerLoop() {
	defer tw.wg.Done()

	for {
		select {
		case <-tw.stopChan:
			// Process any remaining tasks buffered in the queue before exiting
			for {
				select {
				case t := <-tw.taskQueue:
					tw.executeTimer(t)
				default:
					return
				}
			}
		case t := <-tw.taskQueue:
			tw.executeTimer(t)
		}
	}
}

// executeTimer executes the timer's callback and manages periodic rescheduling.
func (tw *TimingWheel) executeTimer(t *Timer) {
	defer func() {
		if r := recover(); r != nil {
			if tw.panicHandler != nil {
				tw.panicHandler(r)
			}
		}

		// Ensure done channel is closed for non-periodic timers even if task panics
		t.mu.Lock()
		if t.interval == 0 && !t.doneClosed {
			close(t.done)
			t.doneClosed = true
		}
		t.mu.Unlock()
	}()

	// Signal on channel C non-blocking
	select {
	case t.c <- time.Now():
	default:
	}

	// Execute task
	if t.task != nil {
		t.task(t.ctx)
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	// If periodic timer, re-arm and re-insert into circular wheel
	if t.interval > 0 && tw.state.Load() == stateRunning {
		if t.state.Load() == uint32(StateFired) {
			ticks := int64(t.interval / tw.tick)
			if ticks < 1 {
				ticks = 1
			}
			t.targetTick = tw.currentTick.Load() + ticks
			t.state.Store(uint32(StateArmed))
			slot := t.targetTick & tw.mask
			tw.slots[slot].add(t)
			return
		}
	}
}

// Stats captures a snapshot of live telemetry and operational counters.
type Stats struct {
	ActiveTimers   int64
	TotalScheduled int64
	TotalExpired   int64
	TotalCancelled int64
	CurrentTick    int64
	WheelSize      int
	TickDuration   time.Duration
}

// Stats returns the real-time operational counters for the timing wheel.
func (tw *TimingWheel) Stats() Stats {
	return Stats{
		ActiveTimers:   tw.activeTimers.Load(),
		TotalScheduled: tw.totalScheduled.Load(),
		TotalExpired:   tw.totalExpired.Load(),
		TotalCancelled: tw.totalCancelled.Load(),
		CurrentTick:    tw.currentTick.Load(),
		WheelSize:      tw.wheelSize,
		TickDuration:   tw.tick,
	}
}

// ActiveTimers returns the current count of pending armed timers.
func (tw *TimingWheel) ActiveTimers() int64 {
	return tw.activeTimers.Load()
}

// Tick returns the configured tick duration.
func (tw *TimingWheel) Tick() time.Duration {
	return tw.tick
}

// WheelSize returns the total slot count of the circular wheel.
func (tw *TimingWheel) WheelSize() int {
	return tw.wheelSize
}

// DelayedChan returns a channel that yields value val after delay has elapsed.
func DelayedChan[T any](tw *TimingWheel, delay time.Duration, val T) <-chan T {
	out := make(chan T, 1)
	_, _ = tw.ScheduleFunc(delay, func() {
		out <- val
	})
	return out
}

// ScheduleTask schedules a strongly typed task with an explicit payload.
func ScheduleTask[T any](tw *TimingWheel, delay time.Duration, payload T, fn func(ctx context.Context, p T)) (*Timer, error) {
	if fn == nil {
		return tw.Schedule(delay, nil)
	}
	return tw.Schedule(delay, func(ctx context.Context) {
		fn(ctx, payload)
	})
}

// nextPowerOfTwo returns the next power of two greater than or equal to v.
func nextPowerOfTwo(v int) int {
	if v <= 2 {
		return 2
	}
	v--
	v |= v >> 1
	v |= v >> 2
	v |= v >> 4
	v |= v >> 8
	v |= v >> 16
	v++
	return v
}
