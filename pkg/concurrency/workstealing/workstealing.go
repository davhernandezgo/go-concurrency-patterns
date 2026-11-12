package workstealing

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrSchedulerStopped is returned when submitting tasks to a stopped or draining scheduler.
	ErrSchedulerStopped = errors.New("workstealing: scheduler is stopped")

	// ErrQueueFull is returned when bounded worker deques cannot accept additional tasks.
	ErrQueueFull = errors.New("workstealing: worker deque capacity exceeded")

	// ErrInvalidWorkerID is returned when SubmitTo or SubmitBatchTo targets an out-of-range worker.
	ErrInvalidWorkerID = errors.New("workstealing: invalid worker ID")

	// ErrNilTask is returned when a nil task function is submitted.
	ErrNilTask = errors.New("workstealing: task function cannot be nil")

	// ErrNoSchedulerInContext is returned by Spawn when called outside a scheduler worker context.
	ErrNoSchedulerInContext = errors.New("workstealing: context is not bound to an active work-stealing worker")
)

// Task represents an executable unit of work processed by the work-stealing scheduler.
type Task func(ctx context.Context) error

type workerContextKey struct{}

type workerRef struct {
	sched    *Scheduler
	workerID int
}

type queuedTask struct {
	fn      Task
	ctx     context.Context // nil means use worker's default root context (zero allocation path)
	onAbort func()          // optional callback invoked if task is discarded by StopNow before running
}

type mergedCtx struct {
	callerCtx context.Context
	execCtx   context.Context
	sched     *Scheduler
	workerID  int
}

func (m *mergedCtx) Deadline() (time.Time, bool) { return m.execCtx.Deadline() }
func (m *mergedCtx) Done() <-chan struct{}       { return m.execCtx.Done() }
func (m *mergedCtx) Err() error                  { return m.execCtx.Err() }
func (m *mergedCtx) Value(key any) any {
	if key == (workerContextKey{}) {
		return workerRef{sched: m.sched, workerID: m.workerID}
	}
	return m.callerCtx.Value(key)
}

type xorshift64 uint64

func (x *xorshift64) next() uint64 {
	v := *x
	v ^= v << 13
	v ^= v >> 7
	v ^= v << 17
	*x = v
	return uint64(v)
}

type worker struct {
	id       int
	deque    *Deque[queuedTask]
	ctx      context.Context
	rng      xorshift64
	executed atomic.Uint64
	stolen   atomic.Uint64
	_        [64]byte // cache-line padding to minimize false sharing across cores
}

type config struct {
	workers       int
	initDequeCap  int
	maxDequeCap   int
	maxStealBatch int
	errorHandler  func(error)
	panicHandler  func(any)
}

// Option customizes a work-stealing Scheduler.
type Option func(*config)

// WithWorkers sets the number of worker goroutines. Defaults to runtime.GOMAXPROCS(0).
func WithWorkers(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.workers = n
		}
	}
}

// WithInitialDequeCapacity sets the starting ring-buffer capacity per worker deque.
func WithInitialDequeCapacity(cap int) Option {
	return func(c *config) {
		if cap > 0 {
			c.initDequeCap = cap
		}
	}
}

// WithMaxDequeCapacity sets an optional upper bound on each worker's local deque.
// When exceeded across all workers, Submit returns ErrQueueFull.
func WithMaxDequeCapacity(cap int) Option {
	return func(c *config) {
		if cap > 0 {
			c.maxDequeCap = cap
		}
	}
}

// WithMaxStealBatch caps the maximum number of tasks stolen from a peer in one batch operation.
// Defaults to 32.
func WithMaxStealBatch(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.maxStealBatch = n
		}
	}
}

// WithErrorHandler registers a callback invoked whenever an asynchronous task returns an error.
func WithErrorHandler(fn func(error)) Option {
	return func(c *config) {
		c.errorHandler = fn
	}
}

// WithPanicHandler registers a callback invoked whenever a task panics (after safe recovery).
func WithPanicHandler(fn func(any)) Option {
	return func(c *config) {
		c.panicHandler = fn
	}
}

// StatsSnapshot captures point-in-time telemetry and load distribution across workers.
type StatsSnapshot struct {
	Workers        int
	QueuedTasks    int64
	ActiveTasks    int64
	TotalSubmitted uint64
	TotalExecuted  uint64
	TotalStolen    uint64
	TotalStealOps  uint64
	TotalErrors    uint64
	TotalPanics    uint64
	WorkerExecuted []uint64
	WorkerStolen   []uint64
}

// Scheduler orchestrates a pool of goroutines backed by per-worker double-ended queues
// and randomized batch work-stealing to maximize CPU utilization and minimize lock contention.
type Scheduler struct {
	cfg     config
	workers []*worker

	rootCtx context.Context
	cancel  context.CancelFunc

	rr             atomic.Uint64
	queuedCount    atomic.Int64
	inFlight       atomic.Int64
	activeTasks    atomic.Int64
	activeSubmits  atomic.Int64
	activeStealers atomic.Int64

	totalSubmitted atomic.Uint64
	totalStealOps  atomic.Uint64
	totalErrors    atomic.Uint64
	totalPanics    atomic.Uint64

	draining atomic.Bool
	closed   atomic.Bool

	parkMu        sync.Mutex
	parkCond      *sync.Cond
	parkedWorkers atomic.Int64

	idleMu   sync.Mutex
	idleCond *sync.Cond

	workerWG      sync.WaitGroup
	stopOnce      sync.Once
	abortOnce     sync.Once
	closeDoneOnce sync.Once
	doneCh        chan struct{}
}

// New constructs and starts a Work-Stealing Scheduler configured with the provided options.
func New(opts ...Option) *Scheduler {
	cfg := config{
		workers:       runtime.GOMAXPROCS(0),
		initDequeCap:  defaultInitialDequeCap,
		maxStealBatch: 32,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.workers <= 0 {
		cfg.workers = 1
	}
	if cfg.maxStealBatch <= 0 {
		cfg.maxStealBatch = 32
	}

	rootCtx, cancel := context.WithCancel(context.Background())

	s := &Scheduler{
		cfg:     cfg,
		workers: make([]*worker, cfg.workers),
		rootCtx: rootCtx,
		cancel:  cancel,
		doneCh:  make(chan struct{}),
	}
	s.parkCond = sync.NewCond(&s.parkMu)
	s.idleCond = sync.NewCond(&s.idleMu)

	seedBase := uint64(time.Now().UnixNano())
	for i := 0; i < cfg.workers; i++ {
		seed := seedBase ^ (uint64(i+1) * 0x9e3779b97f4a7c15)
		if seed == 0 {
			seed = 0x9e3779b97f4a7c15
		}
		w := &worker{
			id:    i,
			deque: NewDeque[queuedTask](cfg.initDequeCap, cfg.maxDequeCap),
			rng:   xorshift64(seed),
		}
		w.ctx = context.WithValue(rootCtx, workerContextKey{}, workerRef{sched: s, workerID: i})
		s.workers[i] = w
	}

	s.workerWG.Add(cfg.workers)
	for i := 0; i < cfg.workers; i++ {
		go s.workerLoop(s.workers[i])
	}

	return s
}

// Submit schedules a task onto the pool.
//
// If ctx originates from an active worker in this scheduler, the task is pushed directly
// onto that worker's local deque (LIFO) for optimal cache affinity and zero cross-worker
// contention. Otherwise, Power-of-Two-Choices selects the least-loaded worker deque.
func (s *Scheduler) Submit(ctx context.Context, task Task) error {
	return s.submitTask(ctx, task, nil)
}

func (s *Scheduler) submitTask(ctx context.Context, task Task, onAbort func()) error {
	if task == nil {
		return ErrNilTask
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ref, ok := ctx.Value(workerContextKey{}).(workerRef); ok && ref.sched == s {
			return s.submitFromWorker(ctx, ref.workerID, task, onAbort)
		}
	}

	if s.draining.Load() {
		return ErrSchedulerStopped
	}
	s.activeSubmits.Add(1)
	defer s.activeSubmits.Add(-1)
	if s.draining.Load() {
		return ErrSchedulerStopped
	}

	qt := queuedTask{fn: task, ctx: normalizeTaskContext(ctx, nil), onAbort: onAbort}
	n := len(s.workers)

	// Power-of-Two-Choices across candidate worker deques
	primary := int((s.rr.Add(1) - 1) % uint64(n))
	if n > 1 {
		alt := (primary + 1) % n
		if s.workers[alt].deque.Len() < s.workers[primary].deque.Len() {
			primary = alt
		}
	}

	s.inFlight.Add(1)
	s.queuedCount.Add(1)

	pushed := false
	for offset := 0; offset < n; offset++ {
		idx := (primary + offset) % n
		if s.workers[idx].deque.PushBottom(qt) {
			pushed = true
			break
		}
	}
	if !pushed {
		s.queuedCount.Add(-1)
		s.inFlight.Add(-1)
		s.notifyIdleIfZero()
		return ErrQueueFull
	}

	s.totalSubmitted.Add(1)
	if s.parkedWorkers.Load() > 0 {
		s.wakeOne()
	}
	return nil
}

// SubmitTo pushes a task directly onto a specific worker's deque.
// Useful for shard affinity or intentionally skewing workloads to trigger work-stealing.
func (s *Scheduler) SubmitTo(workerID int, ctx context.Context, task Task) error {
	if task == nil {
		return ErrNilTask
	}
	if workerID < 0 || workerID >= len(s.workers) {
		return ErrInvalidWorkerID
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	if s.draining.Load() {
		return ErrSchedulerStopped
	}
	s.activeSubmits.Add(1)
	defer s.activeSubmits.Add(-1)
	if s.draining.Load() {
		return ErrSchedulerStopped
	}

	qt := queuedTask{fn: task, ctx: normalizeTaskContext(ctx, nil)}
	s.inFlight.Add(1)
	s.queuedCount.Add(1)

	if !s.workers[workerID].deque.PushBottom(qt) {
		s.queuedCount.Add(-1)
		s.inFlight.Add(-1)
		s.notifyIdleIfZero()
		return ErrQueueFull
	}

	s.totalSubmitted.Add(1)
	if s.parkedWorkers.Load() > 0 {
		s.wakeOne()
	}
	return nil
}

// SubmitBatchTo atomically pushes a batch of tasks onto a specific worker's deque before
// waking peer workers to steal from the backlog. Returns the number of tasks accepted.
func (s *Scheduler) SubmitBatchTo(workerID int, ctx context.Context, tasks []Task) (int, error) {
	if workerID < 0 || workerID >= len(s.workers) {
		return 0, ErrInvalidWorkerID
	}
	if len(tasks) == 0 {
		return 0, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	for _, t := range tasks {
		if t == nil {
			return 0, ErrNilTask
		}
	}

	if s.draining.Load() {
		return 0, ErrSchedulerStopped
	}
	s.activeSubmits.Add(1)
	defer s.activeSubmits.Add(-1)
	if s.draining.Load() {
		return 0, ErrSchedulerStopped
	}

	taskCtx := normalizeTaskContext(ctx, nil)
	items := make([]queuedTask, len(tasks))
	for i, t := range tasks {
		items[i] = queuedTask{fn: t, ctx: taskCtx}
	}

	s.inFlight.Add(int64(len(items)))
	s.queuedCount.Add(int64(len(items)))

	pushed := s.workers[workerID].deque.PushBatch(items)
	if pushed < len(items) {
		diff := int64(len(items) - pushed)
		s.queuedCount.Add(-diff)
		s.inFlight.Add(-diff)
		s.notifyIdleIfZero()
	}

	if pushed > 0 {
		s.totalSubmitted.Add(uint64(pushed))
		if s.parkedWorkers.Load() > 0 {
			if pushed > 1 {
				s.wakeAll()
			} else {
				s.wakeOne()
			}
		}
	}

	if pushed < len(items) {
		return pushed, ErrQueueFull
	}
	return pushed, nil
}

// Spawn submits a child task directly into the executing worker's local deque when called
// with the context passed to an active Task.
func Spawn(ctx context.Context, task Task) error {
	if task == nil {
		return ErrNilTask
	}
	if ctx == nil {
		return ErrNoSchedulerInContext
	}
	ref, ok := ctx.Value(workerContextKey{}).(workerRef)
	if !ok || ref.sched == nil {
		return ErrNoSchedulerInContext
	}
	return ref.sched.submitFromWorker(ctx, ref.workerID, task, nil)
}

func (s *Scheduler) submitFromWorker(ctx context.Context, workerID int, task Task, onAbort func()) error {
	if s.closed.Load() {
		return ErrSchedulerStopped
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	s.activeSubmits.Add(1)
	defer s.activeSubmits.Add(-1)
	if s.closed.Load() {
		return ErrSchedulerStopped
	}

	w := s.workers[workerID]
	taskCtx := extractCallerContext(ctx, w.ctx)
	qt := queuedTask{fn: task, ctx: taskCtx, onAbort: onAbort}

	s.inFlight.Add(1)
	s.queuedCount.Add(1)

	pushed := w.deque.PushBottom(qt)
	if !pushed && len(s.workers) > 1 {
		// Spill over to peers if local bounded deque is full
		n := len(s.workers)
		for i := 1; i < n; i++ {
			if s.workers[(workerID+i)%n].deque.PushBottom(qt) {
				pushed = true
				break
			}
		}
	}

	if !pushed {
		s.queuedCount.Add(-1)
		s.inFlight.Add(-1)
		s.notifyIdleIfZero()
		return ErrQueueFull
	}

	s.totalSubmitted.Add(1)
	if s.parkedWorkers.Load() > 0 {
		s.wakeOne()
	}
	return nil
}

// Wait blocks until all currently queued and active tasks (including any subtasks they spawn)
// finish executing. It does not shut down the scheduler.
func (s *Scheduler) Wait() {
	if s.inFlight.Load() == 0 {
		return
	}
	s.idleMu.Lock()
	for s.inFlight.Load() > 0 {
		s.idleCond.Wait()
	}
	s.idleMu.Unlock()
}

// WaitContext blocks until all in-flight tasks complete or ctx is cancelled.
func (s *Scheduler) WaitContext(ctx context.Context) error {
	if ctx == nil {
		s.Wait()
		return nil
	}
	if s.inFlight.Load() == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	stopCancel := context.AfterFunc(ctx, func() {
		s.idleMu.Lock()
		s.idleCond.Broadcast()
		s.idleMu.Unlock()
	})
	defer stopCancel()

	s.idleMu.Lock()
	for s.inFlight.Load() > 0 && ctx.Err() == nil {
		s.idleCond.Wait()
	}
	s.idleMu.Unlock()

	if s.inFlight.Load() == 0 {
		return nil
	}
	return ctx.Err()
}

// Stop gracefully shuts down the scheduler: rejects new external submissions, drains all
// pending tasks and spawned subtasks to completion, and stops all worker goroutines.
func (s *Scheduler) Stop() {
	s.stopOnce.Do(func() {
		s.draining.Store(true)
		for s.activeSubmits.Load() > 0 {
			runtime.Gosched()
		}

		s.idleMu.Lock()
		for s.inFlight.Load() > 0 && !s.closed.Load() {
			s.idleCond.Wait()
		}
		s.idleMu.Unlock()

		s.closed.Store(true)
		s.wakeAll()
		s.workerWG.Wait()
		s.cancel()

		s.closeDoneOnce.Do(func() {
			close(s.doneCh)
		})
	})
	<-s.doneCh
}

// StopNow immediately cancels the scheduler root context, stops workers from pulling further
// tasks, discards remaining queued tasks, and waits for active workers to exit.
func (s *Scheduler) StopNow() {
	s.abortOnce.Do(func() {
		s.draining.Store(true)
		s.closed.Store(true)
		s.cancel()
		s.wakeAll()

		for s.activeSubmits.Load() > 0 || s.activeStealers.Load() > 0 {
			runtime.Gosched()
		}

		drainAllDeques := func() {
			for _, w := range s.workers {
				discarded := w.deque.DrainAll()
				for _, qt := range discarded {
					if qt.onAbort != nil {
						qt.onAbort()
					}
				}
			}
		}

		drainAllDeques()
		s.workerWG.Wait()
		drainAllDeques()

		s.queuedCount.Store(0)
		s.inFlight.Store(0)
		s.notifyIdleIfZero()

		s.closeDoneOnce.Do(func() {
			close(s.doneCh)
		})
	})
	<-s.doneCh
}

// Stats returns an atomic point-in-time snapshot of scheduler telemetry and per-worker metrics.
func (s *Scheduler) Stats() StatsSnapshot {
	n := len(s.workers)
	execs := make([]uint64, n)
	stolen := make([]uint64, n)
	var totalExec, totalStolen uint64

	for i, w := range s.workers {
		e := w.executed.Load()
		st := w.stolen.Load()
		execs[i] = e
		stolen[i] = st
		totalExec += e
		totalStolen += st
	}

	return StatsSnapshot{
		Workers:        n,
		QueuedTasks:    max(0, s.queuedCount.Load()),
		ActiveTasks:    max(0, s.activeTasks.Load()),
		TotalSubmitted: s.totalSubmitted.Load(),
		TotalExecuted:  totalExec,
		TotalStolen:    totalStolen,
		TotalStealOps:  s.totalStealOps.Load(),
		TotalErrors:    s.totalErrors.Load(),
		TotalPanics:    s.totalPanics.Load(),
		WorkerExecuted: execs,
		WorkerStolen:   stolen,
	}
}

func (s *Scheduler) workerLoop(w *worker) {
	defer s.workerWG.Done()

	maxSteal := s.cfg.maxStealBatch
	if w.deque.maxCap > 0 && maxSteal > w.deque.maxCap+1 {
		maxSteal = w.deque.maxCap + 1
	}
	if maxSteal < 1 {
		maxSteal = 1
	}
	stealBuf := make([]queuedTask, maxSteal)
	var overflow []queuedTask
	n := len(s.workers)

	for {
		if s.closed.Load() {
			for _, qt := range overflow {
				if qt.onAbort != nil {
					qt.onAbort()
				}
			}
			return
		}

		if len(overflow) > 0 {
			last := len(overflow) - 1
			task := overflow[last]
			overflow[last] = queuedTask{}
			overflow = overflow[:last]
			s.queuedCount.Add(-1)
			s.executeTask(w, task)
			continue
		}

		// 1. Pop from local deque (LIFO) for maximum cache locality
		if task, ok := w.deque.PopBottom(); ok {
			s.queuedCount.Add(-1)
			s.executeTask(w, task)
			continue
		}

		// 2. Work-stealing probe across peer deques (FIFO batch steal)
		if n > 1 {
			if task, ok := s.trySteal(w, stealBuf, maxSteal, &overflow); ok {
				s.executeTask(w, task)
				continue
			}
		}

		// 3. Yield briefly if tasks are mid-transition instead of parking prematurely
		if s.queuedCount.Load() > 0 && !s.closed.Load() {
			runtime.Gosched()
			continue
		}

		// 4. Park safely via condition variable until work arrives or shutdown
		s.parkMu.Lock()
		s.parkedWorkers.Add(1)
		if s.queuedCount.Load() <= 0 && !s.closed.Load() {
			s.parkCond.Wait()
		}
		s.parkedWorkers.Add(-1)
		s.parkMu.Unlock()
	}
}

func (s *Scheduler) trySteal(thief *worker, buf []queuedTask, maxSteal int, overflow *[]queuedTask) (queuedTask, bool) {
	if s.closed.Load() {
		return queuedTask{}, false
	}
	s.activeStealers.Add(1)
	defer s.activeStealers.Add(-1)
	if s.closed.Load() {
		return queuedTask{}, false
	}

	n := len(s.workers)
	start := int(thief.rng.next() % uint64(n-1))

	for i := 0; i < n-1; i++ {
		victimIdx := (thief.id + 1 + ((start + i) % (n - 1))) % n
		victim := s.workers[victimIdx]

		// Lock-free emptiness check avoids mutating victim mutexes on idle queues
		if victim.deque.Len() == 0 {
			continue
		}

		stolen := victim.deque.StealBatch(buf, maxSteal)
		if stolen == 0 {
			continue
		}

		// Push surplus stolen items into our local deque BEFORE decrementing queuedCount
		// for buf[0], preserving queuedCount >= actual pending work.
		if stolen > 1 {
			pushed := thief.deque.PushBatch(buf[1:stolen])
			if pushed < stolen-1 {
				// Retain unaccepted items locally in worker overflow so zero tasks are dropped
				*overflow = append(*overflow, buf[1+pushed:stolen]...)
			}
		}

		first := buf[0]
		for j := 0; j < stolen; j++ {
			buf[j] = queuedTask{}
		}

		s.queuedCount.Add(-1)
		thief.stolen.Add(uint64(stolen))
		s.totalStealOps.Add(1)

		// Cascade wakeup if multiple tasks were stolen and peers remain parked
		if stolen > 1 && s.parkedWorkers.Load() > 0 {
			s.wakeOne()
		}

		return first, true
	}

	return queuedTask{}, false
}

func (s *Scheduler) executeTask(w *worker, qt queuedTask) {
	s.activeTasks.Add(1)

	var execCtx context.Context
	var cleanup func()

	if qt.ctx == nil {
		execCtx = w.ctx
	} else if qt.ctx.Done() == nil {
		execCtx = &mergedCtx{
			callerCtx: qt.ctx,
			execCtx:   s.rootCtx,
			sched:     s,
			workerID:  w.id,
		}
	} else {
		derived, cancel := context.WithCancel(qt.ctx)
		stopRoot := context.AfterFunc(s.rootCtx, cancel)
		cleanup = func() {
			stopRoot()
			cancel()
		}
		execCtx = &mergedCtx{
			callerCtx: qt.ctx,
			execCtx:   derived,
			sched:     s,
			workerID:  w.id,
		}
	}

	func() {
		defer func() {
			if r := recover(); r != nil {
				s.totalPanics.Add(1)
				s.totalErrors.Add(1)
				if s.cfg.panicHandler != nil {
					s.cfg.panicHandler(r)
				}
				if s.cfg.errorHandler != nil {
					s.cfg.errorHandler(fmt.Errorf("workstealing: task panicked: %v", r))
				}
			}
			if cleanup != nil {
				cleanup()
			}
			w.executed.Add(1)
			s.activeTasks.Add(-1)
			if s.inFlight.Add(-1) == 0 {
				s.notifyIdleIfZero()
			}
		}()

		if err := qt.fn(execCtx); err != nil {
			s.totalErrors.Add(1)
			if s.cfg.errorHandler != nil {
				s.cfg.errorHandler(err)
			}
		}
	}()
}

func (s *Scheduler) wakeOne() {
	s.parkMu.Lock()
	s.parkCond.Signal()
	s.parkMu.Unlock()
}

func (s *Scheduler) wakeAll() {
	s.parkMu.Lock()
	s.parkCond.Broadcast()
	s.parkMu.Unlock()
}

func (s *Scheduler) notifyIdleIfZero() {
	if s.inFlight.Load() == 0 {
		s.idleMu.Lock()
		s.idleCond.Broadcast()
		s.idleMu.Unlock()
	}
}

func normalizeTaskContext(ctx context.Context, defaultWorkerCtx context.Context) context.Context {
	if ctx == nil || ctx == context.Background() || ctx == context.TODO() || ctx == defaultWorkerCtx {
		return nil
	}
	return ctx
}

func extractCallerContext(ctx context.Context, defaultWorkerCtx context.Context) context.Context {
	if m, ok := ctx.(*mergedCtx); ok {
		return normalizeTaskContext(m.callerCtx, defaultWorkerCtx)
	}
	return normalizeTaskContext(ctx, defaultWorkerCtx)
}

// TaskHandle represents a typed asynchronous handle to a task submitted via SubmitAsync.
type TaskHandle[R any] struct {
	done chan struct{}
	val  R
	err  error
}

// Done returns a channel that is closed when the associated task settles.
func (h *TaskHandle[R]) Done() <-chan struct{} {
	return h.done
}

// Get blocks until the task completes or ctx is cancelled, returning the typed result or error.
func (h *TaskHandle[R]) Get(ctx context.Context) (R, error) {
	select {
	case <-h.done:
		return h.val, h.err
	default:
	}

	if ctx == nil {
		<-h.done
		return h.val, h.err
	}

	select {
	case <-h.done:
		return h.val, h.err
	case <-ctx.Done():
		var zero R
		return zero, ctx.Err()
	}
}

// SubmitAsync schedules a typed computation on the work-stealing scheduler and returns
// a TaskHandle[R] for awaiting its result.
func SubmitAsync[R any](s *Scheduler, ctx context.Context, fn func(context.Context) (R, error)) (*TaskHandle[R], error) {
	if s == nil {
		return nil, ErrSchedulerStopped
	}
	if fn == nil {
		return nil, ErrNilTask
	}

	h := &TaskHandle[R]{
		done: make(chan struct{}),
	}

	err := s.submitTask(ctx, func(taskCtx context.Context) error {
		var completed bool
		defer func() {
			if !completed {
				if r := recover(); r != nil {
					h.err = fmt.Errorf("workstealing: task panicked: %v", r)
					close(h.done)
					panic(r)
				}
			}
		}()

		val, taskErr := fn(taskCtx)
		h.val = val
		h.err = taskErr
		completed = true
		close(h.done)
		return taskErr
	}, func() {
		h.err = ErrSchedulerStopped
		close(h.done)
	})
	if err != nil {
		return nil, err
	}
	return h, nil
}

// ParallelMap transforms each element in items across the work-stealing scheduler while
// preserving output ordering. On the first error or panic, sibling tasks are cancelled
// via context and the error is returned once in-flight items settle.
func ParallelMap[T any, R any](s *Scheduler, ctx context.Context, items []T, fn func(context.Context, T) (R, error)) ([]R, error) {
	if s == nil {
		return nil, ErrSchedulerStopped
	}
	if fn == nil {
		return nil, ErrNilTask
	}
	if len(items) == 0 {
		return []R{}, nil
	}

	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if err := baseCtx.Err(); err != nil {
		return nil, err
	}

	mapCtx, cancel := context.WithCancel(baseCtx)
	defer cancel()

	results := make([]R, len(items))
	var wg sync.WaitGroup
	var errOnce sync.Once
	var firstErr error

	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	onAbort := func() {
		recordErr(ErrSchedulerStopped)
		wg.Done()
	}

	for i, item := range items {
		if mapCtx.Err() != nil {
			recordErr(mapCtx.Err())
			break
		}
		idx := i
		val := item
		wg.Add(1)

		err := s.submitTask(mapCtx, func(taskCtx context.Context) error {
			defer wg.Done()
			var completed bool
			defer func() {
				if !completed {
					if r := recover(); r != nil {
						pErr := fmt.Errorf("workstealing: parallel map item %d panicked: %v", idx, r)
						recordErr(pErr)
						panic(r)
					}
				}
			}()

			out, taskErr := fn(taskCtx, val)
			if taskErr != nil {
				recordErr(taskErr)
				completed = true
				return taskErr
			}
			results[idx] = out
			completed = true
			return nil
		}, onAbort)
		if err != nil {
			wg.Done()
			recordErr(err)
			break
		}
	}

	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return results, nil
}

// ParallelForEach executes fn for every item in items across the work-stealing scheduler,
// failing fast with context cancellation if any item returns an error.
func ParallelForEach[T any](s *Scheduler, ctx context.Context, items []T, fn func(context.Context, T) error) error {
	if s == nil {
		return ErrSchedulerStopped
	}
	if fn == nil {
		return ErrNilTask
	}
	_, err := ParallelMap(s, ctx, items, func(taskCtx context.Context, item T) (struct{}, error) {
		return struct{}{}, fn(taskCtx, item)
	})
	return err
}
