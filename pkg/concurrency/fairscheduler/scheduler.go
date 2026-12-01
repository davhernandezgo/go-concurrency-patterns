package fairscheduler

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// TaskFunc executes a scheduled task for the given tenant and returns a typed result or error.
type TaskFunc[K comparable, T any, R any] func(ctx context.Context, tenant K, item T) (R, error)

// VoidTaskFunc executes a scheduled task for the given tenant without a return value.
type VoidTaskFunc[K comparable, T any] func(ctx context.Context, tenant K, item T) error

type executeWaiter[R any] struct {
	done      chan struct{}
	res       R
	err       error
	cancelled atomic.Bool
}

type taskEntry[T any, R any] struct {
	item   T
	cost   int
	waiter *executeWaiter[R]
}

type tenantState[K comparable, T any, R any] struct {
	id              K
	weight          int
	hasCustomWeight bool
	deficit         int
	needsQuantum    bool
	inFlight        int
	waiters         int
	active          bool
	prev            *tenantState[K, T, R]
	next            *tenantState[K, T, R]
	q               ringQueue[taskEntry[T, R]]
	spaceCh         chan struct{}

	submitted uint64
	rejected  uint64
	dropped   uint64
	completed uint64
}

type activeList[K comparable, T any, R any] struct {
	head  *tenantState[K, T, R]
	tail  *tenantState[K, T, R]
	count int
}

func (l *activeList[K, T, R]) pushBack(t *tenantState[K, T, R]) {
	if t.active {
		return
	}
	t.active = true
	t.prev = l.tail
	t.next = nil
	if l.tail != nil {
		l.tail.next = t
	} else {
		l.head = t
	}
	l.tail = t
	l.count++
}

func (l *activeList[K, T, R]) remove(t *tenantState[K, T, R]) {
	if !t.active {
		return
	}
	if t.prev != nil {
		t.prev.next = t.next
	} else {
		l.head = t.next
	}
	if t.next != nil {
		t.next.prev = t.prev
	} else {
		l.tail = t.prev
	}
	t.prev = nil
	t.next = nil
	t.active = false
	l.count--
}

func (l *activeList[K, T, R]) rotateFrontToBack() {
	if l.count <= 1 || l.head == nil {
		return
	}
	front := l.head
	l.head = front.next
	l.head.prev = nil

	front.prev = l.tail
	front.next = nil
	l.tail.next = front
	l.tail = front
}

// Scheduler is a multi-tenant Deficit Round-Robin (DRR) fair task scheduler with
// per-tenant bounded queues, weighted throughput allocation, optional per-tenant
// in-flight concurrency caps, work conservation, and noisy-neighbor isolation.
type Scheduler[K comparable, T any, R any] struct {
	cfg        config[K, T]
	fn         TaskFunc[K, T, R]
	workerCtx  context.Context
	cancelWork context.CancelFunc

	mu          sync.Mutex
	workCond    *sync.Cond
	tenants     map[K]*tenantState[K, T, R]
	active      activeList[K, T, R]
	totalQueued int
	closing     bool
	stoppedNow  bool

	closedCh chan struct{}
	doneCh   chan struct{}
	workerWG sync.WaitGroup

	submitted     atomic.Uint64
	rejected      atomic.Uint64
	dropped       atomic.Uint64
	dispatched    atomic.Uint64
	completed     atomic.Uint64
	skipped       atomic.Uint64
	errors        atomic.Uint64
	panics        atomic.Uint64
	activeWorkers atomic.Int64
}

// New creates and starts a multi-tenant DRR Scheduler executing tasks with fn.
func New[K comparable, T any, R any](fn TaskFunc[K, T, R], opts ...Option[K, T, R]) (*Scheduler[K, T, R], error) {
	if fn == nil {
		return nil, fmt.Errorf("%w: task function must not be nil", ErrInvalidConfig)
	}
	cfg := defaultConfig[K, T]()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	workerCtx, cancelWork := context.WithCancel(context.Background())
	s := &Scheduler[K, T, R]{
		cfg:        cfg,
		fn:         fn,
		workerCtx:  workerCtx,
		cancelWork: cancelWork,
		tenants:    make(map[K]*tenantState[K, T, R], len(cfg.tenantWeights)),
		closedCh:   make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
	s.workCond = sync.NewCond(&s.mu)

	for id, weight := range cfg.tenantWeights {
		t := s.newTenantState(id, weight, true)
		s.tenants[id] = t
	}

	s.workerWG.Add(cfg.workers)
	for i := 0; i < cfg.workers; i++ {
		go s.workerLoop()
	}

	go func() {
		s.workerWG.Wait()
		close(s.doneCh)
	}()

	return s, nil
}

// NewAsync constructs a fire-and-forget Scheduler for tasks without per-item return values.
func NewAsync[K comparable, T any](fn VoidTaskFunc[K, T], opts ...Option[K, T, struct{}]) (*Scheduler[K, T, struct{}], error) {
	if fn == nil {
		return nil, fmt.Errorf("%w: task function must not be nil", ErrInvalidConfig)
	}
	wrapped := func(ctx context.Context, tenant K, item T) (struct{}, error) {
		return struct{}{}, fn(ctx, tenant, item)
	}
	return New[K, T, struct{}](wrapped, opts...)
}

func (s *Scheduler[K, T, R]) newTenantState(id K, weight int, custom bool) *tenantState[K, T, R] {
	initialCap := 16
	if s.cfg.maxQueuePerTenant < initialCap {
		initialCap = s.cfg.maxQueuePerTenant
	}
	return &tenantState[K, T, R]{
		id:              id,
		weight:          weight,
		hasCustomWeight: custom,
		q:               newRingQueue[taskEntry[T, R]](initialCap, s.cfg.maxQueuePerTenant),
		spaceCh:         make(chan struct{}),
	}
}

func (s *Scheduler[K, T, R]) getOrCreateTenantLocked(id K) *tenantState[K, T, R] {
	if t, ok := s.tenants[id]; ok {
		return t
	}
	t := s.newTenantState(id, s.cfg.defaultWeight, false)
	s.tenants[id] = t
	return t
}

func (s *Scheduler[K, T, R]) maybeCleanupTenantLocked(t *tenantState[K, T, R]) {
	if !t.hasCustomWeight && !t.active && t.q.len() == 0 && t.inFlight == 0 && t.waiters == 0 {
		delete(s.tenants, t.id)
	}
}

// SetTenantWeight updates or registers a custom DRR scheduling weight for tenant at runtime.
// Passing weight <= 0 returns ErrInvalidWeight.
func (s *Scheduler[K, T, R]) SetTenantWeight(tenant K, weight int) error {
	if weight <= 0 {
		return ErrInvalidWeight
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return ErrSchedulerClosed
	}
	t, ok := s.tenants[tenant]
	if !ok {
		t = s.newTenantState(tenant, weight, true)
		s.tenants[tenant] = t
		return nil
	}
	t.weight = weight
	t.hasCustomWeight = true
	return nil
}

// Execute schedules item under tenant and blocks until execution completes, ctx expires,
// or the item is evicted under OverflowDropOldest / ShutdownNow.
func (s *Scheduler[K, T, R]) Execute(ctx context.Context, tenant K, item T) (R, error) {
	var zero R
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}

	w := &executeWaiter[R]{
		done: make(chan struct{}),
	}
	if err := s.enqueue(ctx, tenant, item, w, false); err != nil {
		return zero, err
	}

	select {
	case <-w.done:
		return w.res, w.err
	case <-ctx.Done():
		w.cancelled.Store(true)
		return zero, ctx.Err()
	}
}

// Submit schedules item asynchronously for tenant, obeying the configured OverflowStrategy
// and respecting ctx cancellation while blocked waiting for queue space.
func (s *Scheduler[K, T, R]) Submit(ctx context.Context, tenant K, item T) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.enqueue(ctx, tenant, item, nil, false)
}

// TrySubmit attempts to schedule item without blocking even when OverflowBlock is configured.
// If the tenant's queue is full under OverflowBlock or OverflowReject, ErrQueueFull is returned.
func (s *Scheduler[K, T, R]) TrySubmit(tenant K, item T) error {
	return s.enqueue(context.Background(), tenant, item, nil, true)
}

func (s *Scheduler[K, T, R]) enqueue(
	ctx context.Context,
	tenant K,
	item T,
	waiter *executeWaiter[R],
	nonBlocking bool,
) error {
	cost := 1
	if s.cfg.costFunc != nil {
		cost = s.cfg.costFunc(item)
		if cost <= 0 {
			s.rejected.Add(1)
			s.invokeOnDrop(tenant, item, ErrInvalidCost)
			return ErrInvalidCost
		}
	}

	var evicted *taskEntry[T, R]

	s.mu.Lock()
	var t *tenantState[K, T, R]
	for {
		if s.closing {
			s.mu.Unlock()
			return ErrSchedulerClosed
		}
		t = s.getOrCreateTenantLocked(tenant)
		if !t.q.isFull() {
			break
		}

		strategy := s.cfg.overflow
		if nonBlocking && strategy == OverflowBlock {
			strategy = OverflowReject
		}

		switch strategy {
		case OverflowReject:
			t.rejected++
			s.mu.Unlock()
			s.rejected.Add(1)
			s.invokeOnDrop(tenant, item, ErrQueueFull)
			return ErrQueueFull

		case OverflowDropOldest:
			old := t.q.pop()
			s.totalQueued--
			t.dropped++
			s.dropped.Add(1)
			evicted = &old
			goto admit

		case OverflowBlock:
			t.waiters++
			spaceCh := t.spaceCh
			s.mu.Unlock()

			select {
			case <-spaceCh:
			case <-s.closedCh:
				s.mu.Lock()
				t.waiters--
				s.maybeCleanupTenantLocked(t)
				s.mu.Unlock()
				return ErrSchedulerClosed
			case <-ctx.Done():
				s.mu.Lock()
				t.waiters--
				s.maybeCleanupTenantLocked(t)
				s.mu.Unlock()
				return ctx.Err()
			}

			s.mu.Lock()
			t.waiters--
		}
	}

admit:
	t.q.push(taskEntry[T, R]{
		item:   item,
		cost:   cost,
		waiter: waiter,
	})
	s.totalQueued++
	t.submitted++
	s.submitted.Add(1)
	if !t.active {
		t.needsQuantum = true
		s.active.pushBack(t)
	}
	s.workCond.Signal()
	s.mu.Unlock()

	if evicted != nil {
		if evicted.waiter != nil {
			evicted.waiter.err = ErrDropped
			close(evicted.waiter.done)
		}
		s.invokeOnDrop(tenant, evicted.item, ErrDropped)
	}

	return nil
}

func (s *Scheduler[K, T, R]) workerLoop() {
	defer s.workerWG.Done()

	for {
		t, entry, ok := s.acquireNextTask()
		if !ok {
			return
		}

		if entry.waiter != nil && entry.waiter.cancelled.Load() {
			s.skipped.Add(1)
			s.finishTask(t, entry.cost, true)
			continue
		}

		s.activeWorkers.Add(1)
		res, err, panicked := s.executeSafely(t.id, entry.item)
		s.activeWorkers.Add(-1)

		if panicked {
			s.panics.Add(1)
			s.errors.Add(1)
		} else if err != nil {
			s.errors.Add(1)
		}

		if entry.waiter != nil {
			entry.waiter.res = res
			entry.waiter.err = err
			close(entry.waiter.done)
		}

		s.finishTask(t, 0, false)
	}
}

func (s *Scheduler[K, T, R]) acquireNextTask() (*tenantState[K, T, R], taskEntry[T, R], bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for {
		if s.stoppedNow {
			return nil, taskEntry[T, R]{}, false
		}
		if s.closing && s.totalQueued == 0 {
			return nil, taskEntry[T, R]{}, false
		}

		if s.active.count > 0 {
			if t, entry, ok := s.dispatchDRRLocked(); ok {
				return t, entry, true
			}
		}

		s.workCond.Wait()
	}
}

// dispatchDRRLocked selects the next eligible task using Deficit Round-Robin (DRR).
// Must be called with s.mu held.
func (s *Scheduler[K, T, R]) dispatchDRRLocked() (*tenantState[K, T, R], taskEntry[T, R], bool) {
	// First scan up to active.count tenants without sleeping; if a tenant has a head task whose
	// cost exceeds a single quantum, it rotates to the back and accumulates deficit across rounds
	// as long as at least one tenant has available in-flight capacity.
	for s.active.count > 0 {
		dispatchableCandidate := false
		scanned := 0
		limit := s.active.count

		for scanned < limit {
			t := s.active.head
			if t.q.len() == 0 {
				t.deficit = 0
				t.needsQuantum = false
				s.active.remove(t)
				s.maybeCleanupTenantLocked(t)
				limit = s.active.count
				continue
			}

			if s.cfg.maxTenantInFlight > 0 && t.inFlight >= s.cfg.maxTenantInFlight {
				s.active.rotateFrontToBack()
				scanned++
				continue
			}

			dispatchableCandidate = true
			if t.needsQuantum {
				t.deficit += t.weight * s.cfg.baseQuantum
				t.needsQuantum = false
			}

			head := t.q.peek()
			if t.deficit >= head.cost {
				entry := t.q.pop()
				s.totalQueued--
				t.deficit -= entry.cost
				t.inFlight++
				s.dispatched.Add(1)

				if t.waiters > 0 {
					close(t.spaceCh)
					t.spaceCh = make(chan struct{})
				}

				if t.q.len() == 0 {
					t.deficit = 0
					t.needsQuantum = false
					s.active.remove(t)
				} else {
					nextCost := t.q.peek().cost
					atCap := s.cfg.maxTenantInFlight > 0 && t.inFlight >= s.cfg.maxTenantInFlight
					if t.deficit < nextCost {
						t.needsQuantum = true
						s.active.rotateFrontToBack()
					} else if atCap {
						s.active.rotateFrontToBack()
					}
				}

				return t, entry, true
			}

			// Deficit insufficient for head task: preserve remaining deficit and rotate for next round.
			t.needsQuantum = true
			s.active.rotateFrontToBack()
			scanned++
		}

		// Every active tenant is currently capped by maxTenantInFlight; wait for an in-flight completion.
		if !dispatchableCandidate {
			return nil, taskEntry[T, R]{}, false
		}

		// No candidate had enough deficit in this full pass. Fast-forward the minimum number of
		// whole DRR rounds needed for at least one dispatchable candidate to afford its head task,
		// keeping O(active.count) worst-case dispatch even for large task costs.
		minRounds := 0
		cur := s.active.head
		for i := 0; i < s.active.count && cur != nil; i++ {
			if cur.q.len() > 0 && (s.cfg.maxTenantInFlight == 0 || cur.inFlight < s.cfg.maxTenantInFlight) {
				quantum := cur.weight * s.cfg.baseQuantum
				needed := cur.q.peek().cost - cur.deficit
				if needed > 0 && quantum > 0 {
					rounds := (needed + quantum - 1) / quantum
					if minRounds == 0 || rounds < minRounds {
						minRounds = rounds
					}
				}
			}
			cur = cur.next
		}
		if minRounds > 1 {
			extraRounds := minRounds - 1
			cur = s.active.head
			for i := 0; i < s.active.count && cur != nil; i++ {
				if cur.q.len() > 0 && (s.cfg.maxTenantInFlight == 0 || cur.inFlight < s.cfg.maxTenantInFlight) {
					cur.deficit += extraRounds * cur.weight * s.cfg.baseQuantum
				}
				cur = cur.next
			}
		}
	}

	return nil, taskEntry[T, R]{}, false
}

func (s *Scheduler[K, T, R]) finishTask(t *tenantState[K, T, R], refundCost int, skipped bool) {
	s.mu.Lock()
	t.inFlight--
	if skipped && t.active && refundCost > 0 {
		t.deficit += refundCost
	}
	if !skipped {
		t.completed++
		s.completed.Add(1)
	}
	shouldWake := (t.active && t.q.len() > 0 && (s.cfg.maxTenantInFlight == 0 || t.inFlight < s.cfg.maxTenantInFlight)) ||
		(s.closing && s.totalQueued == 0)
	s.maybeCleanupTenantLocked(t)
	if shouldWake {
		s.workCond.Signal()
	}
	s.mu.Unlock()
}

func (s *Scheduler[K, T, R]) executeSafely(tenant K, item T) (res R, err error, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			var zero R
			res = zero
			err = &PanicError{
				Value: r,
				Stack: debug.Stack(),
			}
			panicked = true
		}
	}()
	res, err = s.fn(s.workerCtx, tenant, item)
	return res, err, false
}

func (s *Scheduler[K, T, R]) invokeOnDrop(tenant K, item T, reason error) {
	if s.cfg.onDrop != nil {
		s.cfg.onDrop(tenant, item, reason)
	}
}

// Shutdown initiates a graceful drain: rejects new submissions with ErrSchedulerClosed,
// drains all queued tasks, and waits until all workers finish or ctx expires.
func (s *Scheduler[K, T, R]) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if !s.closing {
		s.closing = true
		close(s.closedCh)
		s.workCond.Broadcast()
	}
	s.mu.Unlock()

	select {
	case <-s.doneCh:
		s.cancelWork()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ShutdownNow immediately cancels in-flight task contexts, evicts all pending queued tasks
// (failing blocked Execute waiters with ErrDropped), and waits for workers to exit.
func (s *Scheduler[K, T, R]) ShutdownNow() {
	type droppedItem struct {
		tenant K
		entry  taskEntry[T, R]
	}

	s.mu.Lock()
	if !s.closing {
		s.closing = true
		close(s.closedCh)
	}
	s.stoppedNow = true

	var dropped []droppedItem
	for _, t := range s.tenants {
		for t.q.len() > 0 {
			entry := t.q.pop()
			s.totalQueued--
			t.dropped++
			s.dropped.Add(1)
			dropped = append(dropped, droppedItem{tenant: t.id, entry: entry})
		}
		t.deficit = 0
		t.needsQuantum = false
		s.active.remove(t)
		s.maybeCleanupTenantLocked(t)
	}
	s.workCond.Broadcast()
	s.mu.Unlock()

	s.cancelWork()

	for _, d := range dropped {
		if d.entry.waiter != nil {
			d.entry.waiter.err = ErrDropped
			close(d.entry.waiter.done)
		}
		s.invokeOnDrop(d.tenant, d.entry.item, ErrDropped)
	}

	<-s.doneCh
}

// Stats returns a point-in-time global telemetry snapshot of the Scheduler.
func (s *Scheduler[K, T, R]) Stats() Stats {
	s.mu.Lock()
	pending := s.totalQueued
	activeTenants := s.active.count
	trackedTenants := len(s.tenants)
	closed := s.closing
	s.mu.Unlock()

	return Stats{
		Submitted:      s.submitted.Load(),
		Rejected:       s.rejected.Load(),
		Dropped:        s.dropped.Load(),
		Dispatched:     s.dispatched.Load(),
		Completed:      s.completed.Load(),
		Skipped:        s.skipped.Load(),
		Errors:         s.errors.Load(),
		Panics:         s.panics.Load(),
		ActiveWorkers:  s.activeWorkers.Load(),
		PendingTasks:   pending,
		ActiveTenants:  activeTenants,
		TrackedTenants: trackedTenants,
		IsClosed:       closed,
	}
}

// TenantStats returns a point-in-time telemetry snapshot for a specific tenant.
// Returns (TenantStats{}, false) if the tenant is not currently tracked.
func (s *Scheduler[K, T, R]) TenantStats(tenant K) (TenantStats, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tenants[tenant]
	if !ok {
		return TenantStats{}, false
	}
	return TenantStats{
		Weight:    t.weight,
		Deficit:   t.deficit,
		Pending:   t.q.len(),
		InFlight:  t.inFlight,
		Submitted: t.submitted,
		Rejected:  t.rejected,
		Dropped:   t.dropped,
		Completed: t.completed,
	}, true
}
