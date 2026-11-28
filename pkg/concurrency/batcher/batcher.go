package batcher

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// BatchFunc processes a coalesced slice of items and returns one result per item in matching order.
// If an error is returned, it is propagated to every caller awaiting results in that batch.
type BatchFunc[T any, R any] func(ctx context.Context, items []T) ([]R, error)

// VoidBatchFunc processes a coalesced slice of items without per-item return values.
type VoidBatchFunc[T any] func(ctx context.Context, items []T) error

type flushTrigger uint8

const (
	flushTriggerNone flushTrigger = iota
	flushTriggerSize
	flushTriggerWeight
	flushTriggerTimer
	flushTriggerManual
	flushTriggerShutdown
)

type executeWaiter[R any] struct {
	done      chan struct{}
	res       R
	err       error
	cancelled atomic.Bool
}

type entry[T any, R any] struct {
	seq    uint64
	item   T
	weight int
	waiter *executeWaiter[R]
}

type flushReq struct {
	targetSeq uint64
	resp      chan []chan struct{}
}

type poppedBatch[T any, R any] struct {
	id         uint64
	done       chan struct{}
	items      []T
	waiters    []*executeWaiter[R]
	hasWaiters bool
}

// Batcher coalesces concurrent individual operations into size-, weight-, or time-bounded batches
// (Group Commit / Micro-Batching) with bounded backpressure, panic isolation, and graceful drain.
type Batcher[T any, R any] struct {
	cfg     config[T]
	fn      BatchFunc[T, R]
	baseCtx context.Context

	mu         sync.Mutex
	q          ringQueue[entry[T, R]]
	qWeight    int
	enqueueSeq uint64
	poppedSeq  uint64
	nextBatch  uint64
	inFlight   map[uint64]chan struct{}
	flushReqs  []*flushReq
	spaceCh    chan struct{}
	closing    bool

	notifyCh chan struct{}
	closedCh chan struct{}
	doneCh   chan struct{}
	sem      chan struct{}
	flushWG  sync.WaitGroup

	submitted       atomic.Uint64
	rejected        atomic.Uint64
	dropped         atomic.Uint64
	batchesFlushed  atomic.Uint64
	itemsProcessed  atomic.Uint64
	sizeFlushes     atomic.Uint64
	weightFlushes   atomic.Uint64
	timerFlushes    atomic.Uint64
	manualFlushes   atomic.Uint64
	shutdownFlushes atomic.Uint64
	flushErrors     atomic.Uint64
	panics          atomic.Uint64
	activeFlushes   atomic.Int64
}

// New constructs and starts a new Batcher using fn to process coalesced batches.
func New[T any, R any](fn BatchFunc[T, R], opts ...Option[T, R]) (*Batcher[T, R], error) {
	if fn == nil {
		return nil, fmt.Errorf("%w: batch function must not be nil", ErrInvalidConfig)
	}
	cfg := defaultConfig[T]()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	b := &Batcher[T, R]{
		cfg:      cfg,
		fn:       fn,
		baseCtx:  context.Background(),
		q:        newRingQueue[entry[T, R]](cfg.maxBatchSize, cfg.maxQueueSize),
		inFlight: make(map[uint64]chan struct{}),
		spaceCh:  make(chan struct{}),
		notifyCh: make(chan struct{}, 1),
		closedCh: make(chan struct{}),
		doneCh:   make(chan struct{}),
		sem:      make(chan struct{}, cfg.maxConcurrentFlushes),
	}

	go b.loop()
	return b, nil
}

// NewAsync constructs a Batcher optimized for fire-and-forget batch sinks where per-item
// return values are unnecessary. Callers can use Submit, TrySubmit, or Execute (yielding struct{}{}).
func NewAsync[T any](fn VoidBatchFunc[T], opts ...Option[T, struct{}]) (*Batcher[T, struct{}], error) {
	if fn == nil {
		return nil, fmt.Errorf("%w: batch function must not be nil", ErrInvalidConfig)
	}
	wrapped := func(ctx context.Context, items []T) ([]struct{}, error) {
		if err := fn(ctx, items); err != nil {
			return nil, err
		}
		return make([]struct{}, len(items)), nil
	}
	return New[T, struct{}](wrapped, opts...)
}

// Execute enqueues item into the pending batch and blocks until the batch containing it
// finishes flushing, ctx expires, or the item is evicted under OverflowDropOldest.
func (b *Batcher[T, R]) Execute(ctx context.Context, item T) (R, error) {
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
	if err := b.enqueue(ctx, item, w, false); err != nil {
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

// Submit enqueues item asynchronously using the configured OverflowStrategy and respects ctx
// cancellation while waiting for queue space under OverflowBlock.
func (b *Batcher[T, R]) Submit(ctx context.Context, item T) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return b.enqueue(ctx, item, nil, false)
}

// TrySubmit attempts to enqueue item without blocking even when OverflowBlock is configured.
// If the queue is full under OverflowBlock or OverflowReject, ErrQueueFull is returned.
func (b *Batcher[T, R]) TrySubmit(item T) error {
	return b.enqueue(context.Background(), item, nil, true)
}

func (b *Batcher[T, R]) enqueue(ctx context.Context, item T, waiter *executeWaiter[R], nonBlocking bool) error {
	weight := 0
	if b.cfg.sizer != nil {
		weight = b.cfg.sizer(item)
		if weight < 0 {
			weight = 0
		}
		if b.cfg.maxBatchWeight > 0 && weight > b.cfg.maxBatchWeight {
			b.rejected.Add(1)
			b.invokeOnDrop(item, ErrItemTooLarge)
			return ErrItemTooLarge
		}
	}

	var evicted *entry[T, R]

	b.mu.Lock()
	for {
		if b.closing {
			b.mu.Unlock()
			return ErrBatcherClosed
		}
		if b.q.len() < b.cfg.maxQueueSize {
			break
		}

		strategy := b.cfg.overflow
		if nonBlocking && strategy == OverflowBlock {
			strategy = OverflowReject
		}

		switch strategy {
		case OverflowReject:
			b.mu.Unlock()
			b.rejected.Add(1)
			b.invokeOnDrop(item, ErrQueueFull)
			return ErrQueueFull

		case OverflowDropOldest:
			old, ok := b.q.popFront()
			if ok {
				b.qWeight -= old.weight
				b.dropped.Add(1)
				evicted = &old
			}
			// Space freed; exit wait loop and admit the new item.
			goto admit

		case OverflowBlock:
			spaceCh := b.spaceCh
			b.mu.Unlock()

			select {
			case <-spaceCh:
			case <-b.closedCh:
				return ErrBatcherClosed
			case <-ctx.Done():
				return ctx.Err()
			}

			b.mu.Lock()
		}
	}

admit:
	b.enqueueSeq++
	b.q.push(entry[T, R]{
		seq:    b.enqueueSeq,
		item:   item,
		weight: weight,
		waiter: waiter,
	})
	b.qWeight += weight
	b.submitted.Add(1)
	b.mu.Unlock()

	if evicted != nil {
		if evicted.waiter != nil {
			evicted.waiter.err = ErrDropped
			close(evicted.waiter.done)
		}
		b.invokeOnDrop(evicted.item, ErrDropped)
	}

	b.signalNotify()
	return nil
}

// Flush forces all currently pending items to be dispatched and waits until those batches
// (and any already in-flight batches) complete, or until ctx is cancelled.
func (b *Batcher[T, R]) Flush(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	b.mu.Lock()
	if b.closing {
		b.mu.Unlock()
		select {
		case <-b.doneCh:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if b.q.len() == 0 && len(b.inFlight) == 0 {
		b.mu.Unlock()
		return nil
	}

	req := &flushReq{
		targetSeq: b.enqueueSeq,
		resp:      make(chan []chan struct{}, 1),
	}
	b.flushReqs = append(b.flushReqs, req)
	b.mu.Unlock()

	b.signalNotify()

	var chans []chan struct{}
	select {
	case chans = <-req.resp:
	case <-b.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}

	for _, ch := range chans {
		select {
		case <-ch:
		case <-b.doneCh:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// Shutdown stops accepting new submissions, flushes all remaining buffered items,
// and waits until all active flushes complete or ctx expires.
func (b *Batcher[T, R]) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	b.mu.Lock()
	if !b.closing {
		b.closing = true
		close(b.closedCh)
	}
	b.mu.Unlock()

	b.signalNotify()

	select {
	case <-b.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats returns a point-in-time snapshot of Batcher telemetry and queue state.
func (b *Batcher[T, R]) Stats() Stats {
	b.mu.Lock()
	pending := b.q.len()
	closed := b.closing
	b.mu.Unlock()

	return Stats{
		Submitted:       b.submitted.Load(),
		Rejected:        b.rejected.Load(),
		Dropped:         b.dropped.Load(),
		BatchesFlushed:  b.batchesFlushed.Load(),
		ItemsProcessed:  b.itemsProcessed.Load(),
		SizeFlushes:     b.sizeFlushes.Load(),
		WeightFlushes:   b.weightFlushes.Load(),
		TimerFlushes:    b.timerFlushes.Load(),
		ManualFlushes:   b.manualFlushes.Load(),
		ShutdownFlushes: b.shutdownFlushes.Load(),
		FlushErrors:     b.flushErrors.Load(),
		Panics:          b.panics.Load(),
		ActiveFlushes:   b.activeFlushes.Load(),
		PendingItems:    pending,
		IsClosed:        closed,
	}
}

func (b *Batcher[T, R]) signalNotify() {
	select {
	case b.notifyCh <- struct{}{}:
	default:
	}
}

func (b *Batcher[T, R]) invokeOnDrop(item T, reason error) {
	if b.cfg.onDrop != nil {
		b.cfg.onDrop(item, reason)
	}
}

func (b *Batcher[T, R]) loop() {
	defer close(b.doneCh)

	var timer *time.Timer
	var timerCh <-chan time.Time
	var timerRunning bool

	stopTimer := func() {
		if timerRunning && timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerRunning = false
			timerCh = nil
		}
	}
	defer stopTimer()

	for {
		b.mu.Lock()
		b.resolveFlushReqsLocked()

		qLen := b.q.len()
		closing := b.closing

		if closing && qLen == 0 {
			b.mu.Unlock()
			stopTimer()
			b.flushWG.Wait()
			return
		}

		trigger := b.readyTriggerLocked(qLen, closing)
		if trigger != flushTriggerNone {
			b.mu.Unlock()
			stopTimer()

			b.sem <- struct{}{}

			b.mu.Lock()
			// Re-evaluate trigger after waiting on sem in case more items coalesced.
			if finalTrigger := b.readyTriggerLocked(b.q.len(), b.closing); finalTrigger != flushTriggerNone {
				trigger = finalTrigger
			}
			batch := b.popBatchLocked()
			b.resolveFlushReqsLocked()
			b.mu.Unlock()

			if len(batch.items) == 0 {
				<-b.sem
				continue
			}

			b.dispatchBatch(batch, trigger)
			continue
		}

		if qLen > 0 && b.cfg.maxWait > 0 && !timerRunning {
			if timer == nil {
				timer = time.NewTimer(b.cfg.maxWait)
			} else {
				timer.Reset(b.cfg.maxWait)
			}
			timerCh = timer.C
			timerRunning = true
		} else if qLen == 0 {
			stopTimer()
		}
		b.mu.Unlock()

		select {
		case <-b.notifyCh:
		case <-timerCh:
			timerRunning = false
			timerCh = nil

			b.sem <- struct{}{}

			b.mu.Lock()
			actualTrigger := b.readyTriggerLocked(b.q.len(), b.closing)
			if actualTrigger == flushTriggerNone {
				actualTrigger = flushTriggerTimer
			}
			batch := b.popBatchLocked()
			b.resolveFlushReqsLocked()
			b.mu.Unlock()

			if len(batch.items) == 0 {
				<-b.sem
				continue
			}

			b.dispatchBatch(batch, actualTrigger)
		}
	}
}

func (b *Batcher[T, R]) readyTriggerLocked(qLen int, closing bool) flushTrigger {
	if qLen == 0 {
		return flushTriggerNone
	}
	if closing {
		return flushTriggerShutdown
	}
	if len(b.flushReqs) > 0 {
		return flushTriggerManual
	}
	if qLen >= b.cfg.maxBatchSize {
		return flushTriggerSize
	}
	if b.cfg.maxBatchWeight > 0 && b.qWeight >= b.cfg.maxBatchWeight {
		return flushTriggerWeight
	}
	if b.cfg.maxWait == 0 {
		return flushTriggerSize
	}
	return flushTriggerNone
}

func (b *Batcher[T, R]) popBatchLocked() poppedBatch[T, R] {
	var batch poppedBatch[T, R]
	batchWeight := 0
	poppedAny := false

	for len(batch.items) < b.cfg.maxBatchSize {
		front, ok := b.q.peekFront()
		if !ok {
			break
		}

		// Cancelled Execute entries are skipped without consuming batch capacity.
		if front.waiter != nil && front.waiter.cancelled.Load() {
			b.q.popFront()
			b.qWeight -= front.weight
			b.poppedSeq = front.seq
			poppedAny = true
			continue
		}

		if b.cfg.maxBatchWeight > 0 && len(batch.items) > 0 && batchWeight+front.weight > b.cfg.maxBatchWeight {
			break
		}

		b.q.popFront()
		b.qWeight -= front.weight
		b.poppedSeq = front.seq
		poppedAny = true

		if batch.items == nil {
			capHint := b.cfg.maxBatchSize
			if qRem := b.q.len() + 1; qRem < capHint {
				capHint = qRem
			}
			batch.items = make([]T, 0, capHint)
		}
		batch.items = append(batch.items, front.item)
		batchWeight += front.weight

		if front.waiter != nil {
			if !batch.hasWaiters {
				batch.waiters = make([]*executeWaiter[R], len(batch.items)-1, cap(batch.items))
				batch.hasWaiters = true
			}
			batch.waiters = append(batch.waiters, front.waiter)
		} else if batch.hasWaiters {
			batch.waiters = append(batch.waiters, nil)
		}
	}

	if poppedAny {
		close(b.spaceCh)
		b.spaceCh = make(chan struct{})
	}

	if len(batch.items) > 0 {
		b.nextBatch++
		batch.id = b.nextBatch
		batch.done = make(chan struct{})
		b.inFlight[batch.id] = batch.done
	}

	return batch
}

func (b *Batcher[T, R]) resolveFlushReqsLocked() {
	if len(b.flushReqs) == 0 {
		return
	}
	remaining := b.flushReqs[:0]
	for _, req := range b.flushReqs {
		if b.poppedSeq >= req.targetSeq || b.q.len() == 0 {
			chans := make([]chan struct{}, 0, len(b.inFlight))
			for _, ch := range b.inFlight {
				chans = append(chans, ch)
			}
			req.resp <- chans
		} else {
			remaining = append(remaining, req)
		}
	}
	clear(b.flushReqs[len(remaining):])
	b.flushReqs = remaining
}

func (b *Batcher[T, R]) dispatchBatch(batch poppedBatch[T, R], trigger flushTrigger) {
	switch trigger {
	case flushTriggerSize:
		b.sizeFlushes.Add(1)
	case flushTriggerWeight:
		b.weightFlushes.Add(1)
	case flushTriggerTimer:
		b.timerFlushes.Add(1)
	case flushTriggerManual:
		b.manualFlushes.Add(1)
	case flushTriggerShutdown:
		b.shutdownFlushes.Add(1)
	}

	b.activeFlushes.Add(1)
	b.flushWG.Add(1)

	go func() {
		defer func() {
			b.activeFlushes.Add(-1)
			b.mu.Lock()
			delete(b.inFlight, batch.id)
			close(batch.done)
			b.mu.Unlock()
			<-b.sem
			b.flushWG.Done()
		}()

		results, err := b.invokeSafe(batch.items)
		b.batchesFlushed.Add(1)
		b.itemsProcessed.Add(uint64(len(batch.items)))
		if err != nil {
			b.flushErrors.Add(1)
		}

		if !batch.hasWaiters {
			return
		}

		if err != nil {
			for _, w := range batch.waiters {
				if w != nil {
					w.err = err
					close(w.done)
				}
			}
			return
		}

		if len(results) != len(batch.items) {
			for _, w := range batch.waiters {
				if w != nil {
					w.err = ErrResultMismatch
					close(w.done)
				}
			}
			return
		}

		for i, w := range batch.waiters {
			if w != nil {
				w.res = results[i]
				close(w.done)
			}
		}
	}()
}

func (b *Batcher[T, R]) invokeSafe(items []T) (results []R, err error) {
	defer func() {
		if r := recover(); r != nil {
			b.panics.Add(1)
			err = &PanicError{
				Value: r,
				Stack: debug.Stack(),
			}
		}
	}()
	return b.fn(b.baseCtx, items)
}
