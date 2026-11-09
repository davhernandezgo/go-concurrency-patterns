package future

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// State represents the lifecycle state of an asynchronous Future.
type State uint32

const (
	// StatePending indicates the future computation is actively running or awaiting resolution.
	StatePending State = iota
	// StateFulfilled indicates the future completed successfully with a result value.
	StateFulfilled
	// StateRejected indicates the future failed with an error.
	StateRejected
	// StateCancelled indicates the future was cancelled before or during computation.
	StateCancelled
)

// String returns the human-readable string representation of the Future state.
func (s State) String() string {
	switch s {
	case StatePending:
		return "PENDING"
	case StateFulfilled:
		return "FULFILLED"
	case StateRejected:
		return "REJECTED"
	case StateCancelled:
		return "CANCELLED"
	default:
		return "UNKNOWN"
	}
}

var (
	// ErrFutureCancelled is returned when an operation is attempted on a cancelled future.
	ErrFutureCancelled = errors.New("future: execution cancelled")

	// ErrFutureTimeout is returned when waiting for a future exceeds the provided duration.
	ErrFutureTimeout = errors.New("future: execution timed out")

	// ErrEmptyFutures is returned when combinators receive an empty slice of futures.
	ErrEmptyFutures = errors.New("future: no futures provided")

	// ErrPromiseAlreadySettled is returned when attempting to resolve or reject an already settled promise.
	ErrPromiseAlreadySettled = errors.New("future: promise already settled")
)

// AggregateError represents a collection of errors when all futures in an Any combinator fail.
type AggregateError struct {
	Errors []error
}

// Error formats all underlying rejection errors into a readable string.
func (e *AggregateError) Error() string {
	if len(e.Errors) == 0 {
		return "future: aggregate error (empty)"
	}
	msgs := make([]string, len(e.Errors))
	for i, err := range e.Errors {
		if err != nil {
			msgs[i] = err.Error()
		} else {
			msgs[i] = "nil"
		}
	}
	return fmt.Sprintf("future: all %d futures rejected: [%s]", len(e.Errors), strings.Join(msgs, "; "))
}

// SettledResult represents the settled state, value, and error of an individual Future.
type SettledResult[T any] struct {
	State State
	Value T
	Err   error
}

// Future represents the eventual result of an asynchronous computation.
// It is thread-safe, memoizes its result upon completion, and allows multiple concurrent callers.
type Future[T any] struct {
	done   chan struct{}
	val    T
	err    error
	state  uint32 // atomic representation of State
	once   sync.Once
	cancel context.CancelFunc
}

// Promise provides write-side resolution or rejection capabilities for a corresponding Future.
type Promise[T any] struct {
	future *Future[T]
}

// NewPromise constructs a paired (Promise, Future).
// The producer resolves or rejects the Promise, while consumers listen or block on the Future.
func NewPromise[T any]() (*Promise[T], *Future[T]) {
	f := &Future[T]{
		done: make(chan struct{}),
	}
	atomic.StoreUint32(&f.state, uint32(StatePending))
	return &Promise[T]{future: f}, f
}

// Resolve fulfills the promise with the given value.
// It returns true if the promise was fulfilled, or false if it was already settled.
func (p *Promise[T]) Resolve(val T) bool {
	resolved := false
	p.future.once.Do(func() {
		p.future.val = val
		atomic.StoreUint32(&p.future.state, uint32(StateFulfilled))
		close(p.future.done)
		resolved = true
	})
	return resolved
}

// Reject transitions the promise to a rejected state with the given error.
// It returns true if the promise was rejected, or false if it was already settled.
func (p *Promise[T]) Reject(err error) bool {
	rejected := false
	p.future.once.Do(func() {
		p.future.err = err
		atomic.StoreUint32(&p.future.state, uint32(StateRejected))
		close(p.future.done)
		rejected = true
	})
	return rejected
}

// Future returns the read-only Future associated with this promise.
func (p *Promise[T]) Future() *Future[T] {
	return p.future
}

// Spawn executes a task in a background goroutine and returns a Future representing its outcome.
func Spawn[T any](ctx context.Context, task func(ctx context.Context) (T, error)) *Future[T] {
	childCtx, cancel := context.WithCancel(ctx)
	f := &Future[T]{
		done:   make(chan struct{}),
		cancel: cancel,
	}
	atomic.StoreUint32(&f.state, uint32(StatePending))

	go func() {
		defer cancel()

		if childCtx.Err() != nil {
			f.once.Do(func() {
				f.err = childCtx.Err()
				atomic.StoreUint32(&f.state, uint32(StateCancelled))
				close(f.done)
			})
			return
		}

		val, err := task(childCtx)
		f.once.Do(func() {
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					f.err = err
					atomic.StoreUint32(&f.state, uint32(StateCancelled))
				} else {
					f.err = err
					atomic.StoreUint32(&f.state, uint32(StateRejected))
				}
			} else {
				f.val = val
				atomic.StoreUint32(&f.state, uint32(StateFulfilled))
			}
			close(f.done)
		})
	}()

	return f
}

// Resolved returns a pre-completed, fulfilled Future with the given value.
func Resolved[T any](val T) *Future[T] {
	f := &Future[T]{
		done: make(chan struct{}),
		val:  val,
	}
	atomic.StoreUint32(&f.state, uint32(StateFulfilled))
	close(f.done)
	return f
}

// Rejected returns a pre-completed, rejected Future with the given error.
func Rejected[T any](err error) *Future[T] {
	f := &Future[T]{
		done: make(chan struct{}),
		err:  err,
	}
	atomic.StoreUint32(&f.state, uint32(StateRejected))
	close(f.done)
	return f
}

// Get blocks until the future computation completes or the provided context is cancelled.
// Once resolved, subsequent calls return the memoized result with zero contention.
func (f *Future[T]) Get(ctx context.Context) (T, error) {
	select {
	case <-f.done:
		return f.val, f.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}

// GetTimeout blocks until the future completes or the timeout duration expires.
func (f *Future[T]) GetTimeout(d time.Duration) (T, error) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	val, err := f.Get(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		return val, ErrFutureTimeout
	}
	return val, err
}

// Done returns a channel that is closed when the future has settled (fulfilled, rejected, or cancelled).
func (f *Future[T]) Done() <-chan struct{} {
	return f.done
}

// State returns the current lifecycle state of the future.
func (f *Future[T]) State() State {
	return State(atomic.LoadUint32(&f.state))
}

// IsCompleted reports whether the future has settled (fulfilled, rejected, or cancelled).
func (f *Future[T]) IsCompleted() bool {
	return f.State() != StatePending
}

// Cancel attempts to cancel the underlying task execution if it was created via Spawn.
func (f *Future[T]) Cancel() {
	if f.cancel != nil {
		f.cancel()
	}
	f.once.Do(func() {
		f.err = ErrFutureCancelled
		atomic.StoreUint32(&f.state, uint32(StateCancelled))
		close(f.done)
	})
}

// Result returns the value, error, and completion status without blocking.
func (f *Future[T]) Result() (T, error, bool) {
	select {
	case <-f.done:
		return f.val, f.err, true
	default:
		var zero T
		return zero, nil, false
	}
}

// Then chains an asynchronous transformation function onto the future.
// When f fulfills with value T, fn is invoked in a background goroutine to compute R.
// If f rejects with an error or is cancelled, the returned Future immediately propagates that state.
func Then[T, R any](f *Future[T], fn func(val T) (R, error)) *Future[R] {
	prom, nextFuture := NewPromise[R]()

	go func() {
		<-f.Done()
		if f.State() == StateCancelled {
			nextFuture.once.Do(func() {
				nextFuture.err = f.err
				atomic.StoreUint32(&nextFuture.state, uint32(StateCancelled))
				close(nextFuture.done)
			})
			return
		}

		if err := f.err; err != nil {
			prom.Reject(err)
			return
		}

		res, err := fn(f.val)
		if err != nil {
			prom.Reject(err)
		} else {
			prom.Resolve(res)
		}
	}()

	return nextFuture
}

// Catch attaches a failure recovery handler to the future.
// If f fulfills successfully, the value passes through untouched.
// If f rejects or is cancelled, recoveryFn is invoked to provide a fallback value or transformed error.
func Catch[T any](f *Future[T], recoveryFn func(err error) (T, error)) *Future[T] {
	prom, nextFuture := NewPromise[T]()

	go func() {
		<-f.Done()
		if f.err == nil {
			prom.Resolve(f.val)
			return
		}

		recoveredVal, err := recoveryFn(f.err)
		if err != nil {
			prom.Reject(err)
		} else {
			prom.Resolve(recoveredVal)
		}
	}()

	return nextFuture
}

// All waits for all provided futures to resolve successfully.
// If any future fails or is cancelled, All fails fast immediately with that error.
// The returned slice preserves the exact index order of the input futures.
func All[T any](ctx context.Context, futures ...*Future[T]) *Future[[]T] {
	if len(futures) == 0 {
		return Resolved([]T{})
	}

	prom, outFuture := NewPromise[[]T]()
	childCtx, cancel := context.WithCancel(ctx)
	outFuture.cancel = cancel

	results := make([]T, len(futures))
	var remaining atomic.Int64
	remaining.Store(int64(len(futures)))

	for i, f := range futures {
		idx := i
		future := f
		go func() {
			select {
			case <-future.Done():
				if future.err != nil {
					if prom.Reject(future.err) {
						cancel()
					}
					return
				}
				results[idx] = future.val
				if remaining.Add(-1) == 0 {
					prom.Resolve(results)
					cancel()
				}
			case <-childCtx.Done():
				prom.Reject(childCtx.Err())
			}
		}()
	}

	return outFuture
}

// Race returns a future that resolves or rejects with the outcome of the first settled future.
func Race[T any](ctx context.Context, futures ...*Future[T]) *Future[T] {
	if len(futures) == 0 {
		return Rejected[T](ErrEmptyFutures)
	}

	prom, outFuture := NewPromise[T]()
	childCtx, cancel := context.WithCancel(ctx)
	outFuture.cancel = cancel

	for _, f := range futures {
		future := f
		go func() {
			select {
			case <-future.Done():
				if future.err != nil {
					if prom.Reject(future.err) {
						cancel()
					}
				} else {
					if prom.Resolve(future.val) {
						cancel()
					}
				}
			case <-childCtx.Done():
				prom.Reject(childCtx.Err())
			}
		}()
	}

	return outFuture
}

// Any returns a future that resolves with the value of the first future that fulfills successfully.
// If all input futures reject, the returned future rejects with an *AggregateError containing all errors.
func Any[T any](ctx context.Context, futures ...*Future[T]) *Future[T] {
	if len(futures) == 0 {
		return Rejected[T](ErrEmptyFutures)
	}

	prom, outFuture := NewPromise[T]()
	childCtx, cancel := context.WithCancel(ctx)
	outFuture.cancel = cancel

	errs := make([]error, len(futures))
	var remaining atomic.Int64
	remaining.Store(int64(len(futures)))

	for i, f := range futures {
		idx := i
		future := f
		go func() {
			select {
			case <-future.Done():
				if future.err == nil {
					if prom.Resolve(future.val) {
						cancel()
					}
					return
				}
				errs[idx] = future.err
				if remaining.Add(-1) == 0 {
					prom.Reject(&AggregateError{Errors: errs})
					cancel()
				}
			case <-childCtx.Done():
				prom.Reject(childCtx.Err())
			}
		}()
	}

	return outFuture
}

// AllSettled waits for all futures to settle, regardless of whether they fulfilled or rejected.
// The returned slice preserves the exact order of the input futures.
func AllSettled[T any](ctx context.Context, futures ...*Future[T]) *Future[[]SettledResult[T]] {
	if len(futures) == 0 {
		return Resolved([]SettledResult[T]{})
	}

	prom, outFuture := NewPromise[[]SettledResult[T]]()
	childCtx, cancel := context.WithCancel(ctx)
	outFuture.cancel = cancel

	results := make([]SettledResult[T], len(futures))
	var remaining atomic.Int64
	remaining.Store(int64(len(futures)))

	for i, f := range futures {
		idx := i
		future := f
		go func() {
			select {
			case <-future.Done():
				results[idx] = SettledResult[T]{
					State: future.State(),
					Value: future.val,
					Err:   future.err,
				}
				if remaining.Add(-1) == 0 {
					prom.Resolve(results)
					cancel()
				}
			case <-childCtx.Done():
				prom.Reject(childCtx.Err())
			}
		}()
	}

	return outFuture
}
