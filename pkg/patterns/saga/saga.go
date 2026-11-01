package saga

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrEmptySaga is returned when Execute is called on a Saga coordinator with no configured steps.
	ErrEmptySaga = errors.New("saga: coordinator has no steps to execute")

	// ErrActionFailed indicates that a forward step action returned an error.
	ErrActionFailed = errors.New("saga: forward step action failed")

	// ErrCompensationFailed indicates that one or more compensation actions failed during rollback.
	ErrCompensationFailed = errors.New("saga: compensation step failed during rollback")

	// ErrContextCancelled indicates that execution was aborted because the context was cancelled.
	ErrContextCancelled = errors.New("saga: execution context was cancelled")
)

// StepStatus indicates the current execution or rollback state of an individual step.
type StepStatus string

const (
	StatusPending            StepStatus = "PENDING"
	StatusExecuting          StepStatus = "EXECUTING"
	StatusCompleted          StepStatus = "COMPLETED"
	StatusFailed             StepStatus = "FAILED"
	StatusCompensating       StepStatus = "COMPENSATING"
	StatusCompensated        StepStatus = "COMPENSATED"
	StatusCompensationFailed StepStatus = "COMPENSATION_FAILED"
	StatusSkipped            StepStatus = "SKIPPED"
)

// Step represents an individual forward operation and its corresponding compensating transaction.
type Step[T any] struct {
	Name       string
	Action     func(ctx context.Context, state *T) error
	Compensate func(ctx context.Context, state *T) error
	Timeout    time.Duration
}

// NewStep constructs an individual Saga step with a forward action and a reverse compensation handler.
// The compensate handler may be nil if the step requires no compensation (e.g. read-only checks).
func NewStep[T any](
	name string,
	action func(ctx context.Context, state *T) error,
	compensate func(ctx context.Context, state *T) error,
) Step[T] {
	return Step[T]{
		Name:       name,
		Action:     action,
		Compensate: compensate,
	}
}

// WithTimeout sets a step-specific execution timeout.
func (s Step[T]) WithTimeout(d time.Duration) Step[T] {
	s.Timeout = d
	return s
}

// StepLog records the lifecycle, duration, and status of a step execution for distributed tracing and auditing.
type StepLog struct {
	Name      string
	Status    StepStatus
	StartTime time.Time
	Duration  time.Duration
	Err       error
}

// Result encapsulates the overall outcome of the saga transaction, including state, journals, and rollback status.
type Result[T any] struct {
	State       *T
	Successful  bool
	Compensated bool
	Duration    time.Duration
	Logs        []StepLog
	Err         error
}

// SagaError details which step failed and the exact status of all compensation handlers during rollback.
type SagaError struct {
	RootErr            error
	FailedStep         string
	CompensationErrors map[string]error
	SuccessfullyRolled []string
}

func (e *SagaError) Error() string {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("saga: step '%s' failed: %v", e.FailedStep, e.RootErr))
	if len(e.SuccessfullyRolled) > 0 {
		sb.WriteString(fmt.Sprintf(" [compensated: %s]", strings.Join(e.SuccessfullyRolled, ", ")))
	}
	if len(e.CompensationErrors) > 0 {
		sb.WriteString(" [compensation errors: ")
		first := true
		for name, err := range e.CompensationErrors {
			if !first {
				sb.WriteString("; ")
			}
			sb.WriteString(fmt.Sprintf("%s: %v", name, err))
			first = false
		}
		sb.WriteString("]")
	}
	return sb.String()
}

func (e *SagaError) Unwrap() []error {
	errs := make([]error, 0, 1+len(e.CompensationErrors))
	if e.RootErr != nil {
		errs = append(errs, e.RootErr)
	}
	for _, err := range e.CompensationErrors {
		errs = append(errs, err)
	}
	return errs
}

// Observer receives lifecycle notifications during the saga forward and compensating stages.
type Observer[T any] interface {
	OnStepStart(name string, state *T)
	OnStepSuccess(name string, state *T, duration time.Duration)
	OnStepFailure(name string, state *T, err error, duration time.Duration)
	OnCompensateStart(name string, state *T)
	OnCompensateSuccess(name string, state *T, duration time.Duration)
	OnCompensateFailure(name string, state *T, err error, duration time.Duration)
}

// NoopObserver provides default empty implementations of the Observer interface.
type NoopObserver[T any] struct{}

func (NoopObserver[T]) OnStepStart(string, *T)                               {}
func (NoopObserver[T]) OnStepSuccess(string, *T, time.Duration)              {}
func (NoopObserver[T]) OnStepFailure(string, *T, error, time.Duration)       {}
func (NoopObserver[T]) OnCompensateStart(string, *T)                         {}
func (NoopObserver[T]) OnCompensateSuccess(string, *T, time.Duration)        {}
func (NoopObserver[T]) OnCompensateFailure(string, *T, error, time.Duration) {}

// Config contains runtime configuration parameters for the Saga Coordinator.
type Config[T any] struct {
	DefaultStepTimeout          time.Duration
	RollbackTimeout             time.Duration
	CompensationRetries         int
	CompensationRetryBackoff    time.Duration
	ContinueOnCompensationError bool
	Observer                    Observer[T]
}

// Option configures a Coordinator instance.
type Option[T any] func(*Coordinator[T])

// WithDefaultStepTimeout sets the fallback timeout for steps without a specific timeout configured.
func WithDefaultStepTimeout[T any](d time.Duration) Option[T] {
	return func(c *Coordinator[T]) {
		c.cfg.DefaultStepTimeout = d
	}
}

// WithRollbackTimeout sets the deadline for executing all compensating rollback transactions.
// Defaults to 30 seconds to ensure graceful recovery even if caller context was cancelled.
func WithRollbackTimeout[T any](d time.Duration) Option[T] {
	return func(c *Coordinator[T]) {
		c.cfg.RollbackTimeout = d
	}
}

// WithCompensationRetries sets the maximum retry attempts and backoff duration for failed compensations.
func WithCompensationRetries[T any](retries int, backoff time.Duration) Option[T] {
	return func(c *Coordinator[T]) {
		c.cfg.CompensationRetries = retries
		c.cfg.CompensationRetryBackoff = backoff
	}
}

// WithContinueOnCompensationError configures whether rollback continues attempting remaining steps
// if one compensating transaction encounters an error. Defaults to true.
func WithContinueOnCompensationError[T any](continueOnError bool) Option[T] {
	return func(c *Coordinator[T]) {
		c.cfg.ContinueOnCompensationError = continueOnError
	}
}

// WithObserver attaches an observability hook to receive real-time saga events.
func WithObserver[T any](obs Observer[T]) Option[T] {
	return func(c *Coordinator[T]) {
		if obs != nil {
			c.cfg.Observer = obs
		}
	}
}

// Stats provides atomic telemetry snapshots of saga executions.
type Stats struct {
	TotalSagas           uint64
	SuccessfulSagas      uint64
	CompensatedSagas     uint64
	FailedCompensations  uint64
	TotalExecutionTimeNs int64
}

type stepGroup[T any] struct {
	isConcurrent bool
	steps        []Step[T]
}

// Coordinator orchestrates distributed transactions using the Saga pattern.
// It manages sequential steps, concurrent step groups, automatic LIFO compensation rollback,
// retry policies, and atomic observability telemetry.
type Coordinator[T any] struct {
	cfg    Config[T]
	groups []stepGroup[T]

	totalSagas          atomic.Uint64
	successfulSagas     atomic.Uint64
	compensatedSagas    atomic.Uint64
	failedCompensations atomic.Uint64
	totalExecTimeNs     atomic.Int64
}

// New initializes a new Saga Coordinator with the provided functional options.
func New[T any](opts ...Option[T]) *Coordinator[T] {
	c := &Coordinator[T]{
		cfg: Config[T]{
			DefaultStepTimeout:          0,
			RollbackTimeout:             30 * time.Second,
			CompensationRetries:         2,
			CompensationRetryBackoff:    5 * time.Millisecond,
			ContinueOnCompensationError: true,
			Observer:                    NoopObserver[T]{},
		},
		groups: make([]stepGroup[T], 0),
	}

	for _, opt := range opts {
		opt(c)
	}

	return c
}

// AddStep appends a single sequential forward step to the saga pipeline.
func (c *Coordinator[T]) AddStep(step Step[T]) *Coordinator[T] {
	c.groups = append(c.groups, stepGroup[T]{
		isConcurrent: false,
		steps:        []Step[T]{step},
	})
	return c
}

// AddConcurrentSteps appends a group of independent steps that execute simultaneously.
// If any step in the concurrent group fails, in-flight siblings are cancelled, and all
// completed steps across the saga are rolled back in reverse order.
func (c *Coordinator[T]) AddConcurrentSteps(steps ...Step[T]) *Coordinator[T] {
	if len(steps) == 0 {
		return c
	}
	c.groups = append(c.groups, stepGroup[T]{
		isConcurrent: true,
		steps:        steps,
	})
	return c
}

// Execute runs the complete saga pipeline against the supplied state pointer.
// If all forward steps succeed, a successful Result is returned.
// If any step fails or the context is cancelled, the coordinator halts forward execution
// and rolls back all previously completed steps in reverse (LIFO) order.
func (c *Coordinator[T]) Execute(ctx context.Context, state *T) (Result[T], error) {
	startTime := time.Now()
	c.totalSagas.Add(1)

	if ctx == nil {
		ctx = context.Background()
	}

	if len(c.groups) == 0 {
		return Result[T]{
			State:      state,
			Successful: false,
			Duration:   time.Since(startTime),
			Err:        ErrEmptySaga,
		}, ErrEmptySaga
	}

	var (
		logs           = make([]StepLog, 0)
		completedSteps = make([]Step[T], 0)
		sagaErr        *SagaError
	)

	// Execute forward steps
forwardLoop:
	for _, group := range c.groups {
		if err := ctx.Err(); err != nil {
			sagaErr = &SagaError{
				RootErr:    fmt.Errorf("%w: %v", ErrContextCancelled, err),
				FailedStep: "context_check",
			}
			break forwardLoop
		}

		if !group.isConcurrent {
			step := group.steps[0]
			logEntry, err := c.executeStep(ctx, step, state)
			logs = append(logs, logEntry)

			if err != nil {
				sagaErr = &SagaError{
					RootErr:    err,
					FailedStep: step.Name,
				}
				break forwardLoop
			}

			completedSteps = append(completedSteps, step)
		} else {
			// Concurrent step execution
			groupLogs, groupCompleted, groupErr, failedStepName := c.executeConcurrentGroup(ctx, group.steps, state)
			logs = append(logs, groupLogs...)
			completedSteps = append(completedSteps, groupCompleted...)

			if groupErr != nil {
				sagaErr = &SagaError{
					RootErr:    groupErr,
					FailedStep: failedStepName,
				}
				break forwardLoop
			}
		}
	}

	duration := time.Since(startTime)
	c.totalExecTimeNs.Add(duration.Nanoseconds())

	// Happy path: All steps succeeded
	if sagaErr == nil {
		c.successfulSagas.Add(1)
		return Result[T]{
			State:       state,
			Successful:  true,
			Compensated: false,
			Duration:    duration,
			Logs:        logs,
			Err:         nil,
		}, nil
	}

	// Failure path: Trigger compensating transactions in reverse (LIFO) order
	c.compensatedSagas.Add(1)
	sagaErr.CompensationErrors = make(map[string]error)
	sagaErr.SuccessfullyRolled = make([]string, 0, len(completedSteps))

	// Compensate using an independent non-cancelled context with a rollback deadline
	rollbackCtx := context.WithoutCancel(ctx)
	if c.cfg.RollbackTimeout > 0 {
		var cancel context.CancelFunc
		rollbackCtx, cancel = context.WithTimeout(rollbackCtx, c.cfg.RollbackTimeout)
		defer cancel()
	}

	// Rollback in reverse order
	for i := len(completedSteps) - 1; i >= 0; i-- {
		step := completedSteps[i]
		if step.Compensate == nil {
			// Read-only step, no compensation needed
			continue
		}

		compLog, compErr := c.compensateStep(rollbackCtx, step, state)
		logs = append(logs, compLog)

		if compErr != nil {
			c.failedCompensations.Add(1)
			sagaErr.CompensationErrors[step.Name] = compErr
			if !c.cfg.ContinueOnCompensationError {
				break
			}
		} else {
			sagaErr.SuccessfullyRolled = append(sagaErr.SuccessfullyRolled, step.Name)
		}
	}

	return Result[T]{
		State:       state,
		Successful:  false,
		Compensated: len(sagaErr.CompensationErrors) == 0,
		Duration:    duration,
		Logs:        logs,
		Err:         sagaErr,
	}, sagaErr
}

func (c *Coordinator[T]) executeStep(ctx context.Context, step Step[T], state *T) (StepLog, error) {
	stepStart := time.Now()
	c.cfg.Observer.OnStepStart(step.Name, state)

	stepTimeout := step.Timeout
	if stepTimeout <= 0 {
		stepTimeout = c.cfg.DefaultStepTimeout
	}

	stepCtx := ctx
	var cancel context.CancelFunc
	if stepTimeout > 0 {
		stepCtx, cancel = context.WithTimeout(ctx, stepTimeout)
		defer cancel()
	}

	err := step.Action(stepCtx, state)
	stepDuration := time.Since(stepStart)

	if err != nil {
		c.cfg.Observer.OnStepFailure(step.Name, state, err, stepDuration)
		return StepLog{
			Name:      step.Name,
			Status:    StatusFailed,
			StartTime: stepStart,
			Duration:  stepDuration,
			Err:       err,
		}, err
	}

	c.cfg.Observer.OnStepSuccess(step.Name, state, stepDuration)
	return StepLog{
		Name:      step.Name,
		Status:    StatusCompleted,
		StartTime: stepStart,
		Duration:  stepDuration,
		Err:       nil,
	}, nil
}

func (c *Coordinator[T]) executeConcurrentGroup(
	ctx context.Context,
	steps []Step[T],
	state *T,
) ([]StepLog, []Step[T], error, string) {
	type stepResult struct {
		step     Step[T]
		logEntry StepLog
		err      error
	}

	groupCtx, groupCancel := context.WithCancel(ctx)
	defer groupCancel()

	results := make([]stepResult, len(steps))
	var wg sync.WaitGroup
	var once sync.Once
	var firstErr error
	var firstFailedName string

	for i, step := range steps {
		wg.Add(1)
		go func(idx int, s Step[T]) {
			defer wg.Done()

			entry, err := c.executeStep(groupCtx, s, state)
			results[idx] = stepResult{
				step:     s,
				logEntry: entry,
				err:      err,
			}

			if err != nil {
				once.Do(func() {
					firstErr = err
					firstFailedName = s.Name
					groupCancel() // Cancel remaining sibling tasks in the concurrent group
				})
			}
		}(i, step)
	}

	wg.Wait()

	logs := make([]StepLog, len(steps))
	completed := make([]Step[T], 0, len(steps))

	for i, res := range results {
		logs[i] = res.logEntry
		if res.err == nil {
			completed = append(completed, res.step)
		}
	}

	return logs, completed, firstErr, firstFailedName
}

func (c *Coordinator[T]) compensateStep(ctx context.Context, step Step[T], state *T) (StepLog, error) {
	compStart := time.Now()
	c.cfg.Observer.OnCompensateStart(step.Name, state)

	var lastErr error
	maxAttempts := 1 + c.cfg.CompensationRetries
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			lastErr = fmt.Errorf("%w: %v", ErrContextCancelled, ctxErr)
			break
		}

		lastErr = step.Compensate(ctx, state)
		if lastErr == nil {
			break
		}

		if attempt < maxAttempts && c.cfg.CompensationRetryBackoff > 0 {
			select {
			case <-time.After(c.cfg.CompensationRetryBackoff):
			case <-ctx.Done():
				lastErr = ctx.Err()
				break
			}
		}
	}

	duration := time.Since(compStart)
	if lastErr != nil {
		c.cfg.Observer.OnCompensateFailure(step.Name, state, lastErr, duration)
		return StepLog{
			Name:      step.Name,
			Status:    StatusCompensationFailed,
			StartTime: compStart,
			Duration:  duration,
			Err:       lastErr,
		}, lastErr
	}

	c.cfg.Observer.OnCompensateSuccess(step.Name, state, duration)
	return StepLog{
		Name:      step.Name,
		Status:    StatusCompensated,
		StartTime: compStart,
		Duration:  duration,
		Err:       nil,
	}, nil
}

// Stats returns a point-in-time snapshot of the coordinator's operational metrics.
func (c *Coordinator[T]) Stats() Stats {
	return Stats{
		TotalSagas:           c.totalSagas.Load(),
		SuccessfulSagas:      c.successfulSagas.Load(),
		CompensatedSagas:     c.compensatedSagas.Load(),
		FailedCompensations:  c.failedCompensations.Load(),
		TotalExecutionTimeNs: c.totalExecTimeNs.Load(),
	}
}
