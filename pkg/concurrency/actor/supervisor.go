package actor

import (
	"fmt"
	"time"
)

// Directive represents the supervision action taken when an actor fails or panics.
type Directive uint8

const (
	// DirectiveResume ignores the failure and continues processing messages with existing state.
	DirectiveResume Directive = iota

	// DirectiveRestart resets the actor state via its BehaviorFactory and resumes processing.
	DirectiveRestart

	// DirectiveStop permanently terminates the failing actor.
	DirectiveStop

	// DirectiveEscalate propagates the failure up to the parent supervisor (or stops if root).
	DirectiveEscalate
)

// String returns a human-readable label for a Directive.
func (d Directive) String() string {
	switch d {
	case DirectiveResume:
		return "RESUME"
	case DirectiveRestart:
		return "RESTART"
	case DirectiveStop:
		return "STOP"
	case DirectiveEscalate:
		return "ESCALATE"
	default:
		return "UNKNOWN"
	}
}

// PanicError wraps a panic value recovered inside an actor's message loop.
type PanicError struct {
	Value any
	Stack []byte
}

// Error implements the error interface.
func (e *PanicError) Error() string {
	return fmt.Sprintf("actor panic: %v", e.Value)
}

// Unwrap returns the underlying error if the recovered panic value implements error.
func (e *PanicError) Unwrap() error {
	if err, ok := e.Value.(error); ok {
		return err
	}
	return nil
}

// Decider inspects a failure error and returns the supervision Directive to execute.
type Decider func(err error) Directive

// AlwaysRestart is a Decider that always restarts the failed actor (subject to MaxRestarts).
func AlwaysRestart(error) Directive { return DirectiveRestart }

// AlwaysStop is a Decider that permanently stops the failed actor on any error.
func AlwaysStop(error) Directive { return DirectiveStop }

// AlwaysResume is a Decider that ignores failures and preserves actor state.
func AlwaysResume(error) Directive { return DirectiveResume }

// AlwaysEscalate is a Decider that escalates all failures to the parent supervisor.
func AlwaysEscalate(error) Directive { return DirectiveEscalate }

// SupervisorStrategy defines fault-tolerance rules and restart rate limits for an actor.
type SupervisorStrategy struct {
	// Decider maps an error (or *PanicError) to a supervision Directive.
	Decider Decider

	// MaxRestarts caps the number of restarts allowed within Window.
	// A negative value permits unlimited restarts; 0 allows zero restarts (stops immediately).
	MaxRestarts int

	// Window defines the sliding time window over which MaxRestarts is enforced.
	Window time.Duration

	// RestartDelay is the initial backoff sleep before re-creating actor state.
	RestartDelay time.Duration

	// MaxDelay caps exponential restart backoff. Defaults to 1s if RestartDelay > 0 and MaxDelay <= 0.
	MaxDelay time.Duration

	// EscalateOnExhaustion escalates to the parent supervisor instead of stopping when MaxRestarts is exceeded.
	EscalateOnExhaustion bool
}

// DefaultSupervisorStrategy returns a strategy that restarts up to 3 times within 5 seconds.
func DefaultSupervisorStrategy() SupervisorStrategy {
	return SupervisorStrategy{
		Decider:     AlwaysRestart,
		MaxRestarts: 3,
		Window:      5 * time.Second,
	}
}

// OneForOneStrategy constructs a SupervisorStrategy with explicit restart limits and decider.
func OneForOneStrategy(maxRestarts int, window time.Duration, decider Decider) SupervisorStrategy {
	if decider == nil {
		decider = AlwaysRestart
	}
	return SupervisorStrategy{
		Decider:     decider,
		MaxRestarts: maxRestarts,
		Window:      window,
	}
}

type restartTracker struct {
	timestamps []time.Time
}

func (rt *restartTracker) allowRestart(now time.Time, maxRestarts int, window time.Duration) (allowed bool, attempt int) {
	if maxRestarts < 0 {
		rt.timestamps = append(rt.timestamps, now)
		return true, len(rt.timestamps)
	}
	if maxRestarts == 0 {
		return false, 0
	}

	if window > 0 {
		cutoff := now.Add(-window)
		validStart := 0
		for validStart < len(rt.timestamps) && rt.timestamps[validStart].Before(cutoff) {
			validStart++
		}
		if validStart > 0 {
			rt.timestamps = append(rt.timestamps[:0], rt.timestamps[validStart:]...)
		}
	}

	if len(rt.timestamps) >= maxRestarts {
		return false, len(rt.timestamps)
	}

	rt.timestamps = append(rt.timestamps, now)
	return true, len(rt.timestamps)
}

func (s SupervisorStrategy) backoffDelay(attempt int) time.Duration {
	if s.RestartDelay <= 0 {
		return 0
	}
	maxDelay := s.MaxDelay
	if maxDelay <= 0 {
		maxDelay = time.Second
	}
	delay := s.RestartDelay
	for i := 1; i < attempt; i++ {
		if delay >= maxDelay/2 {
			return maxDelay
		}
		delay *= 2
	}
	if delay > maxDelay {
		return maxDelay
	}
	return delay
}
