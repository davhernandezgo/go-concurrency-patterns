package actor

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrSystemStopped is returned when interacting with a stopped actor system.
	ErrSystemStopped = errors.New("actor: system is stopped")

	// ErrActorStopped is returned when sending a message to a stopped or stopping actor.
	ErrActorStopped = errors.New("actor: actor is stopped")

	// ErrActorNotFound is returned when looking up an unregistered actor name.
	ErrActorNotFound = errors.New("actor: actor not found")

	// ErrDuplicateActor is returned when spawning an actor with a name already in use.
	ErrDuplicateActor = errors.New("actor: duplicate actor name")

	// ErrMailboxFull is returned when a bounded mailbox cannot accept a message.
	ErrMailboxFull = errors.New("actor: mailbox is full")

	// ErrInvalidConfig is returned when actor or system configuration parameters are invalid.
	ErrInvalidConfig = errors.New("actor: invalid configuration")
)

// OverflowStrategy defines how a bounded mailbox behaves when it reaches capacity.
type OverflowStrategy uint8

const (
	// OverflowBlock blocks the sender until space becomes available, context is cancelled,
	// or the target actor stops.
	OverflowBlock OverflowStrategy = iota

	// OverflowReject immediately fails the send with ErrMailboxFull when full.
	OverflowReject

	// OverflowDropNewest silently drops the incoming message when full while notifying
	// any Ask waiter with ErrMailboxFull and emitting a DeadLetter.
	OverflowDropNewest

	// OverflowDropOldest evicts the oldest queued message to make room for the new message.
	OverflowDropOldest
)

// DeadLetter represents a message that could not be delivered or processed.
type DeadLetter struct {
	ActorName string
	Message   any
	Reason    error
	Timestamp time.Time
}

// DeadLetterHandler is invoked whenever a message becomes a dead letter.
type DeadLetterHandler func(DeadLetter)

type envelope[M any] struct {
	msg    M
	onFail func(error)
}

func (e envelope[M]) fail(err error) {
	if e.onFail != nil {
		e.onFail(err)
	}
}

type mailbox[M any] struct {
	actorName    string
	ch           chan envelope[M]
	strategy     OverflowStrategy
	sendMu       sync.RWMutex
	draining     atomic.Bool
	drainCh      chan struct{}
	drainOnce    sync.Once
	closeOnce    sync.Once
	dropped      atomic.Uint64
	onDeadLetter DeadLetterHandler
}

func newMailbox[M any](actorName string, capacity int, strategy OverflowStrategy, dl DeadLetterHandler) *mailbox[M] {
	return &mailbox[M]{
		actorName:    actorName,
		ch:           make(chan envelope[M], capacity),
		strategy:     strategy,
		drainCh:      make(chan struct{}),
		onDeadLetter: dl,
	}
}

func (m *mailbox[M]) emitDeadLetter(msg M, reason error) {
	if m.onDeadLetter != nil {
		m.onDeadLetter(DeadLetter{
			ActorName: m.actorName,
			Message:   msg,
			Reason:    reason,
			Timestamp: time.Now(),
		})
	}
}

func (m *mailbox[M]) markDraining() {
	m.drainOnce.Do(func() {
		m.draining.Store(true)
		close(m.drainCh)
	})
}

func (m *mailbox[M]) closeForDrain() {
	m.markDraining()
	m.sendMu.Lock()
	m.closeOnce.Do(func() {
		close(m.ch)
	})
	m.sendMu.Unlock()
}

func (m *mailbox[M]) send(ctx context.Context, env envelope[M]) error {
	m.sendMu.RLock()
	if m.draining.Load() {
		m.sendMu.RUnlock()
		env.fail(ErrActorStopped)
		m.emitDeadLetter(env.msg, ErrActorStopped)
		return ErrActorStopped
	}

	switch m.strategy {
	case OverflowReject:
		select {
		case m.ch <- env:
			m.sendMu.RUnlock()
			return nil
		default:
			m.sendMu.RUnlock()
			m.dropped.Add(1)
			env.fail(ErrMailboxFull)
			m.emitDeadLetter(env.msg, ErrMailboxFull)
			return ErrMailboxFull
		}

	case OverflowDropNewest:
		select {
		case m.ch <- env:
			m.sendMu.RUnlock()
			return nil
		default:
			m.sendMu.RUnlock()
			m.dropped.Add(1)
			env.fail(ErrMailboxFull)
			m.emitDeadLetter(env.msg, ErrMailboxFull)
			return nil
		}

	case OverflowDropOldest:
		for {
			if m.draining.Load() {
				m.sendMu.RUnlock()
				env.fail(ErrActorStopped)
				m.emitDeadLetter(env.msg, ErrActorStopped)
				return ErrActorStopped
			}
			select {
			case m.ch <- env:
				m.sendMu.RUnlock()
				return nil
			case <-m.drainCh:
				m.sendMu.RUnlock()
				env.fail(ErrActorStopped)
				m.emitDeadLetter(env.msg, ErrActorStopped)
				return ErrActorStopped
			case <-ctx.Done():
				m.sendMu.RUnlock()
				err := ctx.Err()
				env.fail(err)
				return err
			default:
				select {
				case evicted, ok := <-m.ch:
					if ok {
						m.dropped.Add(1)
						evicted.fail(ErrMailboxFull)
						m.emitDeadLetter(evicted.msg, ErrMailboxFull)
					}
				default:
				}
			}
		}

	default: // OverflowBlock
		select {
		case m.ch <- env:
			m.sendMu.RUnlock()
			return nil
		case <-m.drainCh:
			m.sendMu.RUnlock()
			env.fail(ErrActorStopped)
			m.emitDeadLetter(env.msg, ErrActorStopped)
			return ErrActorStopped
		case <-ctx.Done():
			m.sendMu.RUnlock()
			err := ctx.Err()
			env.fail(err)
			return err
		}
	}
}

func (m *mailbox[M]) trySend(env envelope[M]) (bool, error) {
	m.sendMu.RLock()
	defer m.sendMu.RUnlock()

	if m.draining.Load() {
		env.fail(ErrActorStopped)
		m.emitDeadLetter(env.msg, ErrActorStopped)
		return false, ErrActorStopped
	}

	select {
	case m.ch <- env:
		return true, nil
	default:
		m.dropped.Add(1)
		env.fail(ErrMailboxFull)
		m.emitDeadLetter(env.msg, ErrMailboxFull)
		return false, ErrMailboxFull
	}
}

func (m *mailbox[M]) len() int {
	return len(m.ch)
}

func (m *mailbox[M]) droppedCount() uint64 {
	return m.dropped.Load()
}
