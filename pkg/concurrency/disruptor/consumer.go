package disruptor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// EventHandler defines the callback executed when an event is ready for consumption.
// sequence is the monotonic 64-bit sequence ID of the event.
// endOfBatch is true if this is the final event in the currently available batch.
type EventHandler[T any] interface {
	OnEvent(ctx context.Context, event T, sequence int64, endOfBatch bool) error
}

// EventHandlerFunc is an adapter to allow the use of ordinary functions as EventHandlers.
type EventHandlerFunc[T any] func(ctx context.Context, event T, sequence int64, endOfBatch bool) error

// OnEvent calls f(ctx, event, sequence, endOfBatch).
func (f EventHandlerFunc[T]) OnEvent(ctx context.Context, event T, sequence int64, endOfBatch bool) error {
	return f(ctx, event, sequence, endOfBatch)
}

// ExceptionHandler handles errors or recovered panics during event processing.
type ExceptionHandler[T any] func(err error, sequence int64, event T)

// DefaultExceptionHandler is a no-op fallback exception handler.
func DefaultExceptionHandler[T any](err error, sequence int64, event T) {}

// EventProcessor represents a running consumer stage.
type EventProcessor interface {
	Sequence() *Sequence
	Halt()
	IsRunning() bool
}

// BatchEventProcessor consumes available events in contiguous batches from a RingBuffer.
type BatchEventProcessor[T any] struct {
	ringBuffer       *RingBuffer[T]
	barrier          SequenceBarrier
	handler          EventHandler[T]
	sequence         *Sequence
	running          atomic.Bool
	done             chan struct{}
	exceptionHandler ExceptionHandler[T]
	startOnce        sync.Once
	haltOnce         sync.Once
}

// NewBatchEventProcessor constructs a BatchEventProcessor.
func NewBatchEventProcessor[T any](
	ringBuffer *RingBuffer[T],
	barrier SequenceBarrier,
	handler EventHandler[T],
	exceptionHandler ExceptionHandler[T],
) *BatchEventProcessor[T] {
	if exceptionHandler == nil {
		exceptionHandler = DefaultExceptionHandler[T]
	}

	return &BatchEventProcessor[T]{
		ringBuffer:       ringBuffer,
		barrier:          barrier,
		handler:          handler,
		sequence:         NewSequence(InitialSequenceValue),
		done:             make(chan struct{}),
		exceptionHandler: exceptionHandler,
	}
}

// Sequence returns the consumer's current sequence cursor.
func (p *BatchEventProcessor[T]) Sequence() *Sequence {
	return p.sequence
}

// IsRunning reports whether the processor is actively running.
func (p *BatchEventProcessor[T]) IsRunning() bool {
	return p.running.Load()
}

// Start launches the event processing loop in a background goroutine.
func (p *BatchEventProcessor[T]) Start(ctx context.Context) {
	p.startOnce.Do(func() {
		p.running.Store(true)
		go p.run(ctx)
	})
}

// Halt signals the processor to stop and waits for the processing loop to exit.
func (p *BatchEventProcessor[T]) Halt() {
	p.haltOnce.Do(func() {
		p.running.Store(false)
		p.barrier.Alert()
		<-p.done
	})
}

func (p *BatchEventProcessor[T]) run(ctx context.Context) {
	defer close(p.done)

	nextSeq := p.sequence.Get() + 1

	for {
		if !p.running.Load() {
			// Drain remaining published items before exiting if possible
			cursor := p.barrier.Cursor()
			for nextSeq <= cursor {
				event := *p.ringBuffer.Get(nextSeq)
				p.invokeHandler(ctx, event, nextSeq, nextSeq == cursor)
				p.sequence.Set(nextSeq)
				nextSeq++
			}
			return
		}

		availableSeq, err := p.barrier.WaitFor(ctx, nextSeq)
		if err != nil {
			if errors.Is(err, ErrAlerted) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				if !p.running.Load() {
					return
				}
				// If context was cancelled, drain up to current sequence and exit
				if ctx.Err() != nil {
					p.running.Store(false)
					return
				}
				continue
			}
		}

		if availableSeq >= nextSeq {
			for current := nextSeq; current <= availableSeq; current++ {
				event := *p.ringBuffer.Get(current)
				endOfBatch := (current == availableSeq)
				p.invokeHandler(ctx, event, current, endOfBatch)
			}
			p.sequence.Set(availableSeq)
			p.ringBuffer.Sequencer().WaitStrategy().SignalAllWhenBlocking()
			nextSeq = availableSeq + 1
		}
	}
}

func (p *BatchEventProcessor[T]) invokeHandler(ctx context.Context, event T, sequence int64, endOfBatch bool) {
	defer func() {
		if r := recover(); r != nil {
			err, ok := r.(error)
			if !ok {
				err = fmt.Errorf("panic during event processing: %v", r)
			}
			p.exceptionHandler(err, sequence, event)
		}
	}()

	if err := p.handler.OnEvent(ctx, event, sequence, endOfBatch); err != nil {
		p.exceptionHandler(err, sequence, event)
	}
}
