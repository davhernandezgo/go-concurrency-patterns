package disruptor

import (
	"context"
	"sync/atomic"
)

// SequenceBarrier coordinates reading sequences from the ring buffer and enforces upstream stage dependencies.
type SequenceBarrier interface {
	// WaitFor blocks until targetSeq is available or alert/context cancels the wait.
	WaitFor(ctx context.Context, targetSeq int64) (int64, error)

	// Cursor returns the current producer cursor sequence.
	Cursor() int64

	// IsAlerted reports whether this barrier is currently in an alerted state.
	IsAlerted() bool

	// Alert puts the barrier into alerted state, waking up blocked consumers.
	Alert()

	// ClearAlert clears the alerted state.
	ClearAlert()
}

// processingSequenceBarrier implements SequenceBarrier.
type processingSequenceBarrier struct {
	sequencer          Sequencer
	waitStrategy       WaitStrategy
	dependentSequences []*Sequence
	alerted            atomic.Bool
}

// NewSequenceBarrier constructs a SequenceBarrier backed by the given sequencer, wait strategy, and optional upstream dependencies.
func NewSequenceBarrier(sequencer Sequencer, waitStrategy WaitStrategy, dependents ...*Sequence) SequenceBarrier {
	if waitStrategy == nil {
		waitStrategy = sequencer.WaitStrategy()
	}

	return &processingSequenceBarrier{
		sequencer:          sequencer,
		waitStrategy:       waitStrategy,
		dependentSequences: dependents,
	}
}

func (b *processingSequenceBarrier) WaitFor(ctx context.Context, targetSeq int64) (int64, error) {
	if b.alerted.Load() {
		return 0, ErrAlerted
	}

	availableSeq, err := b.waitStrategy.WaitFor(
		ctx,
		targetSeq,
		b.sequencer.Cursor(),
		b.dependentSequences,
		&b.alerted,
	)
	if err != nil {
		return 0, err
	}

	if availableSeq < targetSeq {
		return availableSeq, nil
	}

	return b.sequencer.HighestPublishedSequence(targetSeq, availableSeq), nil
}

func (b *processingSequenceBarrier) Cursor() int64 {
	return b.sequencer.Cursor().Get()
}

func (b *processingSequenceBarrier) IsAlerted() bool {
	return b.alerted.Load()
}

func (b *processingSequenceBarrier) Alert() {
	b.alerted.Store(true)
	b.waitStrategy.SignalAllWhenBlocking()
}

func (b *processingSequenceBarrier) ClearAlert() {
	b.alerted.Store(false)
}
