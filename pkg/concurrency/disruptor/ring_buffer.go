package disruptor

// RingBuffer represents the circular, pre-allocated event storage core of the Disruptor.
// It uses power-of-two capacity and bitwise masking for ultra-fast, zero-allocation slot indexing.
type RingBuffer[T any] struct {
	buffer    []T
	mask      int64
	size      int64
	sequencer Sequencer
}

// NewRingBuffer allocates a new RingBuffer of the given power-of-two size.
func NewRingBuffer[T any](size int64, producerType ProducerType, waitStrategy WaitStrategy) (*RingBuffer[T], error) {
	if waitStrategy == nil {
		waitStrategy = NewBlockingWaitStrategy()
	}

	var (
		seq Sequencer
		err error
	)

	switch producerType {
	case ProducerTypeSingle:
		seq, err = NewSingleProducerSequencer(size, waitStrategy)
	case ProducerTypeMulti:
		seq, err = NewMultiProducerSequencer(size, waitStrategy)
	default:
		seq, err = NewMultiProducerSequencer(size, waitStrategy)
	}

	if err != nil {
		return nil, err
	}

	return &RingBuffer[T]{
		buffer:    make([]T, size),
		mask:      size - 1,
		size:      size,
		sequencer: seq,
	}, nil
}

// BufferSize returns the total capacity of the ring buffer.
func (r *RingBuffer[T]) BufferSize() int64 {
	return r.size
}

// Cursor returns the current producer cursor sequence.
func (r *RingBuffer[T]) Cursor() int64 {
	return r.sequencer.Cursor().Get()
}

// Sequencer returns the underlying sequencer coordinating this ring buffer.
func (r *RingBuffer[T]) Sequencer() Sequencer {
	return r.sequencer
}

// RemainingCapacity returns the number of slots available before the buffer would overwrite unconsumed events.
func (r *RingBuffer[T]) RemainingCapacity() int64 {
	return r.sequencer.RemainingCapacity()
}

// Get returns a pointer to the slot at the given sequence.
// This allows zero-allocation in-place mutation and reads.
func (r *RingBuffer[T]) Get(seq int64) *T {
	return &r.buffer[seq&r.mask]
}

// Publish claims a sequence, stores the event, and publishes it to waiting consumers.
func (r *RingBuffer[T]) Publish(event T) (int64, error) {
	seq, err := r.sequencer.Next(1)
	if err != nil {
		return 0, err
	}

	r.buffer[seq&r.mask] = event
	r.sequencer.Publish(seq)
	return seq, nil
}

// TryPublish attempts to claim a sequence and publish without blocking.
// If the buffer is saturated, it returns ErrBufferFull immediately.
func (r *RingBuffer[T]) TryPublish(event T) (int64, error) {
	seq, err := r.sequencer.TryNext(1)
	if err != nil {
		return 0, err
	}

	r.buffer[seq&r.mask] = event
	r.sequencer.Publish(seq)
	return seq, nil
}

// PublishBatch claims a range of sequences and publishes multiple events atomically.
func (r *RingBuffer[T]) PublishBatch(events []T) (int64, error) {
	n := int64(len(events))
	if n == 0 {
		return r.Cursor(), nil
	}

	hi, err := r.sequencer.Next(n)
	if err != nil {
		return 0, err
	}

	lo := hi - n + 1
	for i := int64(0); i < n; i++ {
		r.buffer[(lo+i)&r.mask] = events[i]
	}

	r.sequencer.PublishRange(lo, hi)
	return hi, nil
}

// TryPublishBatch attempts to publish a batch of events without blocking.
func (r *RingBuffer[T]) TryPublishBatch(events []T) (int64, error) {
	n := int64(len(events))
	if n == 0 {
		return r.Cursor(), nil
	}

	hi, err := r.sequencer.TryNext(n)
	if err != nil {
		return 0, err
	}

	lo := hi - n + 1
	for i := int64(0); i < n; i++ {
		r.buffer[(lo+i)&r.mask] = events[i]
	}

	r.sequencer.PublishRange(lo, hi)
	return hi, nil
}

// NewBarrier constructs a SequenceBarrier tracking this ring buffer's sequencer and any upstream dependencies.
func (r *RingBuffer[T]) NewBarrier(dependents ...*Sequence) SequenceBarrier {
	return NewSequenceBarrier(r.sequencer, r.sequencer.WaitStrategy(), dependents...)
}

// AddGatingSequences registers consumer sequences that the sequencer must not overwrite.
func (r *RingBuffer[T]) AddGatingSequences(seqs ...*Sequence) {
	r.sequencer.AddGatingSequences(seqs...)
}

// RemoveGatingSequence unregisters a consumer sequence.
func (r *RingBuffer[T]) RemoveGatingSequence(seq *Sequence) {
	r.sequencer.RemoveGatingSequence(seq)
}

// GatingSequences returns all registered gating sequences.
func (r *RingBuffer[T]) GatingSequences() []*Sequence {
	return r.sequencer.GatingSequences()
}
