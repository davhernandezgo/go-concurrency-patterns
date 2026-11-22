package disruptor

import (
	"context"
	"errors"
	"sync"
)

var (
	// ErrDisruptorStarted is returned when attempting to add handlers to an already started Disruptor.
	ErrDisruptorStarted = errors.New("disruptor: cannot configure handlers after disruptor has started")

	// ErrDisruptorStopped is returned when attempting to publish to a stopped Disruptor.
	ErrDisruptorStopped = errors.New("disruptor: disruptor is stopped")

	// ErrNoHandlersConfigured is returned when starting a Disruptor with zero consumer handlers.
	ErrNoHandlersConfigured = errors.New("disruptor: no event handlers configured")
)

// Option configures Disruptor settings.
type Option[T any] func(*disruptorConfig[T])

type disruptorConfig[T any] struct {
	bufferSize       int64
	producerType     ProducerType
	waitStrategy     WaitStrategy
	exceptionHandler ExceptionHandler[T]
}

// WithBufferSize sets the power-of-two size of the ring buffer (must be >= 2).
func WithBufferSize[T any](size int64) Option[T] {
	return func(c *disruptorConfig[T]) {
		c.bufferSize = size
	}
}

// WithProducerType configures whether single or multiple concurrent goroutines publish to the ring buffer.
func WithProducerType[T any](pType ProducerType) Option[T] {
	return func(c *disruptorConfig[T]) {
		c.producerType = pType
	}
}

// WithWaitStrategy sets the wait strategy used by consumers when waiting for sequences.
func WithWaitStrategy[T any](ws WaitStrategy) Option[T] {
	return func(c *disruptorConfig[T]) {
		c.waitStrategy = ws
	}
}

// WithExceptionHandler configures the callback invoked when an event handler returns an error or panics.
func WithExceptionHandler[T any](h ExceptionHandler[T]) Option[T] {
	return func(c *disruptorConfig[T]) {
		c.exceptionHandler = h
	}
}

// Disruptor provides a high-level orchestration DSL for the LMAX Disruptor pattern.
type Disruptor[T any] struct {
	ringBuffer       *RingBuffer[T]
	exceptionHandler ExceptionHandler[T]
	allProcessors    []*BatchEventProcessor[T]
	terminalSeqs     []*Sequence
	started          bool
	stopped          bool
	mu               sync.Mutex
}

// New constructs a Disruptor instance with the given options.
func New[T any](opts ...Option[T]) (*Disruptor[T], error) {
	cfg := &disruptorConfig[T]{
		bufferSize:       1024,
		producerType:     ProducerTypeMulti,
		waitStrategy:     NewBlockingWaitStrategy(),
		exceptionHandler: DefaultExceptionHandler[T],
	}

	for _, opt := range opts {
		opt(cfg)
	}

	rb, err := NewRingBuffer[T](cfg.bufferSize, cfg.producerType, cfg.waitStrategy)
	if err != nil {
		return nil, err
	}

	return &Disruptor[T]{
		ringBuffer:       rb,
		exceptionHandler: cfg.exceptionHandler,
	}, nil
}

// RingBuffer returns the underlying ring buffer instance.
func (d *Disruptor[T]) RingBuffer() *RingBuffer[T] {
	return d.ringBuffer
}

// Cursor returns the current producer cursor sequence.
func (d *Disruptor[T]) Cursor() int64 {
	return d.ringBuffer.Cursor()
}

// RemainingCapacity returns the remaining slots before the buffer would overwrite unconsumed events.
func (d *Disruptor[T]) RemainingCapacity() int64 {
	return d.ringBuffer.RemainingCapacity()
}

// HandleEventsWith registers one or more parallel event handlers as the initial processing stage.
func (d *Disruptor[T]) HandleEventsWith(handlers ...EventHandler[T]) (*ConsumerGroup[T], error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.started {
		return nil, ErrDisruptorStarted
	}

	barrier := d.ringBuffer.NewBarrier()
	processors := make([]*BatchEventProcessor[T], len(handlers))
	seqs := make([]*Sequence, len(handlers))

	for i, h := range handlers {
		proc := NewBatchEventProcessor[T](d.ringBuffer, barrier, h, d.exceptionHandler)
		processors[i] = proc
		seqs[i] = proc.Sequence()
		d.allProcessors = append(d.allProcessors, proc)
	}

	d.terminalSeqs = seqs
	d.ringBuffer.AddGatingSequences(seqs...)

	return &ConsumerGroup[T]{
		disruptor:  d,
		processors: processors,
	}, nil
}

// Start boots all registered event processors in background goroutines.
func (d *Disruptor[T]) Start(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.started {
		return nil
	}
	if len(d.allProcessors) == 0 {
		return ErrNoHandlersConfigured
	}

	for _, proc := range d.allProcessors {
		proc.Start(ctx)
	}

	d.started = true
	return nil
}

// Publish stores an event in the ring buffer and publishes it to consumers.
func (d *Disruptor[T]) Publish(event T) (int64, error) {
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return 0, ErrDisruptorStopped
	}
	d.mu.Unlock()

	return d.ringBuffer.Publish(event)
}

// TryPublish attempts to publish an event without blocking. Returns ErrBufferFull if capacity is saturated.
func (d *Disruptor[T]) TryPublish(event T) (int64, error) {
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return 0, ErrDisruptorStopped
	}
	d.mu.Unlock()

	return d.ringBuffer.TryPublish(event)
}

// PublishBatch stores and publishes a slice of events atomically.
func (d *Disruptor[T]) PublishBatch(events []T) (int64, error) {
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return 0, ErrDisruptorStopped
	}
	d.mu.Unlock()

	return d.ringBuffer.PublishBatch(events)
}

// TryPublishBatch attempts to publish a batch of events without blocking.
func (d *Disruptor[T]) TryPublishBatch(events []T) (int64, error) {
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return 0, ErrDisruptorStopped
	}
	d.mu.Unlock()

	return d.ringBuffer.TryPublishBatch(events)
}

// Halt immediately signals all consumer processors to halt.
func (d *Disruptor[T]) Halt() {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.stopped = true
	for _, proc := range d.allProcessors {
		proc.Halt()
	}
}

// Close gracefully shuts down the Disruptor, ensuring all published events are processed.
func (d *Disruptor[T]) Close() error {
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return nil
	}
	d.stopped = true
	processors := make([]*BatchEventProcessor[T], len(d.allProcessors))
	copy(processors, d.allProcessors)
	d.mu.Unlock()

	for _, proc := range processors {
		proc.Halt()
	}

	return nil
}

// ConsumerGroup represents a group of event processors operating at the same stage.
type ConsumerGroup[T any] struct {
	disruptor  *Disruptor[T]
	processors []*BatchEventProcessor[T]
}

// Then chains subsequent handlers that only process events after this group's handlers have finished.
// Enables sequential pipelines and diamond dependency architectures.
func (g *ConsumerGroup[T]) Then(handlers ...EventHandler[T]) (*ConsumerGroup[T], error) {
	g.disruptor.mu.Lock()
	defer g.disruptor.mu.Unlock()

	if g.disruptor.started {
		return nil, ErrDisruptorStarted
	}

	depSeqs := make([]*Sequence, len(g.processors))
	for i, proc := range g.processors {
		depSeqs[i] = proc.Sequence()
	}

	barrier := g.disruptor.ringBuffer.NewBarrier(depSeqs...)
	nextProcessors := make([]*BatchEventProcessor[T], len(handlers))
	nextSeqs := make([]*Sequence, len(handlers))

	for i, h := range handlers {
		proc := NewBatchEventProcessor[T](g.disruptor.ringBuffer, barrier, h, g.disruptor.exceptionHandler)
		nextProcessors[i] = proc
		nextSeqs[i] = proc.Sequence()
		g.disruptor.allProcessors = append(g.disruptor.allProcessors, proc)
	}

	// Update gating sequences: Remove upstream stage sequences and register terminal ones
	for _, seq := range depSeqs {
		g.disruptor.ringBuffer.RemoveGatingSequence(seq)
	}
	g.disruptor.ringBuffer.AddGatingSequences(nextSeqs...)
	g.disruptor.terminalSeqs = nextSeqs

	return &ConsumerGroup[T]{
		disruptor:  g.disruptor,
		processors: nextProcessors,
	}, nil
}

// Processors returns the processors belonging to this consumer group.
func (g *ConsumerGroup[T]) Processors() []*BatchEventProcessor[T] {
	return g.processors
}
