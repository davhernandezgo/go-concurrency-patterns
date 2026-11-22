package disruptor_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/disruptor"
)

type TradeOrder struct {
	ID         int64
	Symbol     string
	Price      float64
	Quantity   int
	Journaled  atomic.Bool
	Replicated atomic.Bool
}

func TestSequence_Operations(t *testing.T) {
	seq := disruptor.NewSequence(-1)
	if seq.Get() != -1 {
		t.Fatalf("expected initial sequence -1, got %d", seq.Get())
	}

	seq.Set(42)
	if seq.Get() != 42 {
		t.Fatalf("expected sequence 42, got %d", seq.Get())
	}

	if newSeq := seq.Add(8); newSeq != 50 || seq.Get() != 50 {
		t.Fatalf("expected sequence 50 after Add(8), got %d", newSeq)
	}

	if !seq.CompareAndSwap(50, 100) {
		t.Fatalf("expected CAS 50 -> 100 to succeed")
	}
	if seq.CompareAndSwap(50, 200) {
		t.Fatalf("expected CAS 50 -> 200 to fail because current value is 100")
	}
	if seq.Get() != 100 {
		t.Fatalf("expected sequence 100, got %d", seq.Get())
	}

	// MinSequence tests
	if min := disruptor.MinSequence(); min != 9223372036854775807 {
		t.Fatalf("expected MaxInt64 for empty sequences, got %d", min)
	}

	s1 := disruptor.NewSequence(10)
	s2 := disruptor.NewSequence(5)
	s3 := disruptor.NewSequence(15)
	if min := disruptor.MinSequence(s1, nil, s2, s3); min != 5 {
		t.Fatalf("expected MinSequence 5, got %d", min)
	}
}

func TestWaitStrategies_All(t *testing.T) {
	strategies := []struct {
		name     string
		strategy disruptor.WaitStrategy
	}{
		{"BusySpin", disruptor.NewBusySpinWaitStrategy()},
		{"Yield", disruptor.NewYieldWaitStrategy()},
		{"Sleeping", disruptor.NewSleepingWaitStrategy()},
		{"Blocking", disruptor.NewBlockingWaitStrategy()},
	}

	for _, tc := range strategies {
		t.Run(tc.name, func(t *testing.T) {
			cursor := disruptor.NewSequence(-1)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			var alert atomic.Bool

			// 1. Target sequence already available
			cursor.Set(10)
			avail, err := tc.strategy.WaitFor(ctx, 5, cursor, nil, &alert)
			if err != nil || avail < 5 {
				t.Fatalf("[%s] expected avail >= 5, got %d (err: %v)", tc.name, avail, err)
			}

			// 2. Waiting with upstream dependents
			dep1 := disruptor.NewSequence(8)
			dep2 := disruptor.NewSequence(7)
			availDep, err := tc.strategy.WaitFor(ctx, 6, cursor, []*disruptor.Sequence{dep1, dep2}, &alert)
			if err != nil || availDep < 6 {
				t.Fatalf("[%s] expected availDep >= 6, got %d (err: %v)", tc.name, availDep, err)
			}

			// 3. Alerted error
			alert.Store(true)
			_, err = tc.strategy.WaitFor(ctx, 20, cursor, nil, &alert)
			if !errors.Is(err, disruptor.ErrAlerted) {
				t.Fatalf("[%s] expected ErrAlerted, got %v", tc.name, err)
			}
			alert.Store(false)

			// 4. Context cancellation
			cancelCtx, doCancel := context.WithCancel(context.Background())
			doCancel()
			_, err = tc.strategy.WaitFor(cancelCtx, 50, cursor, nil, &alert)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("[%s] expected context.Canceled, got %v", tc.name, err)
			}

			// 5. Asynchronous unblocking
			cursor.Set(100)
			go func() {
				time.Sleep(10 * time.Millisecond)
				cursor.Set(200)
				tc.strategy.SignalAllWhenBlocking()
			}()

			availAsync, err := tc.strategy.WaitFor(ctx, 150, cursor, nil, &alert)
			if err != nil || availAsync < 150 {
				t.Fatalf("[%s] expected async unblock >= 150, got %d (err: %v)", tc.name, availAsync, err)
			}
		})
	}
}

func TestSingleProducer_PublishConsume(t *testing.T) {
	d, err := disruptor.New[int](
		disruptor.WithBufferSize[int](16),
		disruptor.WithProducerType[int](disruptor.ProducerTypeSingle),
		disruptor.WithWaitStrategy[int](disruptor.NewYieldWaitStrategy()),
	)
	if err != nil {
		t.Fatalf("failed to create disruptor: %v", err)
	}

	var (
		received []int
		mu       sync.Mutex
		done     = make(chan struct{})
	)

	const totalEvents = 50

	group, err := d.HandleEventsWith(disruptor.EventHandlerFunc[int](func(ctx context.Context, event int, sequence int64, endOfBatch bool) error {
		mu.Lock()
		received = append(received, event)
		if len(received) == totalEvents {
			close(done)
		}
		mu.Unlock()
		return nil
	}))
	if err != nil || group == nil {
		t.Fatalf("failed to register handler: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := d.Start(ctx); err != nil {
		t.Fatalf("failed to start disruptor: %v", err)
	}

	for i := 0; i < totalEvents; i++ {
		seq, err := d.Publish(i * 10)
		if err != nil {
			t.Fatalf("failed to publish %d: %v", i, err)
		}
		if seq != int64(i) {
			t.Fatalf("expected sequence %d, got %d", i, seq)
		}
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for all %d events", totalEvents)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != totalEvents {
		t.Fatalf("expected %d events, got %d", totalEvents, len(received))
	}
	for i, val := range received {
		if val != i*10 {
			t.Errorf("at index %d: expected %d, got %d", i, i*10, val)
		}
	}

	if err := d.Close(); err != nil {
		t.Fatalf("failed to close disruptor: %v", err)
	}
}

func TestSingleProducer_BatchPublish(t *testing.T) {
	d, err := disruptor.New[string](
		disruptor.WithBufferSize[string](32),
		disruptor.WithProducerType[string](disruptor.ProducerTypeSingle),
		disruptor.WithWaitStrategy[string](disruptor.NewYieldWaitStrategy()),
	)
	if err != nil {
		t.Fatalf("failed to create disruptor: %v", err)
	}

	var (
		received []string
		mu       sync.Mutex
		done     = make(chan struct{})
	)

	totalExpected := 20
	_, err = d.HandleEventsWith(disruptor.EventHandlerFunc[string](func(ctx context.Context, event string, sequence int64, endOfBatch bool) error {
		mu.Lock()
		received = append(received, event)
		if len(received) == totalExpected {
			close(done)
		}
		mu.Unlock()
		return nil
	}))
	if err != nil {
		t.Fatalf("HandleEventsWith failed: %v", err)
	}

	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	if _, err := d.PublishBatch(nil); err != nil {
		t.Fatalf("empty batch returned error: %v", err)
	}

	batch1 := []string{"msg-0", "msg-1", "msg-2", "msg-3", "msg-4"}
	batch2 := []string{"msg-5", "msg-6", "msg-7", "msg-8", "msg-9"}
	batch3 := []string{
		"msg-10", "msg-11", "msg-12", "msg-13", "msg-14",
		"msg-15", "msg-16", "msg-17", "msg-18", "msg-19",
	}

	if _, err := d.PublishBatch(batch1); err != nil {
		t.Fatalf("batch1 publish failed: %v", err)
	}
	if _, err := d.TryPublishBatch(batch2); err != nil {
		t.Fatalf("batch2 tryPublish failed: %v", err)
	}
	if _, err := d.PublishBatch(batch3); err != nil {
		t.Fatalf("batch3 publish failed: %v", err)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for batches")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != totalExpected {
		t.Fatalf("expected %d events, got %d", totalExpected, len(received))
	}
	for i := 0; i < totalExpected; i++ {
		expected := fmt.Sprintf("msg-%d", i)
		if received[i] != expected {
			t.Errorf("at index %d: expected %s, got %s", i, expected, received[i])
		}
	}

	_ = d.Close()
}

func TestSingleProducer_BufferWrapAroundAndBackpressure(t *testing.T) {
	const bufSize = int64(4)
	d, err := disruptor.New[int](
		disruptor.WithBufferSize[int](bufSize),
		disruptor.WithProducerType[int](disruptor.ProducerTypeSingle),
		disruptor.WithWaitStrategy[int](disruptor.NewYieldWaitStrategy()),
	)
	if err != nil {
		t.Fatalf("disruptor.New failed: %v", err)
	}

	consumerSeq := disruptor.NewSequence(-1)
	d.RingBuffer().AddGatingSequences(consumerSeq)

	for i := 0; i < 4; i++ {
		seq, err := d.TryPublish(i)
		if err != nil {
			t.Fatalf("expected TryPublish to succeed at %d, got: %v", i, err)
		}
		if seq != int64(i) {
			t.Fatalf("expected seq %d, got %d", i, seq)
		}
	}

	_, err = d.TryPublish(99)
	if !errors.Is(err, disruptor.ErrBufferFull) {
		t.Fatalf("expected ErrBufferFull when saturated, got: %v", err)
	}

	_, err = d.TryPublishBatch([]int{100})
	if !errors.Is(err, disruptor.ErrBufferFull) {
		t.Fatalf("expected ErrBufferFull on TryPublishBatch, got: %v", err)
	}

	consumerSeq.Set(1)

	seq, err := d.TryPublish(4)
	if err != nil || seq != 4 {
		t.Fatalf("expected publish at 4 to succeed after consumption, got seq=%d err=%v", seq, err)
	}
	seq, err = d.TryPublish(5)
	if err != nil || seq != 5 {
		t.Fatalf("expected publish at 5 to succeed, got seq=%d err=%v", seq, err)
	}

	_, err = d.TryPublish(6)
	if !errors.Is(err, disruptor.ErrBufferFull) {
		t.Fatalf("expected buffer full after wrap-around, got %v", err)
	}
}

func TestMultiProducer_ConcurrentPublish(t *testing.T) {
	const (
		bufferSize       = 1024
		producers        = 8
		eventsPerWorker  = 500
		totalEventsCount = producers * eventsPerWorker
	)

	d, err := disruptor.New[int](
		disruptor.WithBufferSize[int](bufferSize),
		disruptor.WithProducerType[int](disruptor.ProducerTypeMulti),
		disruptor.WithWaitStrategy[int](disruptor.NewYieldWaitStrategy()),
	)
	if err != nil {
		t.Fatalf("disruptor.New failed: %v", err)
	}

	var (
		receivedCount atomic.Int64
		seen          sync.Map
		done          = make(chan struct{})
	)

	_, err = d.HandleEventsWith(disruptor.EventHandlerFunc[int](func(ctx context.Context, event int, sequence int64, endOfBatch bool) error {
		seen.Store(event, sequence)
		if receivedCount.Add(1) == int64(totalEventsCount) {
			close(done)
		}
		return nil
	}))
	if err != nil {
		t.Fatalf("HandleEventsWith failed: %v", err)
	}

	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			base := workerID * eventsPerWorker
			for i := 0; i < eventsPerWorker; i++ {
				val := base + i
				if _, err := d.Publish(val); err != nil {
					t.Errorf("worker %d publish failed: %v", workerID, err)
					return
				}
			}
		}(p)
	}

	wg.Wait()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for concurrent multi-producer events: got %d / %d",
			receivedCount.Load(), totalEventsCount)
	}

	if receivedCount.Load() != int64(totalEventsCount) {
		t.Fatalf("expected %d total events, got %d", totalEventsCount, receivedCount.Load())
	}

	for i := 0; i < totalEventsCount; i++ {
		if _, ok := seen.Load(i); !ok {
			t.Errorf("missing event %d", i)
		}
	}

	_ = d.Close()
}

func TestDiamondDependencyGraph(t *testing.T) {
	d, err := disruptor.New[*TradeOrder](
		disruptor.WithBufferSize[*TradeOrder](64),
		disruptor.WithProducerType[*TradeOrder](disruptor.ProducerTypeSingle),
		disruptor.WithWaitStrategy[*TradeOrder](disruptor.NewYieldWaitStrategy()),
	)
	if err != nil {
		t.Fatalf("disruptor.New failed: %v", err)
	}

	journaler := disruptor.EventHandlerFunc[*TradeOrder](func(ctx context.Context, order *TradeOrder, sequence int64, endOfBatch bool) error {
		order.Journaled.Store(true)
		return nil
	})

	replicator := disruptor.EventHandlerFunc[*TradeOrder](func(ctx context.Context, order *TradeOrder, sequence int64, endOfBatch bool) error {
		order.Replicated.Store(true)
		return nil
	})

	stage1, err := d.HandleEventsWith(journaler, replicator)
	if err != nil {
		t.Fatalf("HandleEventsWith failed: %v", err)
	}

	const orderCount = 100
	var processedCount atomic.Int64
	done := make(chan struct{})

	businessLogic := disruptor.EventHandlerFunc[*TradeOrder](func(ctx context.Context, order *TradeOrder, sequence int64, endOfBatch bool) error {
		if !order.Journaled.Load() {
			t.Errorf("Order %d sequence %d reached business logic without Journaled flag", order.ID, sequence)
		}
		if !order.Replicated.Load() {
			t.Errorf("Order %d sequence %d reached business logic without Replicated flag", order.ID, sequence)
		}

		if processedCount.Add(1) == int64(orderCount) {
			close(done)
		}
		return nil
	})

	stage2, err := stage1.Then(businessLogic)
	if err != nil || stage2 == nil {
		t.Fatalf("stage1.Then failed: %v", err)
	}

	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	for i := int64(0); i < orderCount; i++ {
		order := &TradeOrder{
			ID:       1000 + i,
			Symbol:   "AAPL",
			Price:    185.50,
			Quantity: 10,
		}
		if _, err := d.Publish(order); err != nil {
			t.Fatalf("failed to publish order %d: %v", i, err)
		}
	}

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for diamond pipeline: processed %d / %d",
			processedCount.Load(), orderCount)
	}

	_ = d.Close()
}

func TestDisruptor_PipelineStages(t *testing.T) {
	type Payload struct {
		Val    int
		Stage1 bool
		Stage2 bool
		Stage3 bool
	}

	d, _ := disruptor.New[*Payload](
		disruptor.WithBufferSize[*Payload](32),
		disruptor.WithProducerType[*Payload](disruptor.ProducerTypeSingle),
	)

	s1Handler := disruptor.EventHandlerFunc[*Payload](func(ctx context.Context, p *Payload, seq int64, endOfBatch bool) error {
		p.Stage1 = true
		return nil
	})

	s2Handler := disruptor.EventHandlerFunc[*Payload](func(ctx context.Context, p *Payload, seq int64, endOfBatch bool) error {
		if !p.Stage1 {
			t.Errorf("Stage 2 encountered uncompleted Stage 1 for val %d", p.Val)
		}
		p.Stage2 = true
		return nil
	})

	var completed atomic.Int64
	done := make(chan struct{})

	s3Handler := disruptor.EventHandlerFunc[*Payload](func(ctx context.Context, p *Payload, seq int64, endOfBatch bool) error {
		if !p.Stage1 || !p.Stage2 {
			t.Errorf("Stage 3 encountered incomplete preceding stages for val %d", p.Val)
		}
		p.Stage3 = true
		if completed.Add(1) == 20 {
			close(done)
		}
		return nil
	})

	stage1, _ := d.HandleEventsWith(s1Handler)
	stage2, _ := stage1.Then(s2Handler)
	_, _ = stage2.Then(s3Handler)

	_ = d.Start(context.Background())

	for i := 0; i < 20; i++ {
		_, _ = d.Publish(&Payload{Val: i})
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for pipeline stages")
	}

	_ = d.Close()
}

func TestDisruptor_PanicRecoveryAndExceptionHandler(t *testing.T) {
	var (
		caughtErr atomic.Int32
		done      = make(chan struct{})
	)

	handler := disruptor.EventHandlerFunc[int](func(ctx context.Context, event int, sequence int64, endOfBatch bool) error {
		if event == 13 {
			panic("unlucky 13 panic")
		}
		if event == 404 {
			return errors.New("not found error")
		}
		if event == 500 {
			close(done)
		}
		return nil
	})

	d, _ := disruptor.New[int](
		disruptor.WithBufferSize[int](16),
		disruptor.WithExceptionHandler[int](func(err error, sequence int64, event int) {
			caughtErr.Add(1)
		}),
	)

	_, _ = d.HandleEventsWith(handler)
	_ = d.Start(context.Background())

	_, _ = d.Publish(1)
	_, _ = d.Publish(13)
	_, _ = d.Publish(404)
	_, _ = d.Publish(500)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for recovery")
	}

	if caughtErr.Load() != 2 {
		t.Fatalf("expected 2 exceptions caught, got %d", caughtErr.Load())
	}

	_ = d.Close()
}

func TestDisruptor_ValidationAndErrors(t *testing.T) {
	_, err := disruptor.New[int](disruptor.WithBufferSize[int](3))
	if !errors.Is(err, disruptor.ErrInvalidBufferSize) {
		t.Fatalf("expected ErrInvalidBufferSize for size 3, got: %v", err)
	}
	_, err = disruptor.New[int](disruptor.WithBufferSize[int](0))
	if !errors.Is(err, disruptor.ErrInvalidBufferSize) {
		t.Fatalf("expected ErrInvalidBufferSize for size 0, got: %v", err)
	}

	d, err := disruptor.New[int](disruptor.WithBufferSize[int](16))
	if err != nil {
		t.Fatalf("unexpected New error: %v", err)
	}
	err = d.Start(context.Background())
	if !errors.Is(err, disruptor.ErrNoHandlersConfigured) {
		t.Fatalf("expected ErrNoHandlersConfigured, got %v", err)
	}

	_, _ = d.HandleEventsWith(disruptor.EventHandlerFunc[int](func(ctx context.Context, event int, seq int64, endOfBatch bool) error {
		return nil
	}))
	_ = d.Start(context.Background())

	_, err = d.HandleEventsWith(disruptor.EventHandlerFunc[int](func(ctx context.Context, event int, seq int64, endOfBatch bool) error {
		return nil
	}))
	if !errors.Is(err, disruptor.ErrDisruptorStarted) {
		t.Fatalf("expected ErrDisruptorStarted, got %v", err)
	}

	_ = d.Close()
	_, err = d.Publish(1)
	if !errors.Is(err, disruptor.ErrDisruptorStopped) {
		t.Fatalf("expected ErrDisruptorStopped on Publish, got %v", err)
	}
	_, err = d.TryPublish(1)
	if !errors.Is(err, disruptor.ErrDisruptorStopped) {
		t.Fatalf("expected ErrDisruptorStopped on TryPublish, got %v", err)
	}
	_, err = d.PublishBatch([]int{1, 2})
	if !errors.Is(err, disruptor.ErrDisruptorStopped) {
		t.Fatalf("expected ErrDisruptorStopped on PublishBatch, got %v", err)
	}
	_, err = d.TryPublishBatch([]int{1, 2})
	if !errors.Is(err, disruptor.ErrDisruptorStopped) {
		t.Fatalf("expected ErrDisruptorStopped on TryPublishBatch, got %v", err)
	}
}

func TestDisruptor_ConcurrentStressRace(t *testing.T) {
	const (
		bufferSize = 256
		producers  = 4
		items      = 200
	)

	d, _ := disruptor.New[int](
		disruptor.WithBufferSize[int](bufferSize),
		disruptor.WithProducerType[int](disruptor.ProducerTypeMulti),
		disruptor.WithWaitStrategy[int](disruptor.NewYieldWaitStrategy()),
	)

	var consumed atomic.Int64
	done := make(chan struct{})

	_, _ = d.HandleEventsWith(disruptor.EventHandlerFunc[int](func(ctx context.Context, event int, sequence int64, endOfBatch bool) error {
		if consumed.Add(1) == int64(producers*items) {
			close(done)
		}
		return nil
	}))

	_ = d.Start(context.Background())

	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < items; i++ {
				_, _ = d.Publish(worker*items + i)
			}
		}(p)
	}

	wg.Wait()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("stress test timed out: %d / %d", consumed.Load(), producers*items)
	}

	_ = d.Close()
}

func TestDisruptor_TelemetryAndEdgeCases(t *testing.T) {
	// 1. SingleProducer Telemetry & Methods
	dSingle, _ := disruptor.New[int](
		disruptor.WithBufferSize[int](16),
		disruptor.WithProducerType[int](disruptor.ProducerTypeSingle),
	)
	if dSingle.RingBuffer().BufferSize() != 16 {
		t.Fatalf("expected buffer size 16")
	}
	if dSingle.Cursor() != -1 {
		t.Fatalf("expected cursor -1")
	}
	if dSingle.RemainingCapacity() != 16 {
		t.Fatalf("expected remaining capacity 16")
	}

	gate1 := disruptor.NewSequence(-1)
	dSingle.RingBuffer().AddGatingSequences(gate1)
	if len(dSingle.RingBuffer().GatingSequences()) != 1 {
		t.Fatalf("expected 1 gating sequence")
	}
	dSingle.RingBuffer().RemoveGatingSequence(gate1)
	if len(dSingle.RingBuffer().GatingSequences()) != 0 {
		t.Fatalf("expected 0 gating sequences after removal")
	}

	// 2. MultiProducer Telemetry & Methods
	dMulti, _ := disruptor.New[int](
		disruptor.WithBufferSize[int](16),
		disruptor.WithProducerType[int](disruptor.ProducerTypeMulti),
	)
	if dMulti.RingBuffer().BufferSize() != 16 {
		t.Fatalf("expected multi buffer size 16")
	}
	gateMulti := disruptor.NewSequence(-1)
	dMulti.RingBuffer().AddGatingSequences(gateMulti)
	if dMulti.RemainingCapacity() != 16 {
		t.Fatalf("expected multi remaining capacity 16")
	}
	dMulti.RingBuffer().RemoveGatingSequence(gateMulti)
	if len(dMulti.RingBuffer().GatingSequences()) != 0 {
		t.Fatalf("expected 0 gating sequence in multi after removal")
	}

	// MultiProducer TryPublishBatch and PublishRange
	_, err := dMulti.TryPublishBatch([]int{10, 20, 30})
	if err != nil {
		t.Fatalf("TryPublishBatch failed: %v", err)
	}
	if dMulti.Cursor() != 2 {
		t.Fatalf("expected cursor 2, got %d", dMulti.Cursor())
	}

	// 3. Barrier Alert / ClearAlert / IsAlerted
	barrier := dSingle.RingBuffer().NewBarrier()
	if barrier.IsAlerted() {
		t.Fatalf("expected barrier not alerted initially")
	}
	barrier.Alert()
	if !barrier.IsAlerted() {
		t.Fatalf("expected barrier alerted")
	}
	barrier.ClearAlert()
	if barrier.IsAlerted() {
		t.Fatalf("expected barrier not alerted after ClearAlert")
	}

	// 4. BatchEventProcessor IsRunning / Processors list / Halt
	grp, _ := dSingle.HandleEventsWith(disruptor.EventHandlerFunc[int](func(ctx context.Context, event int, seq int64, end bool) error {
		return nil
	}))
	if len(grp.Processors()) != 1 {
		t.Fatalf("expected 1 processor in group")
	}
	proc := grp.Processors()[0]
	if proc.IsRunning() {
		t.Fatalf("expected processor not running before start")
	}
	_ = dSingle.Start(context.Background())
	if !proc.IsRunning() {
		t.Fatalf("expected processor running after start")
	}
	dSingle.Halt()
	if proc.IsRunning() {
		t.Fatalf("expected processor stopped after halt")
	}

	// 5. Default Exception Handler execution
	disruptor.DefaultExceptionHandler[int](errors.New("sample"), 1, 100)

	// 6. SignalAllWhenBlocking on non-blocking wait strategies
	disruptor.NewBusySpinWaitStrategy().SignalAllWhenBlocking()
	disruptor.NewYieldWaitStrategy().SignalAllWhenBlocking()
	disruptor.NewSleepingWaitStrategy().SignalAllWhenBlocking()

	// 7. Sequencer Next/TryNext edge checks
	_, err = dSingle.RingBuffer().Sequencer().Next(0)
	if !errors.Is(err, disruptor.ErrInvalidBatchSize) {
		t.Fatalf("expected ErrInvalidBatchSize on Next(0)")
	}
	_, err = dSingle.RingBuffer().Sequencer().TryNext(0)
	if !errors.Is(err, disruptor.ErrInvalidBatchSize) {
		t.Fatalf("expected ErrInvalidBatchSize on TryNext(0)")
	}
	_, err = dMulti.RingBuffer().Sequencer().Next(0)
	if !errors.Is(err, disruptor.ErrInvalidBatchSize) {
		t.Fatalf("expected ErrInvalidBatchSize on Multi Next(0)")
	}
	_, err = dMulti.RingBuffer().Sequencer().TryNext(0)
	if !errors.Is(err, disruptor.ErrInvalidBatchSize) {
		t.Fatalf("expected ErrInvalidBatchSize on Multi TryNext(0)")
	}
}
