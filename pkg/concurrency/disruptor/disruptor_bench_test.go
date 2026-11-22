package disruptor_test

import (
	"context"
	"sync"
	"testing"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/disruptor"
)

func BenchmarkSingleProducer_PublishConsume(b *testing.B) {
	const bufSize = 65536
	d, _ := disruptor.New[int64](
		disruptor.WithBufferSize[int64](bufSize),
		disruptor.WithProducerType[int64](disruptor.ProducerTypeSingle),
		disruptor.WithWaitStrategy[int64](disruptor.NewYieldWaitStrategy()),
	)

	_, _ = d.HandleEventsWith(disruptor.EventHandlerFunc[int64](func(ctx context.Context, event int64, seq int64, endOfBatch bool) error {
		return nil
	}))

	_ = d.Start(context.Background())
	defer func() { _ = d.Close() }()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = d.Publish(int64(i))
	}
}

func BenchmarkMultiProducer_ParallelPublish(b *testing.B) {
	const bufSize = 65536
	d, _ := disruptor.New[int64](
		disruptor.WithBufferSize[int64](bufSize),
		disruptor.WithProducerType[int64](disruptor.ProducerTypeMulti),
		disruptor.WithWaitStrategy[int64](disruptor.NewYieldWaitStrategy()),
	)

	_, _ = d.HandleEventsWith(disruptor.EventHandlerFunc[int64](func(ctx context.Context, event int64, seq int64, endOfBatch bool) error {
		return nil
	}))

	_ = d.Start(context.Background())
	defer func() { _ = d.Close() }()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		var i int64
		for pb.Next() {
			i++
			_, _ = d.Publish(i)
		}
	})
}

func BenchmarkBatchPublish_PublishConsume(b *testing.B) {
	const bufSize = 65536
	d, _ := disruptor.New[int64](
		disruptor.WithBufferSize[int64](bufSize),
		disruptor.WithProducerType[int64](disruptor.ProducerTypeSingle),
		disruptor.WithWaitStrategy[int64](disruptor.NewYieldWaitStrategy()),
	)

	_, _ = d.HandleEventsWith(disruptor.EventHandlerFunc[int64](func(ctx context.Context, event int64, seq int64, endOfBatch bool) error {
		return nil
	}))

	_ = d.Start(context.Background())
	defer func() { _ = d.Close() }()

	batch := make([]int64, 32)
	for i := range batch {
		batch[i] = int64(i)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = d.PublishBatch(batch)
	}
}

func BenchmarkDiamondPipeline(b *testing.B) {
	const bufSize = 65536
	d, _ := disruptor.New[int64](
		disruptor.WithBufferSize[int64](bufSize),
		disruptor.WithProducerType[int64](disruptor.ProducerTypeSingle),
		disruptor.WithWaitStrategy[int64](disruptor.NewYieldWaitStrategy()),
	)

	journaler := disruptor.EventHandlerFunc[int64](func(ctx context.Context, event int64, seq int64, endOfBatch bool) error {
		return nil
	})
	replicator := disruptor.EventHandlerFunc[int64](func(ctx context.Context, event int64, seq int64, endOfBatch bool) error {
		return nil
	})
	businessLogic := disruptor.EventHandlerFunc[int64](func(ctx context.Context, event int64, seq int64, endOfBatch bool) error {
		return nil
	})

	stage1, _ := d.HandleEventsWith(journaler, replicator)
	_, _ = stage1.Then(businessLogic)

	_ = d.Start(context.Background())
	defer func() { _ = d.Close() }()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = d.Publish(int64(i))
	}
}

func BenchmarkChannel_Baseline(b *testing.B) {
	ch := make(chan int64, 65536)
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		for range ch {
		}
	}()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		ch <- int64(i)
	}

	close(ch)
	wg.Wait()
}
