package batcher_test

import (
	"context"
	"testing"
	"time"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/batcher"
)

func BenchmarkBatcher_Submit_Async(b *testing.B) {
	bat, err := batcher.NewAsync(func(ctx context.Context, items []int) error {
		return nil
	},
		batcher.WithMaxBatchSize[int, struct{}](128),
		batcher.WithMaxQueueSize[int, struct{}](16384),
		batcher.WithMaxConcurrentFlushes[int, struct{}](4),
		batcher.WithMaxWait[int, struct{}](time.Millisecond),
	)
	if err != nil {
		b.Fatalf("NewAsync failed: %v", err)
	}
	defer func() { _ = bat.Shutdown(context.Background()) }()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if err := bat.Submit(ctx, i); err != nil {
			b.Fatalf("Submit failed: %v", err)
		}
	}
	b.StopTimer()
	_ = bat.Flush(ctx)
}

func BenchmarkBatcher_Execute_GroupCommit_Parallel(b *testing.B) {
	bat, err := batcher.New(func(ctx context.Context, items []int) ([]int, error) {
		out := make([]int, len(items))
		for i, v := range items {
			out[i] = v + 1
		}
		return out, nil
	},
		batcher.WithMaxBatchSize[int, int](8),
		batcher.WithMaxQueueSize[int, int](8192),
		batcher.WithMaxConcurrentFlushes[int, int](4),
		batcher.WithMaxWait[int, int](50*time.Microsecond),
	)
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	defer func() { _ = bat.Shutdown(context.Background()) }()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			res, err := bat.Execute(ctx, i)
			if err != nil || res != i+1 {
				b.Fatalf("unexpected Execute result (%d, %v)", res, err)
			}
		}
	})
}

func BenchmarkBatcher_TrySubmit_DropOldest(b *testing.B) {
	bat, err := batcher.NewAsync(func(ctx context.Context, items []int) error {
		return nil
	},
		batcher.WithMaxBatchSize[int, struct{}](64),
		batcher.WithMaxQueueSize[int, struct{}](1024),
		batcher.WithMaxConcurrentFlushes[int, struct{}](2),
		batcher.WithOverflowStrategy[int, struct{}](batcher.OverflowDropOldest),
		batcher.WithMaxWait[int, struct{}](time.Millisecond),
	)
	if err != nil {
		b.Fatalf("NewAsync failed: %v", err)
	}
	defer func() { _ = bat.Shutdown(context.Background()) }()

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			_ = bat.TrySubmit(i)
		}
	})
}
