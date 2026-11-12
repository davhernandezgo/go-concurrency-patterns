package workstealing

import (
	"context"
	"sync/atomic"
	"testing"
)

func BenchmarkDeque_PushPopBottom(b *testing.B) {
	d := NewDeque[int](256, 0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.PushBottom(i)
		_, _ = d.PopBottom()
	}
}

func BenchmarkDeque_StealBatch(b *testing.B) {
	d := NewDeque[int](1024, 0)
	buf := make([]int, 32)
	for i := 0; i < 64; i++ {
		d.PushBottom(i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stolen := d.StealBatch(buf, 32)
		if d.Len() < 32 {
			for j := 0; j < stolen; j++ {
				d.PushBottom(j)
			}
		}
	}
}

func BenchmarkScheduler_SubmitAndWait_1000Tasks(b *testing.B) {
	sched := New()
	defer sched.Stop()

	ctx := context.Background()
	var counter atomic.Int64
	task := func(ctx context.Context) error {
		counter.Add(1)
		return nil
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < 1000; j++ {
			_ = sched.Submit(ctx, task)
		}
		sched.Wait()
	}
}

func BenchmarkScheduler_ParallelSubmit(b *testing.B) {
	sched := New()
	defer sched.Stop()

	ctx := context.Background()
	task := func(ctx context.Context) error { return nil }

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = sched.Submit(ctx, task)
		}
	})
	b.StopTimer()
	sched.Wait()
}

func BenchmarkScheduler_RecursiveSpawn(b *testing.B) {
	sched := New()
	defer sched.Stop()

	ctx := context.Background()
	var leaf Task
	leaf = func(ctx context.Context) error { return nil }

	root := func(taskCtx context.Context) error {
		for i := 0; i < 16; i++ {
			_ = Spawn(taskCtx, leaf)
		}
		return nil
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = sched.Submit(ctx, root)
		sched.Wait()
	}
}

func BenchmarkScheduler_ParallelMap_1000Items(b *testing.B) {
	sched := New()
	defer sched.Stop()

	ctx := context.Background()
	items := make([]int, 1000)
	for i := range items {
		items[i] = i
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = ParallelMap(sched, ctx, items, func(ctx context.Context, v int) (int, error) {
			return v * v, nil
		})
	}
}
