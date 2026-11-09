package future

import (
	"context"
	"testing"
)

func BenchmarkFuture_Resolved_Get(b *testing.B) {
	ctx := context.Background()
	fut := Resolved(42)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			val, _ := fut.Get(ctx)
			if val != 42 {
				b.Fatalf("unexpected value: %d", val)
			}
		}
	})
}

func BenchmarkFuture_Spawn_Get(b *testing.B) {
	ctx := context.Background()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		fut := Spawn(ctx, func(ctx context.Context) (int, error) {
			return i, nil
		})
		_, _ = fut.Get(ctx)
	}
}

func BenchmarkFuture_Promise_Resolve(b *testing.B) {
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		prom, _ := NewPromise[int]()
		prom.Resolve(i)
	}
}

func BenchmarkFuture_Then_Chain(b *testing.B) {
	ctx := context.Background()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		f1 := Resolved(10)
		f2 := Then(f1, func(v int) (int, error) {
			return v * 2, nil
		})
		_, _ = f2.Get(ctx)
	}
}

func BenchmarkFuture_All_10Tasks(b *testing.B) {
	ctx := context.Background()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		futures := make([]*Future[int], 10)
		for j := 0; j < 10; j++ {
			futures[j] = Resolved(j)
		}
		allFut := All(ctx, futures...)
		_, _ = allFut.Get(ctx)
	}
}
