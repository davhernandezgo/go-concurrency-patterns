package semaphore

import (
	"context"
	"testing"
)

func BenchmarkWeightedSemaphore_Uncontended(b *testing.B) {
	sem := MustNew(64)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sem.Acquire(ctx, 2); err != nil {
			b.Fatal(err)
		}
		if err := sem.Release(2); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWeightedSemaphore_Contended(b *testing.B) {
	sem := MustNew(16)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := sem.Acquire(ctx, 2); err != nil {
				b.Fatal(err)
			}
			if err := sem.Release(2); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkWeightedSemaphore_TryAcquire(b *testing.B) {
	sem := MustNew(1024)

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if sem.TryAcquire(1) {
				_ = sem.Release(1)
			}
		}
	})
}
