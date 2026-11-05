package adaptivelimit

import (
	"context"
	"testing"
	"time"
)

func BenchmarkLimiter_TryAcquire_Release(b *testing.B) {
	limiter := New(
		WithInitialLimit(100),
		WithLimitBounds(10, 500),
	)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		tok, ok := limiter.TryAcquire()
		if ok {
			tok.OnSuccess()
		}
	}
}

func BenchmarkLimiter_Acquire_Parallel(b *testing.B) {
	limiter := New(
		WithInitialLimit(50),
		WithLimitBounds(10, 200),
		WithQueue(1000, 100*time.Millisecond),
	)

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tok, err := limiter.Acquire(ctx)
			if err == nil {
				tok.OnSuccess()
			}
		}
	})
}

func BenchmarkLimiter_Vegas_Update(b *testing.B) {
	vegas := NewVegasAlgorithm()
	sample := Sample{
		RTT:        15 * time.Millisecond,
		InFlight:   12,
		MinRTT:     10 * time.Millisecond,
		HasDropped: false,
	}

	limit := 20.0
	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		limit = vegas.Update(sample, limit)
	}
}

func BenchmarkLimiter_Gradient_Update(b *testing.B) {
	grad := NewGradientAlgorithm()
	sample := Sample{
		RTT:        15 * time.Millisecond,
		InFlight:   12,
		MinRTT:     10 * time.Millisecond,
		HasDropped: false,
	}

	limit := 20.0
	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		limit = grad.Update(sample, limit)
	}
}
