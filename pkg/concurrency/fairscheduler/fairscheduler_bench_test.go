package fairscheduler_test

import (
	"context"
	"testing"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/fairscheduler"
)

func BenchmarkFairScheduler_TrySubmit_MultiTenant(b *testing.B) {
	s, err := fairscheduler.NewAsync(func(ctx context.Context, tenant int, item int) error {
		return nil
	},
		fairscheduler.WithWorkers[int, int, struct{}](4),
		fairscheduler.WithMaxQueuePerTenant[int, int, struct{}](4096),
		fairscheduler.WithOverflowStrategy[int, int, struct{}](fairscheduler.OverflowDropOldest),
	)
	if err != nil {
		b.Fatalf("NewAsync failed: %v", err)
	}
	defer func() { _ = s.Shutdown(context.Background()) }()

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_ = s.TrySubmit(i&7, i)
	}
}

func BenchmarkFairScheduler_Execute_Parallel(b *testing.B) {
	s, err := fairscheduler.New(func(ctx context.Context, tenant int, item int) (int, error) {
		return item + 1, nil
	},
		fairscheduler.WithWorkers[int, int, int](8),
		fairscheduler.WithMaxQueuePerTenant[int, int, int](1024),
		fairscheduler.WithTenantWeight[int, int, int](0, 3),
		fairscheduler.WithTenantWeight[int, int, int](1, 2),
		fairscheduler.WithTenantWeight[int, int, int](2, 1),
	)
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	defer func() { _ = s.Shutdown(context.Background()) }()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			res, err := s.Execute(ctx, i&3, i)
			if err != nil || res != i+1 {
				b.Fatalf("unexpected Execute result (%d, %v)", res, err)
			}
		}
	})
}

func BenchmarkFairScheduler_DRR_Contention_8Tenants(b *testing.B) {
	s, err := fairscheduler.NewAsync(func(ctx context.Context, tenant int, item int) error {
		return nil
	},
		fairscheduler.WithWorkers[int, int, struct{}](4),
		fairscheduler.WithMaxQueuePerTenant[int, int, struct{}](4096),
		fairscheduler.WithOverflowStrategy[int, int, struct{}](fairscheduler.OverflowDropOldest),
		fairscheduler.WithBaseQuantum[int, int, struct{}](4),
	)
	if err != nil {
		b.Fatalf("NewAsync failed: %v", err)
	}
	defer func() { _ = s.Shutdown(context.Background()) }()

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			_ = s.TrySubmit(i&7, i)
		}
	})
}
