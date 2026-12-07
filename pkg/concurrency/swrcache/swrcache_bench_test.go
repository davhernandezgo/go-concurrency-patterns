package swrcache_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/swrcache"
)

func BenchmarkSWRCache_Get_FreshHit(b *testing.B) {
	cache, err := swrcache.New(func(ctx context.Context, key string) (int, error) {
		return 42, nil
	}, swrcache.WithShards[string, int](32), swrcache.WithMaxEntries[string, int](4096))
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	defer func() { _ = cache.Close(context.Background()) }()

	ctx := context.Background()
	for i := 0; i < 64; i++ {
		_ = cache.Set(fmt.Sprintf("key-%d", i), i)
	}
	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = cache.Get(ctx, keys[i&63])
	}
}

func BenchmarkSWRCache_Get_FreshHit_Parallel(b *testing.B) {
	cache, err := swrcache.New(func(ctx context.Context, key int) (int, error) {
		return key, nil
	}, swrcache.WithShards[int, int](64), swrcache.WithMaxEntries[int, int](4096))
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	defer func() { _ = cache.Close(context.Background()) }()

	for i := 0; i < 256; i++ {
		_ = cache.Set(i, i*2)
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			_, _ = cache.Get(ctx, i&255)
		}
	})
}

func BenchmarkSWRCache_Get_CoalescedMiss_Parallel(b *testing.B) {
	var seq atomic.Int64
	cache, err := swrcache.New(func(ctx context.Context, key int) (int64, error) {
		return seq.Add(1), nil
	},
		swrcache.WithShards[int, int64](16),
		swrcache.WithFreshTTL[int, int64](time.Nanosecond),
		swrcache.WithStaleTTL[int, int64](0),
	)
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	defer func() { _ = cache.Close(context.Background()) }()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = cache.Get(ctx, 1)
		}
	})
}
