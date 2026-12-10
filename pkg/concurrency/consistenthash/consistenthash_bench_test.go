package consistenthash_test

import (
	"fmt"
	"testing"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/consistenthash"
)

func BenchmarkConsistentHash_Locate(b *testing.B) {
	ring, err := consistenthash.New[string](consistenthash.WithReplicas[string](128))
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	for i := 0; i < 16; i++ {
		_ = ring.Add(fmt.Sprintf("cache-node-%02d", i))
	}

	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("user:session:%d", i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = ring.Locate(keys[i&63])
	}
}

func BenchmarkConsistentHash_Locate_Parallel(b *testing.B) {
	ring, err := consistenthash.New[string](consistenthash.WithReplicas[string](128))
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	for i := 0; i < 16; i++ {
		_ = ring.Add(fmt.Sprintf("cache-node-%02d", i))
	}

	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("user:session:%d", i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			_, _ = ring.Locate(keys[i&63])
		}
	})
}

func BenchmarkConsistentHash_AcquireRelease_Parallel(b *testing.B) {
	ring, err := consistenthash.New[string](
		consistenthash.WithReplicas[string](64),
		consistenthash.WithLoadFactor[string](1.25),
	)
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	for i := 0; i < 8; i++ {
		_ = ring.Add(fmt.Sprintf("backend-%02d", i))
	}

	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("hot-tenant-%d", i&7)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			lease, err := ring.Acquire(keys[i&63])
			if err == nil {
				lease.Release()
			}
		}
	})
}
