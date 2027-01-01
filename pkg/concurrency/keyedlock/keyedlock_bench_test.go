package keyedlock

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
)

func BenchmarkKeyedLock_Uncontended(b *testing.B) {
	kl := MustNew[string]()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		unlock, err := kl.Lock(ctx, "hot-key")
		if err != nil {
			b.Fatal(err)
		}
		unlock()
	}
}

func BenchmarkKeyedLock_MultiKeyParallel(b *testing.B) {
	kl := MustNew[string]()
	ctx := context.Background()
	keys := make([]string, 256)
	for i := range keys {
		keys[i] = fmt.Sprintf("tenant-%d", i)
	}

	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		idx := int(seq.Add(1))
		for pb.Next() {
			key := keys[idx&255]
			unlock, err := kl.Lock(ctx, key)
			if err != nil {
				b.Fatal(err)
			}
			unlock()
			idx++
		}
	})
}

func BenchmarkKeyedLock_TryLockUncontended(b *testing.B) {
	kl := MustNew[int]()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		unlock, ok := kl.TryLock(i & 63)
		if !ok {
			b.Fatal("expected TryLock to succeed")
		}
		unlock()
	}
}
