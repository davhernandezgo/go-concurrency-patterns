package actor_test

import (
	"context"
	"testing"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/actor"
)

func BenchmarkActor_Tell(b *testing.B) {
	sys := actor.NewSystem()
	defer func() { _ = sys.Shutdown(context.Background()) }()

	ref, err := actor.Spawn(sys, "bench-tell", actor.StaticBehavior(func(ctx *actor.Context[int], msg int) error {
		return nil
	}), actor.WithMailboxSize[int](4096), actor.WithOverflowStrategy[int](actor.OverflowBlock))
	if err != nil {
		b.Fatalf("Spawn failed: %v", err)
	}
	defer ref.Stop()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if err := ref.Tell(ctx, i); err != nil {
			b.Fatalf("Tell failed: %v", err)
		}
	}
}

func BenchmarkActor_Tell_Parallel(b *testing.B) {
	sys := actor.NewSystem()
	defer func() { _ = sys.Shutdown(context.Background()) }()

	ref, err := actor.Spawn(sys, "bench-tell-parallel", actor.StaticBehavior(func(ctx *actor.Context[int], msg int) error {
		return nil
	}), actor.WithMailboxSize[int](8192), actor.WithOverflowStrategy[int](actor.OverflowBlock))
	if err != nil {
		b.Fatalf("Spawn failed: %v", err)
	}
	defer ref.Stop()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			_ = ref.Tell(ctx, i)
		}
	})
}

func BenchmarkActor_Ask_RoundTrip(b *testing.B) {
	sys := actor.NewSystem()
	defer func() { _ = sys.Shutdown(context.Background()) }()

	type req struct {
		val   int
		reply func(int, error)
	}

	ref, err := actor.Spawn(sys, "bench-ask", func() actor.Handler[req] {
		return func(ctx *actor.Context[req], m req) error {
			m.reply(m.val+1, nil)
			return nil
		}
	}, actor.WithMailboxSize[req](1024))
	if err != nil {
		b.Fatalf("Spawn failed: %v", err)
	}
	defer ref.Stop()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		res, err := actor.Ask(ctx, ref, func(reply func(int, error)) req {
			return req{val: i, reply: reply}
		})
		if err != nil || res != i+1 {
			b.Fatalf("unexpected Ask result: (%d, %v)", res, err)
		}
	}
}

func BenchmarkActor_DropOldest_Overflow(b *testing.B) {
	sys := actor.NewSystem()
	defer func() { _ = sys.Shutdown(context.Background()) }()

	ref, err := actor.Spawn(sys, "bench-drop-oldest", actor.StaticBehavior(func(ctx *actor.Context[int], msg int) error {
		return nil
	}), actor.WithMailboxSize[int](64), actor.WithOverflowStrategy[int](actor.OverflowDropOldest))
	if err != nil {
		b.Fatalf("Spawn failed: %v", err)
	}
	defer ref.Stop()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			_ = ref.Tell(ctx, i)
		}
	})
}
