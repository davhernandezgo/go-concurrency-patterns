package saga

import (
	"context"
	"errors"
	"testing"
)

type BenchState struct {
	Value int
}

func BenchmarkSaga_Success(b *testing.B) {
	coord := New[BenchState]()

	coord.AddStep(NewStep(
		"Step1",
		func(ctx context.Context, s *BenchState) error {
			s.Value++
			return nil
		},
		func(ctx context.Context, s *BenchState) error {
			s.Value--
			return nil
		},
	))

	coord.AddStep(NewStep(
		"Step2",
		func(ctx context.Context, s *BenchState) error {
			s.Value *= 2
			return nil
		},
		func(ctx context.Context, s *BenchState) error {
			s.Value /= 2
			return nil
		},
	))

	coord.AddStep(NewStep(
		"Step3",
		func(ctx context.Context, s *BenchState) error {
			s.Value += 10
			return nil
		},
		func(ctx context.Context, s *BenchState) error {
			s.Value -= 10
			return nil
		},
	))

	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			s := BenchState{Value: 1}
			_, _ = coord.Execute(ctx, &s)
		}
	})
}

func BenchmarkSaga_CompensateOnFailure(b *testing.B) {
	coord := New[BenchState](
		WithCompensationRetries[BenchState](0, 0),
	)

	coord.AddStep(NewStep(
		"Step1",
		func(ctx context.Context, s *BenchState) error { return nil },
		func(ctx context.Context, s *BenchState) error { return nil },
	))

	coord.AddStep(NewStep(
		"Step2",
		func(ctx context.Context, s *BenchState) error { return nil },
		func(ctx context.Context, s *BenchState) error { return nil },
	))

	errSimulated := errors.New("simulated failure")
	coord.AddStep(NewStep(
		"Step3Fails",
		func(ctx context.Context, s *BenchState) error { return errSimulated },
		nil,
	))

	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			s := BenchState{Value: 1}
			_, _ = coord.Execute(ctx, &s)
		}
	})
}

func BenchmarkSaga_ConcurrentStepGroups(b *testing.B) {
	coord := New[BenchState]()

	coord.AddStep(NewStep(
		"Init",
		func(ctx context.Context, s *BenchState) error { return nil },
		func(ctx context.Context, s *BenchState) error { return nil },
	))

	coord.AddConcurrentSteps(
		NewStep(
			"ConcurrentA",
			func(ctx context.Context, s *BenchState) error { return nil },
			func(ctx context.Context, s *BenchState) error { return nil },
		),
		NewStep(
			"ConcurrentB",
			func(ctx context.Context, s *BenchState) error { return nil },
			func(ctx context.Context, s *BenchState) error { return nil },
		),
	)

	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			s := BenchState{Value: 1}
			_, _ = coord.Execute(ctx, &s)
		}
	})
}
