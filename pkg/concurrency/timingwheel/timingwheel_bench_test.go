package timingwheel_test

import (
	"context"
	"testing"
	"time"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/timingwheel"
)

func BenchmarkTimingWheel_Schedule_Stop(b *testing.B) {
	tw, _ := timingwheel.New(
		timingwheel.WithTick(time.Millisecond),
		timingwheel.WithWheelSize(1024),
	)
	defer func() { _ = tw.Stop() }()

	task := func(ctx context.Context) {}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		t, _ := tw.Schedule(time.Minute, task)
		t.Stop()
	}
}

func BenchmarkTimingWheel_Schedule_Parallel(b *testing.B) {
	tw, _ := timingwheel.New(
		timingwheel.WithTick(time.Millisecond),
		timingwheel.WithWheelSize(1024),
	)
	defer func() { _ = tw.Stop() }()

	task := func(ctx context.Context) {}

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			t, _ := tw.Schedule(time.Minute, task)
			t.Stop()
		}
	})
}

func BenchmarkStdTimer_Schedule_Stop(b *testing.B) {
	fn := func() {}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		t := time.AfterFunc(time.Minute, fn)
		t.Stop()
	}
}

func BenchmarkTimingWheel_DelayedChan(b *testing.B) {
	tw, _ := timingwheel.New(
		timingwheel.WithTick(time.Millisecond),
		timingwheel.WithWheelSize(1024),
	)
	defer func() { _ = tw.Stop() }()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		ch := timingwheel.DelayedChan(tw, time.Millisecond, 42)
		<-ch
	}
}
