package actor_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/actor"
)

func TestActor_Tell_FIFOAndIsolation(t *testing.T) {
	t.Parallel()

	sys := actor.NewSystem()
	defer func() { _ = sys.Shutdown(context.Background()) }()

	var received []int
	done := make(chan struct{})
	const total = 200

	ref, err := actor.Spawn(sys, "fifo", func() actor.Handler[int] {
		return func(ctx *actor.Context[int], msg int) error {
			received = append(received, msg)
			if len(received) == total {
				close(done)
			}
			return nil
		}
	}, actor.WithMailboxSize[int](total))
	if err != nil {
		t.Fatalf("Spawn failed: %v", err)
	}

	for i := 0; i < total; i++ {
		if err := ref.Tell(context.Background(), i); err != nil {
			t.Fatalf("Tell(%d) failed: %v", i, err)
		}
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for actor to process all messages")
	}

	if len(received) != total {
		t.Fatalf("expected %d messages, got %d", total, len(received))
	}
	for i := 0; i < total; i++ {
		if received[i] != i {
			t.Fatalf("FIFO violated at index %d: got %d", i, received[i])
		}
	}

	ref.Stop()
	if ref.State() != actor.StateStopped {
		t.Fatalf("expected StateStopped, got %s", ref.State())
	}
	if stats := ref.Stats(); stats.Processed != total {
		t.Fatalf("expected %d processed, got %d", total, stats.Processed)
	}
}

func TestActor_Ask_RequestReplyAndTimeout(t *testing.T) {
	t.Parallel()

	sys := actor.NewSystem()
	defer func() { _ = sys.Shutdown(context.Background()) }()

	type req struct {
		delta int
		delay time.Duration
		reply func(int, error)
	}

	ref, err := actor.Spawn(sys, "counter", func() actor.Handler[req] {
		total := 0
		return func(ctx *actor.Context[req], m req) error {
			if m.delay > 0 {
				select {
				case <-time.After(m.delay):
				case <-ctx.Context().Done():
					return ctx.Context().Err()
				}
			}
			total += m.delta
			m.reply(total, nil)
			return nil
		}
	})
	if err != nil {
		t.Fatalf("Spawn failed: %v", err)
	}

	res1, err := actor.Ask(context.Background(), ref, func(reply func(int, error)) req {
		return req{delta: 10, reply: reply}
	})
	if err != nil || res1 != 10 {
		t.Fatalf("expected (10, nil), got (%d, %v)", res1, err)
	}

	res2, err := actor.Ask(context.Background(), ref, func(reply func(int, error)) req {
		return req{delta: 5, reply: reply}
	})
	if err != nil || res2 != 15 {
		t.Fatalf("expected (15, nil), got (%d, %v)", res2, err)
	}

	timeoutCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = actor.Ask(timeoutCtx, ref, func(reply func(int, error)) req {
		return req{delta: 1, delay: 150 * time.Millisecond, reply: reply}
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

func TestActor_Ask_UnblocksOnPanicAndStopNow(t *testing.T) {
	t.Parallel()

	sys := actor.NewSystem()
	defer func() { _ = sys.Shutdown(context.Background()) }()

	type cmd struct {
		panicNow bool
		block    chan struct{}
		reply    func(string, error)
	}

	started := make(chan struct{})
	blocker := make(chan struct{})

	ref, err := actor.Spawn(sys, "unstable", func() actor.Handler[cmd] {
		return func(ctx *actor.Context[cmd], m cmd) error {
			if m.panicNow {
				panic("boom")
			}
			if m.block != nil {
				close(started)
				<-m.block
			}
			m.reply("ok", nil)
			return nil
		}
	}, actor.WithSupervisor[cmd](actor.OneForOneStrategy(2, time.Second, actor.AlwaysRestart)))
	if err != nil {
		t.Fatalf("Spawn failed: %v", err)
	}

	// 1. Panic inside Ask handler must fail the Ask caller immediately with PanicError
	_, err = actor.Ask(context.Background(), ref, func(reply func(string, error)) cmd {
		return cmd{panicNow: true, reply: reply}
	})
	var pErr *actor.PanicError
	if !errors.As(err, &pErr) {
		t.Fatalf("expected *PanicError from Ask, got %v", err)
	}
	if pErr.Unwrap() != nil {
		t.Fatalf("expected nil Unwrap for string panic, got %v", pErr.Unwrap())
	}

	// 2. Queued Ask must unblock with ErrActorStopped when StopNow() aborts the actor
	if err := ref.Tell(context.Background(), cmd{block: blocker}); err != nil {
		t.Fatalf("Tell blocker failed: %v", err)
	}
	<-started

	askErrCh := make(chan error, 1)
	go func() {
		_, aErr := actor.Ask(context.Background(), ref, func(reply func(string, error)) cmd {
			return cmd{reply: reply}
		})
		askErrCh <- aErr
	}()

	// Give Ask goroutine a moment to enqueue into mailbox before StopNow
	time.Sleep(15 * time.Millisecond)
	close(blocker)
	ref.StopNow()

	select {
	case aErr := <-askErrCh:
		if aErr != nil && !errors.Is(aErr, actor.ErrActorStopped) {
			t.Fatalf("expected nil or ErrActorStopped, got %v", aErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Ask hung after StopNow")
	}
}

func TestActor_MailboxOverflowStrategies(t *testing.T) {
	t.Parallel()

	t.Run("OverflowReject", func(t *testing.T) {
		t.Parallel()
		var deadCount atomic.Int64
		sys := actor.NewSystem(actor.WithDeadLetterHandler(func(dl actor.DeadLetter) {
			deadCount.Add(1)
		}))
		defer func() { _ = sys.Shutdown(context.Background()) }()

		gate := make(chan struct{})
		entered := make(chan struct{})
		ref, err := actor.Spawn(sys, "reject", func() actor.Handler[int] {
			return func(ctx *actor.Context[int], msg int) error {
				if msg == 1 {
					close(entered)
					<-gate
				}
				return nil
			}
		}, actor.WithMailboxSize[int](2), actor.WithOverflowStrategy[int](actor.OverflowReject))
		if err != nil {
			t.Fatalf("Spawn failed: %v", err)
		}

		_ = ref.Tell(context.Background(), 1)
		<-entered
		if err := ref.Tell(context.Background(), 2); err != nil {
			t.Fatalf("expected enqueue 2 to succeed: %v", err)
		}
		if err := ref.Tell(context.Background(), 3); err != nil {
			t.Fatalf("expected enqueue 3 to succeed: %v", err)
		}
		if err := ref.Tell(context.Background(), 4); !errors.Is(err, actor.ErrMailboxFull) {
			t.Fatalf("expected ErrMailboxFull, got %v", err)
		}
		if ok, err := ref.TryTell(5); ok || !errors.Is(err, actor.ErrMailboxFull) {
			t.Fatalf("expected TryTell (false, ErrMailboxFull), got (%v, %v)", ok, err)
		}

		close(gate)
		ref.Stop()
		if ref.Stats().Dropped != 2 || deadCount.Load() != 2 {
			t.Fatalf("expected 2 dropped/deadletters, got dropped=%d dead=%d", ref.Stats().Dropped, deadCount.Load())
		}
	})

	t.Run("OverflowDropNewest", func(t *testing.T) {
		t.Parallel()
		sys := actor.NewSystem()
		defer func() { _ = sys.Shutdown(context.Background()) }()

		gate := make(chan struct{})
		entered := make(chan struct{})
		var got []int
		ref, _ := actor.Spawn(sys, "drop-newest", func() actor.Handler[int] {
			return func(ctx *actor.Context[int], msg int) error {
				if msg == 1 {
					close(entered)
					<-gate
				}
				got = append(got, msg)
				return nil
			}
		}, actor.WithMailboxSize[int](1), actor.WithOverflowStrategy[int](actor.OverflowDropNewest))

		_ = ref.Tell(context.Background(), 1)
		<-entered
		_ = ref.Tell(context.Background(), 2)
		if err := ref.Tell(context.Background(), 3); err != nil {
			t.Fatalf("DropNewest Tell should return nil, got %v", err)
		}

		close(gate)
		ref.Stop()
		if len(got) != 2 || got[0] != 1 || got[1] != 2 {
			t.Fatalf("expected [1, 2], got %v", got)
		}
		if ref.Stats().Dropped != 1 {
			t.Fatalf("expected 1 dropped, got %d", ref.Stats().Dropped)
		}
	})

	t.Run("OverflowDropOldest", func(t *testing.T) {
		t.Parallel()
		sys := actor.NewSystem()
		defer func() { _ = sys.Shutdown(context.Background()) }()

		gate := make(chan struct{})
		entered := make(chan struct{})
		var got []int
		ref, _ := actor.Spawn(sys, "drop-oldest", func() actor.Handler[int] {
			return func(ctx *actor.Context[int], msg int) error {
				if msg == 1 {
					close(entered)
					<-gate
				}
				got = append(got, msg)
				return nil
			}
		}, actor.WithMailboxSize[int](2), actor.WithOverflowStrategy[int](actor.OverflowDropOldest))

		_ = ref.Tell(context.Background(), 1)
		<-entered
		_ = ref.Tell(context.Background(), 2)
		_ = ref.Tell(context.Background(), 3)
		_ = ref.Tell(context.Background(), 4) // should evict 2

		close(gate)
		ref.Stop()
		if len(got) != 3 || got[0] != 1 || got[1] != 3 || got[2] != 4 {
			t.Fatalf("expected [1, 3, 4], got %v", got)
		}
	})

	t.Run("OverflowBlock_ContextAndStop", func(t *testing.T) {
		t.Parallel()
		sys := actor.NewSystem()
		defer func() { _ = sys.Shutdown(context.Background()) }()

		gate := make(chan struct{})
		entered := make(chan struct{})
		ref, _ := actor.Spawn(sys, "block", func() actor.Handler[int] {
			return func(ctx *actor.Context[int], msg int) error {
				if msg == 1 {
					close(entered)
					<-gate
				}
				return nil
			}
		}, actor.WithMailboxSize[int](1), actor.WithOverflowStrategy[int](actor.OverflowBlock))

		_ = ref.Tell(context.Background(), 1)
		<-entered
		_ = ref.Tell(context.Background(), 2)

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := ref.Tell(ctx, 3); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded on full blocking mailbox, got %v", err)
		}

		// Blocked Tell must unblock with ErrActorStopped when Stop() is called
		errCh := make(chan error, 1)
		go func() {
			errCh <- ref.Tell(context.Background(), 4)
		}()
		time.Sleep(15 * time.Millisecond)
		ref.StopAsync()
		close(gate)
		<-ref.Done()

		if err := <-errCh; !errors.Is(err, actor.ErrActorStopped) {
			t.Fatalf("expected ErrActorStopped for blocked sender during Stop, got %v", err)
		}
	})
}

func TestActor_Supervision_RestartResumeStopAndBudget(t *testing.T) {
	t.Parallel()

	t.Run("DirectiveRestart_ResetsStateAndRunsHooks", func(t *testing.T) {
		t.Parallel()
		sys := actor.NewSystem()
		defer func() { _ = sys.Shutdown(context.Background()) }()

		var preStarts, preRestarts, postStops atomic.Int32
		type msg struct {
			op    string
			reply func(int, error)
		}

		ref, err := actor.Spawn(sys, "stateful", func() actor.Handler[msg] {
			state := 0
			return func(ctx *actor.Context[msg], m msg) error {
				switch m.op {
				case "inc":
					state++
					m.reply(state, nil)
				case "crash":
					panic(errors.New("corrupted state"))
				case "get":
					m.reply(state, nil)
				}
				return nil
			}
		},
			actor.WithSupervisor[msg](actor.OneForOneStrategy(3, time.Second, actor.AlwaysRestart)),
			actor.WithLifecycleHooks(actor.LifecycleHooks[msg]{
				PreStart: func(ctx *actor.Context[msg]) error {
					preStarts.Add(1)
					return nil
				},
				PreRestart: func(ctx *actor.Context[msg], reason error) {
					preRestarts.Add(1)
				},
				PostStop: func(ctx *actor.Context[msg]) {
					postStops.Add(1)
				},
			}),
		)
		if err != nil {
			t.Fatalf("Spawn failed: %v", err)
		}

		v, _ := actor.Ask(context.Background(), ref, func(r func(int, error)) msg { return msg{op: "inc", reply: r} })
		if v != 1 {
			t.Fatalf("expected 1, got %d", v)
		}

		_, crashErr := actor.Ask(context.Background(), ref, func(r func(int, error)) msg { return msg{op: "crash", reply: r} })
		var pErr *actor.PanicError
		if !errors.As(crashErr, &pErr) || pErr.Unwrap() == nil {
			t.Fatalf("expected wrapped *PanicError, got %v", crashErr)
		}

		// After restart, closure state must be reset to 0
		v, err = actor.Ask(context.Background(), ref, func(r func(int, error)) msg { return msg{op: "get", reply: r} })
		if err != nil || v != 0 {
			t.Fatalf("expected reset state (0, nil), got (%d, %v)", v, err)
		}

		ref.Stop()
		if preStarts.Load() != 2 || preRestarts.Load() != 1 || postStops.Load() != 1 {
			t.Fatalf("unexpected hook counts: preStart=%d preRestart=%d postStop=%d",
				preStarts.Load(), preRestarts.Load(), postStops.Load())
		}
		if stats := ref.Stats(); stats.Restarts != 1 || stats.Panics != 1 || stats.Failures != 1 {
			t.Fatalf("unexpected stats: %+v", stats)
		}
	})

	t.Run("DirectiveResume_PreservesState", func(t *testing.T) {
		t.Parallel()
		sys := actor.NewSystem()
		defer func() { _ = sys.Shutdown(context.Background()) }()

		type msg struct {
			fail  bool
			reply func(int, error)
		}
		ref, _ := actor.Spawn(sys, "resume", func() actor.Handler[msg] {
			count := 0
			return func(ctx *actor.Context[msg], m msg) error {
				count++
				if m.fail {
					return errors.New("transient error")
				}
				m.reply(count, nil)
				return nil
			}
		}, actor.WithSupervisor[msg](actor.OneForOneStrategy(1, time.Second, actor.AlwaysResume)))

		_, err := actor.Ask(context.Background(), ref, func(r func(int, error)) msg { return msg{fail: true, reply: r} })
		if err == nil {
			t.Fatal("expected transient error")
		}
		v, err := actor.Ask(context.Background(), ref, func(r func(int, error)) msg { return msg{reply: r} })
		if err != nil || v != 2 {
			t.Fatalf("expected preserved count 2, got (%d, %v)", v, err)
		}
	})

	t.Run("RestartBudgetExhaustion_StopsActor", func(t *testing.T) {
		t.Parallel()
		sys := actor.NewSystem()
		defer func() { _ = sys.Shutdown(context.Background()) }()

		strat := actor.SupervisorStrategy{
			Decider:      actor.AlwaysRestart,
			MaxRestarts:  2,
			Window:       time.Second,
			RestartDelay: 2 * time.Millisecond,
			MaxDelay:     4 * time.Millisecond,
		}
		ref, _ := actor.Spawn(sys, "flapping", func() actor.Handler[int] {
			return func(ctx *actor.Context[int], msg int) error {
				return errors.New("always fails")
			}
		}, actor.WithSupervisor[int](strat))

		for i := 0; i < 3; i++ {
			_ = ref.Tell(context.Background(), i)
		}

		select {
		case <-ref.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("expected flapping actor to terminate after exhausting restart budget")
		}

		if stats := ref.Stats(); stats.Restarts != 2 || stats.Failures != 3 {
			t.Fatalf("expected 2 restarts and 3 failures, got %+v", stats)
		}
	})
}

func TestActor_Hierarchy_EscalateAndCascadeStop(t *testing.T) {
	t.Parallel()

	sys := actor.NewSystem()
	defer func() { _ = sys.Shutdown(context.Background()) }()

	var childStopped atomic.Bool
	var childRefMu sync.Mutex
	var childRef *actor.Ref[string]
	childReady := make(chan struct{})

	parentRef, err := actor.Spawn(sys, "parent", func() actor.Handler[string] {
		return func(ctx *actor.Context[string], msg string) error {
			return nil
		}
	},
		actor.WithSupervisor[string](actor.OneForOneStrategy(0, time.Second, actor.AlwaysStop)),
		actor.WithLifecycleHooks(actor.LifecycleHooks[string]{
			PreStart: func(ctx *actor.Context[string]) error {
				c, err := actor.SpawnChild(ctx, "worker", func() actor.Handler[string] {
					return func(cCtx *actor.Context[string], msg string) error {
						if msg == "escalate" {
							return errors.New("fatal child error")
						}
						return nil
					}
				},
					actor.WithSupervisor[string](actor.OneForOneStrategy(0, time.Second, actor.AlwaysEscalate)),
					actor.WithLifecycleHooks(actor.LifecycleHooks[string]{
						PostStop: func(cCtx *actor.Context[string]) {
							childStopped.Store(true)
						},
					}),
				)
				if err != nil {
					return err
				}
				childRefMu.Lock()
				childRef = c
				childRefMu.Unlock()
				close(childReady)
				return nil
			},
		}),
	)
	if err != nil {
		t.Fatalf("Spawn parent failed: %v", err)
	}

	<-childReady
	if !sys.Lookup("parent/worker") {
		t.Fatal("expected hierarchical name parent/worker in system registry")
	}

	childRefMu.Lock()
	c := childRef
	childRefMu.Unlock()

	_ = c.Tell(context.Background(), "escalate")

	select {
	case <-parentRef.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected parent to stop upon child escalation")
	}

	<-c.Done()
	if !childStopped.Load() {
		t.Fatal("expected child PostStop hook to execute")
	}
	if sys.Lookup("parent") || sys.Lookup("parent/worker") {
		t.Fatal("expected parent and child to be unregistered after stop")
	}
}

func TestActor_SelfStop_And_SystemShutdown(t *testing.T) {
	t.Parallel()

	sys := actor.NewSystem(actor.WithDefaultMailboxSize(32))

	var processed atomic.Int32
	ref, err := actor.Spawn(sys, "self-stopper", func() actor.Handler[int] {
		return func(ctx *actor.Context[int], msg int) error {
			processed.Add(1)
			if msg == 3 {
				ctx.Stop()
			}
			return nil
		}
	})
	if err != nil {
		t.Fatalf("Spawn failed: %v", err)
	}

	if _, err := actor.Spawn(sys, "self-stopper", actor.StaticBehavior(func(ctx *actor.Context[int], msg int) error {
		return nil
	})); !errors.Is(err, actor.ErrDuplicateActor) {
		t.Fatalf("expected ErrDuplicateActor, got %v", err)
	}

	if names := sys.ActiveNames(); len(names) != 1 || names[0] != "self-stopper" {
		t.Fatalf("unexpected ActiveNames: %v", names)
	}

	for i := 1; i <= 5; i++ {
		_ = ref.Tell(context.Background(), i)
	}

	<-ref.Done()
	// Graceful self-stop drains queued messages already inside mailbox
	if processed.Load() < 3 {
		t.Fatalf("expected at least 3 processed before self-stop, got %d", processed.Load())
	}

	// Spawn a slow actor to verify Shutdown timeout force-stops remaining actors
	entered := make(chan struct{})
	slowRef, err := actor.Spawn(sys, "slow", func() actor.Handler[int] {
		return func(ctx *actor.Context[int], msg int) error {
			close(entered)
			<-ctx.Context().Done()
			return nil
		}
	})
	if err != nil {
		t.Fatalf("Spawn slow failed: %v", err)
	}
	_ = slowRef.Tell(context.Background(), 1)
	<-entered

	shutCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := sys.Shutdown(shutCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected Shutdown DeadlineExceeded, got %v", err)
	}

	if _, err := actor.Spawn(sys, "after-shutdown", actor.StaticBehavior(func(ctx *actor.Context[int], msg int) error {
		return nil
	})); !errors.Is(err, actor.ErrSystemStopped) {
		t.Fatalf("expected ErrSystemStopped, got %v", err)
	}
	if s := sys.Stats(); s.ActiveActors != 0 || s.TotalSpawned != 2 {
		t.Fatalf("unexpected system stats: %+v", s)
	}
}

func TestActor_ConcurrentTellAndStop_Stress(t *testing.T) {
	t.Parallel()

	sys := actor.NewSystem()
	defer func() { _ = sys.Shutdown(context.Background()) }()

	ref, err := actor.Spawn(sys, "stress", func() actor.Handler[int] {
		sum := 0
		return func(ctx *actor.Context[int], msg int) error {
			sum += msg
			return nil
		}
	}, actor.WithMailboxSize[int](64))
	if err != nil {
		t.Fatalf("Spawn failed: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_ = ref.Tell(context.Background(), id+i)
				_, _ = ref.TryTell(i)
			}
		}(g)
	}

	time.Sleep(5 * time.Millisecond)
	ref.Stop()
	wg.Wait()

	if ref.State() != actor.StateStopped {
		t.Fatalf("expected StateStopped, got %s", ref.State())
	}
}

func TestActor_EdgeCasesAndMetadata(t *testing.T) {
	t.Parallel()

	// Verify State and Directive String() formatting
	states := []actor.State{
		actor.StateStarting,
		actor.StateRunning,
		actor.StateRestarting,
		actor.StateStopping,
		actor.StateStopped,
		actor.State(99),
	}
	expectedStates := []string{"STARTING", "RUNNING", "RESTARTING", "STOPPING", "STOPPED", "UNKNOWN"}
	for i, st := range states {
		if st.String() != expectedStates[i] {
			t.Fatalf("state %d string = %q, want %q", st, st.String(), expectedStates[i])
		}
	}

	dirs := []actor.Directive{
		actor.DirectiveResume,
		actor.DirectiveRestart,
		actor.DirectiveStop,
		actor.DirectiveEscalate,
		actor.Directive(99),
	}
	expectedDirs := []string{"RESUME", "RESTART", "STOP", "ESCALATE", "UNKNOWN"}
	for i, d := range dirs {
		if d.String() != expectedDirs[i] {
			t.Fatalf("directive %d string = %q, want %q", d, d.String(), expectedDirs[i])
		}
	}

	// Invalid configs
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()
	sys := actor.NewSystem(actor.WithSystemContext(rootCtx), actor.WithDefaultMailboxSize(0))
	defer func() { _ = sys.Shutdown(context.Background()) }()

	if _, err := actor.Spawn[int](nil, "a", actor.StaticBehavior(func(*actor.Context[int], int) error { return nil })); !errors.Is(err, actor.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil system, got %v", err)
	}
	if _, err := actor.Spawn[int](sys, "", actor.StaticBehavior(func(*actor.Context[int], int) error { return nil })); !errors.Is(err, actor.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for empty name, got %v", err)
	}
	if _, err := actor.Spawn[int](sys, "bad-cap", actor.StaticBehavior(func(*actor.Context[int], int) error { return nil }), actor.WithMailboxSize[int](0)); !errors.Is(err, actor.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for 0 mailbox, got %v", err)
	}
	if _, err := actor.Ask[int, int](context.Background(), nil, nil); !errors.Is(err, actor.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil Ask args, got %v", err)
	}
	if _, err := actor.SpawnChild[int, int](nil, "c", nil); !errors.Is(err, actor.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil parent, got %v", err)
	}

	// Actor-specific dead-letter callback + EscalateOnExhaustion + nil ctx Tell
	var actorDeadLetters atomic.Int32
	parentRef, err := actor.Spawn(sys, "sup-parent", func() actor.Handler[int] {
		return func(ctx *actor.Context[int], msg int) error {
			if ctx.Name() == "" || ctx.Self() == nil || ctx.System() != sys {
				return errors.New("invalid context")
			}
			return nil
		}
	},
		actor.WithSupervisor[int](actor.OneForOneStrategy(0, time.Second, actor.AlwaysStop)),
		actor.WithLifecycleHooks(actor.LifecycleHooks[int]{
			PreStart: func(ctx *actor.Context[int]) error {
				child, err := actor.SpawnChild(ctx, "exhaust-child", func() actor.Handler[int] {
					return func(cCtx *actor.Context[int], msg int) error {
						return errors.New("fail")
					}
				},
					actor.WithSupervisor[int](actor.SupervisorStrategy{
						Decider:              actor.AlwaysRestart,
						MaxRestarts:          1,
						Window:               time.Second,
						EscalateOnExhaustion: true,
					}),
					actor.WithDeadLetterCallback[int](func(dl actor.DeadLetter) {
						actorDeadLetters.Add(1)
					}),
				)
				if err != nil {
					return err
				}
				_ = child.Tell(nil, 1)
				_ = child.Tell(nil, 2) // exhausts MaxRestarts=1 and escalates to sup-parent
				return nil
			},
		}),
	)
	if err != nil {
		t.Fatalf("Spawn sup-parent failed: %v", err)
	}

	select {
	case <-parentRef.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected sup-parent to stop after child EscalateOnExhaustion")
	}

	// Sending to stopped actor triggers dead letter & ErrActorStopped
	if err := parentRef.Tell(context.Background(), 42); !errors.Is(err, actor.ErrActorStopped) {
		t.Fatalf("expected ErrActorStopped after termination, got %v", err)
	}
	if _, err := actor.Ask(context.Background(), parentRef, func(r func(int, error)) int { return 1 }); !errors.Is(err, actor.ErrActorStopped) {
		t.Fatalf("expected ErrActorStopped on Ask after termination, got %v", err)
	}
}
