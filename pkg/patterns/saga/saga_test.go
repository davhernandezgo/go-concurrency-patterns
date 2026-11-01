package saga

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type TestOrderState struct {
	mu           sync.Mutex
	OrderID      string
	Authorized   bool
	ReservedInv  bool
	PointsEarned int
	Shipped      bool
	AuditTrail   []string
}

func (s *TestOrderState) AppendAudit(action string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.AuditTrail = append(s.AuditTrail, action)
}

func TestSaga_LinearSuccess(t *testing.T) {
	coord := New[TestOrderState]()

	coord.AddStep(NewStep(
		"AuthorizePayment",
		func(ctx context.Context, s *TestOrderState) error {
			s.Authorized = true
			s.AppendAudit("AUTH_PAYMENT")
			return nil
		},
		func(ctx context.Context, s *TestOrderState) error {
			s.Authorized = false
			s.AppendAudit("REFUND_PAYMENT")
			return nil
		},
	))

	coord.AddStep(NewStep(
		"ReserveInventory",
		func(ctx context.Context, s *TestOrderState) error {
			s.ReservedInv = true
			s.AppendAudit("RESERVE_INVENTORY")
			return nil
		},
		func(ctx context.Context, s *TestOrderState) error {
			s.ReservedInv = false
			s.AppendAudit("RELEASE_INVENTORY")
			return nil
		},
	))

	coord.AddStep(NewStep(
		"GenerateShippingLabel",
		func(ctx context.Context, s *TestOrderState) error {
			s.Shipped = true
			s.AppendAudit("GENERATE_SHIPPING")
			return nil
		},
		func(ctx context.Context, s *TestOrderState) error {
			s.Shipped = false
			s.AppendAudit("CANCEL_SHIPPING")
			return nil
		},
	))

	state := &TestOrderState{OrderID: "ORD-101"}
	res, err := coord.Execute(context.Background(), state)
	if err != nil {
		t.Fatalf("expected saga to succeed, got: %v", err)
	}

	if !res.Successful || res.Compensated {
		t.Fatalf("unexpected result flags: %+v", res)
	}

	if !state.Authorized || !state.ReservedInv || !state.Shipped {
		t.Errorf("state not fully executed: %+v", state)
	}

	if len(state.AuditTrail) != 3 {
		t.Fatalf("expected 3 audit events, got %d: %v", len(state.AuditTrail), state.AuditTrail)
	}

	stats := coord.Stats()
	if stats.TotalSagas != 1 || stats.SuccessfulSagas != 1 || stats.CompensatedSagas != 0 {
		t.Errorf("unexpected stats: %+v", stats)
	}
}

func TestSaga_LinearFailure_LIFORollback(t *testing.T) {
	coord := New[TestOrderState]()

	coord.AddStep(NewStep(
		"AuthorizePayment",
		func(ctx context.Context, s *TestOrderState) error {
			s.Authorized = true
			s.AppendAudit("AUTH_PAYMENT")
			return nil
		},
		func(ctx context.Context, s *TestOrderState) error {
			s.Authorized = false
			s.AppendAudit("REFUND_PAYMENT")
			return nil
		},
	))

	coord.AddStep(NewStep(
		"ReserveInventory",
		func(ctx context.Context, s *TestOrderState) error {
			s.ReservedInv = true
			s.AppendAudit("RESERVE_INVENTORY")
			return nil
		},
		func(ctx context.Context, s *TestOrderState) error {
			s.ReservedInv = false
			s.AppendAudit("RELEASE_INVENTORY")
			return nil
		},
	))

	// Step 3 fails
	errWarehouseUnavailable := errors.New("warehouse network timeout")
	coord.AddStep(NewStep(
		"GenerateShippingLabel",
		func(ctx context.Context, s *TestOrderState) error {
			s.AppendAudit("FAIL_SHIPPING")
			return errWarehouseUnavailable
		},
		func(ctx context.Context, s *TestOrderState) error {
			s.Shipped = false
			s.AppendAudit("CANCEL_SHIPPING")
			return nil
		},
	))

	state := &TestOrderState{OrderID: "ORD-102"}
	res, err := coord.Execute(context.Background(), state)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var sagaErr *SagaError
	if !errors.As(err, &sagaErr) {
		t.Fatalf("expected SagaError, got %T: %v", err, err)
	}

	if !errors.Is(sagaErr, errWarehouseUnavailable) {
		t.Errorf("expected root error to unwrap, got: %v", sagaErr)
	}

	if sagaErr.FailedStep != "GenerateShippingLabel" {
		t.Errorf("expected failed step 'GenerateShippingLabel', got '%s'", sagaErr.FailedStep)
	}

	if !res.Compensated || res.Successful {
		t.Fatalf("expected saga to be marked compensated: %+v", res)
	}

	// Verify rollback state
	if state.Authorized || state.ReservedInv {
		t.Errorf("state was not rolled back properly: %+v", state)
	}

	// Verify LIFO rollback order: AUTH -> RESERVE -> FAIL_SHIPPING -> RELEASE_INVENTORY -> REFUND_PAYMENT
	expectedAudit := []string{
		"AUTH_PAYMENT",
		"RESERVE_INVENTORY",
		"FAIL_SHIPPING",
		"RELEASE_INVENTORY",
		"REFUND_PAYMENT",
	}

	if len(state.AuditTrail) != len(expectedAudit) {
		t.Fatalf("audit trail length mismatch: got %v, want %v", state.AuditTrail, expectedAudit)
	}

	for i := range expectedAudit {
		if state.AuditTrail[i] != expectedAudit[i] {
			t.Errorf("audit[%d]: got %s, want %s", i, state.AuditTrail[i], expectedAudit[i])
		}
	}

	stats := coord.Stats()
	if stats.CompensatedSagas != 1 || stats.SuccessfulSagas != 0 {
		t.Errorf("unexpected stats: %+v", stats)
	}
}

func TestSaga_ConcurrentStepsGroup(t *testing.T) {
	coord := New[TestOrderState]()

	coord.AddStep(NewStep(
		"AuthorizePayment",
		func(ctx context.Context, s *TestOrderState) error {
			s.Authorized = true
			s.AppendAudit("AUTH_PAYMENT")
			return nil
		},
		func(ctx context.Context, s *TestOrderState) error {
			s.Authorized = false
			s.AppendAudit("REFUND_PAYMENT")
			return nil
		},
	))

	// Add concurrent group
	coord.AddConcurrentSteps(
		NewStep(
			"ReserveInventory",
			func(ctx context.Context, s *TestOrderState) error {
				time.Sleep(5 * time.Millisecond)
				s.ReservedInv = true
				s.AppendAudit("RESERVE_INVENTORY")
				return nil
			},
			func(ctx context.Context, s *TestOrderState) error {
				s.ReservedInv = false
				s.AppendAudit("RELEASE_INVENTORY")
				return nil
			},
		),
		NewStep(
			"AwardPoints",
			func(ctx context.Context, s *TestOrderState) error {
				time.Sleep(5 * time.Millisecond)
				s.PointsEarned = 150
				s.AppendAudit("AWARD_POINTS")
				return nil
			},
			func(ctx context.Context, s *TestOrderState) error {
				s.PointsEarned = 0
				s.AppendAudit("REVOKE_POINTS")
				return nil
			},
		),
	)

	state := &TestOrderState{OrderID: "ORD-103"}
	res, err := coord.Execute(context.Background(), state)
	if err != nil {
		t.Fatalf("expected success, got: %v", err)
	}

	if !res.Successful || !state.Authorized || !state.ReservedInv || state.PointsEarned != 150 {
		t.Errorf("concurrent group did not finish correctly: %+v", state)
	}
}

func TestSaga_ConcurrentStepFailureRollback(t *testing.T) {
	coord := New[TestOrderState]()

	coord.AddStep(NewStep(
		"AuthorizePayment",
		func(ctx context.Context, s *TestOrderState) error {
			s.Authorized = true
			s.AppendAudit("AUTH_PAYMENT")
			return nil
		},
		func(ctx context.Context, s *TestOrderState) error {
			s.Authorized = false
			s.AppendAudit("REFUND_PAYMENT")
			return nil
		},
	))

	errInventoryDepleted := errors.New("out of stock")

	// Concurrent group where one step fails
	coord.AddConcurrentSteps(
		NewStep(
			"ReserveInventory",
			func(ctx context.Context, s *TestOrderState) error {
				return errInventoryDepleted
			},
			func(ctx context.Context, s *TestOrderState) error {
				s.ReservedInv = false
				s.AppendAudit("RELEASE_INVENTORY")
				return nil
			},
		),
		NewStep(
			"AwardPoints",
			func(ctx context.Context, s *TestOrderState) error {
				time.Sleep(20 * time.Millisecond)
				s.PointsEarned = 50
				return nil
			},
			func(ctx context.Context, s *TestOrderState) error {
				s.PointsEarned = 0
				s.AppendAudit("REVOKE_POINTS")
				return nil
			},
		),
	)

	state := &TestOrderState{OrderID: "ORD-104"}
	res, err := coord.Execute(context.Background(), state)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	if !res.Compensated {
		t.Errorf("expected saga to be compensated")
	}

	// AuthorizePayment must have been rolled back
	if state.Authorized {
		t.Errorf("expected Authorized to be rolled back to false")
	}
}

func TestSaga_ContextCancellation(t *testing.T) {
	coord := New[TestOrderState](
		WithRollbackTimeout[TestOrderState](2 * time.Second),
	)

	coord.AddStep(NewStep(
		"Step1",
		func(ctx context.Context, s *TestOrderState) error {
			s.Authorized = true
			return nil
		},
		func(ctx context.Context, s *TestOrderState) error {
			s.Authorized = false
			s.AppendAudit("COMPENSATE_STEP1")
			return nil
		},
	))

	coord.AddStep(NewStep(
		"Step2Hangs",
		func(ctx context.Context, s *TestOrderState) error {
			select {
			case <-time.After(200 * time.Millisecond):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		func(ctx context.Context, s *TestOrderState) error {
			return nil
		},
	))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	state := &TestOrderState{}
	res, err := coord.Execute(ctx, state)
	if err == nil {
		t.Fatal("expected context cancellation error")
	}

	if !res.Compensated {
		t.Errorf("expected compensation even after context cancellation")
	}

	if state.Authorized {
		t.Errorf("expected Step1 to be rolled back after cancellation")
	}
}

func TestSaga_CompensationRetrySuccess(t *testing.T) {
	coord := New[TestOrderState](
		WithCompensationRetries[TestOrderState](3, 5*time.Millisecond),
	)

	var compAttempts atomic.Int32

	coord.AddStep(NewStep(
		"UnstableCompensationStep",
		func(ctx context.Context, s *TestOrderState) error {
			return nil
		},
		func(ctx context.Context, s *TestOrderState) error {
			attempt := compAttempts.Add(1)
			if attempt < 3 {
				return errors.New("transient network error on refund")
			}
			return nil
		},
	))

	coord.AddStep(NewStep(
		"FailingStep",
		func(ctx context.Context, s *TestOrderState) error {
			return errors.New("fatal business rule failure")
		},
		nil,
	))

	state := &TestOrderState{}
	res, err := coord.Execute(context.Background(), state)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	if !res.Compensated {
		t.Fatalf("expected compensation to succeed after retries, got logs: %+v", res.Logs)
	}

	if compAttempts.Load() != 3 {
		t.Errorf("expected 3 compensation attempts, got %d", compAttempts.Load())
	}
}

type testObserver struct {
	NoopObserver[TestOrderState]
	starts atomic.Int32
	succs  atomic.Int32
	fails  atomic.Int32
}

func (o *testObserver) OnStepStart(name string, state *TestOrderState) {
	o.starts.Add(1)
}

func (o *testObserver) OnStepSuccess(name string, state *TestOrderState, d time.Duration) {
	o.succs.Add(1)
}

func (o *testObserver) OnStepFailure(name string, state *TestOrderState, err error, d time.Duration) {
	o.fails.Add(1)
}

func TestSaga_ObserverHooks(t *testing.T) {
	obs := &testObserver{}
	coord := New[TestOrderState](WithObserver[TestOrderState](obs))

	coord.AddStep(NewStep(
		"StepA",
		func(ctx context.Context, s *TestOrderState) error { return nil },
		nil,
	))
	coord.AddStep(NewStep(
		"StepB",
		func(ctx context.Context, s *TestOrderState) error { return errors.New("fail B") },
		nil,
	))

	state := &TestOrderState{}
	_, _ = coord.Execute(context.Background(), state)

	if obs.starts.Load() != 2 {
		t.Errorf("expected 2 starts, got %d", obs.starts.Load())
	}
	if obs.succs.Load() != 1 {
		t.Errorf("expected 1 success, got %d", obs.succs.Load())
	}
	if obs.fails.Load() != 1 {
		t.Errorf("expected 1 failure, got %d", obs.fails.Load())
	}
}

func TestSaga_EmptyValidation(t *testing.T) {
	coord := New[TestOrderState]()
	_, err := coord.Execute(context.Background(), &TestOrderState{})
	if !errors.Is(err, ErrEmptySaga) {
		t.Errorf("expected ErrEmptySaga, got: %v", err)
	}
}

func TestSaga_ConcurrentStressRace(t *testing.T) {
	coord := New[int]()

	coord.AddStep(NewStep(
		"Step1",
		func(ctx context.Context, val *int) error { return nil },
		func(ctx context.Context, val *int) error { return nil },
	))
	coord.AddStep(NewStep(
		"Step2",
		func(ctx context.Context, val *int) error { return nil },
		func(ctx context.Context, val *int) error { return nil },
	))

	var wg sync.WaitGroup
	workers := 20
	iterations := 50

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				val := 42
				res, err := coord.Execute(context.Background(), &val)
				if err != nil || !res.Successful {
					t.Errorf("concurrent saga failed: %v", err)
				}
			}
		}()
	}

	wg.Wait()

	stats := coord.Stats()
	expected := uint64(workers * iterations)
	if stats.TotalSagas != expected || stats.SuccessfulSagas != expected {
		t.Errorf("stats mismatch: got TotalSagas=%d, want %d", stats.TotalSagas, expected)
	}
}
