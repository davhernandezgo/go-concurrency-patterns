package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/actor"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/adaptivelimit"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/batcher"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/bulkhead"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/circuitbreaker"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/consistenthash"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/disruptor"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/fairscheduler"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/fanout"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/future"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/hedged"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/keyedlock"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/pipeline"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/pubsub"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/ratelimiter"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/retry"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/scattergather"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/semaphore"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/singleflight"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/swrcache"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/timingwheel"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/workerpool"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/concurrency/workstealing"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/patterns/functionaloptions"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/patterns/middleware"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/patterns/saga"
	"github.com/davhernandezgo/go-concurrency-patterns/pkg/patterns/strategy"
)

func main() {
	fmt.Println("==================================================================")
	fmt.Println(" 🚀 Go Concurrency & Design Patterns Suite - by David Hernandez ")
	fmt.Println("==================================================================")

	runWorkerPoolDemo()
	runPipelineDemo()
	runFanOutFanInDemo()
	runCircuitBreakerDemo()
	runRateLimiterDemo()
	runFunctionalOptionsDemo()
	runStrategyDemo()
	runMiddlewareDemo()
	runSingleflightDemo()
	runPubSubDemo()
	runHedgedDemo()
	runBulkheadDemo()
	runRetryDemo()
	runScatterGatherDemo()
	runSagaDemo()
	runAdaptiveLimitDemo()
	runFutureDemo()
	runWorkStealingDemo()
	runTimingWheelDemo()
	runDisruptorDemo()
	runActorDemo()
	runBatcherDemo()
	runFairSchedulerDemo()
	runSWRCacheDemo()
	runConsistentHashDemo()
	runWeightedSemaphoreDemo()
	runKeyedLockDemo()

	fmt.Println("\n✨ All pattern demonstrations finished successfully!")
}

func runWorkerPoolDemo() {
	fmt.Println("\n--- [1] Concurrency: Worker Pool Pattern ---")
	handler := func(ctx context.Context, taskID int) (string, error) {
		time.Sleep(10 * time.Millisecond)
		return fmt.Sprintf("Processed payload-%d", taskID), nil
	}

	pool := workerpool.New[int, string](4, 10, handler)
	pool.Start()

	go func() {
		for i := 1; i <= 8; i++ {
			_ = pool.Submit(context.Background(), i)
		}
		pool.Stop()
	}()

	for res := range pool.Results() {
		fmt.Printf(" [WorkerPool Output] %s (err: %v)\n", res.Value, res.Err)
	}
}

func runPipelineDemo() {
	fmt.Println("\n--- [2] Concurrency: Multi-Stage Processing Pipeline ---")
	ctx := context.Background()

	// Stage 1: Generator
	nums := pipeline.Generator(ctx, 10, 15, 20, 25, 30)

	// Stage 2: Filter (multiples of 10)
	evens := pipeline.Filter(ctx, nums, func(n int) bool {
		return n%10 == 0
	})

	// Stage 3: Map (Transform)
	formatted := pipeline.Map(ctx, evens, func(ctx context.Context, n int) string {
		return fmt.Sprintf("Metric: %d req/sec", n)
	})

	for item := range formatted {
		fmt.Printf(" [Pipeline Stage 3] %s\n", item)
	}
}

func runFanOutFanInDemo() {
	fmt.Println("\n--- [3] Concurrency: Fan-Out / Fan-In Pattern ---")
	ctx := context.Background()
	in := make(chan int, 6)
	for i := 1; i <= 6; i++ {
		in <- i
	}
	close(in)

	workerFn := func(ctx context.Context, item int) string {
		time.Sleep(5 * time.Millisecond)
		return fmt.Sprintf("Hash(Item-%d)=0x%X", item, item*1337)
	}

	workerChannels := fanout.FanOut(ctx, in, 3, workerFn)
	merged := fanout.FanIn(ctx, workerChannels...)

	for res := range merged {
		fmt.Printf(" [Fan-In Result] %s\n", res)
	}
}

func runCircuitBreakerDemo() {
	fmt.Println("\n--- [4] Concurrency: Resilient Circuit Breaker ---")
	cb := circuitbreaker.New(circuitbreaker.Config{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		Timeout:          50 * time.Millisecond,
	})

	fmt.Printf(" Initial State: %s\n", cb.State())

	// Fail twice
	for i := 1; i <= 2; i++ {
		_, _ = circuitbreaker.Execute(cb, func() (string, error) {
			return "", fmt.Errorf("connection timeout %d", i)
		})
	}
	fmt.Printf(" State after 2 failures: %s\n", cb.State())

	// Try while Open
	_, err := circuitbreaker.Execute(cb, func() (string, error) {
		return "data", nil
	})
	fmt.Printf(" Request while Open: error = '%v'\n", err)

	// Cooldown
	time.Sleep(60 * time.Millisecond)
	fmt.Printf(" State after cooldown: %s\n", cb.State())

	// Recover
	val, _ := circuitbreaker.Execute(cb, func() (string, error) {
		return "recovered-data", nil
	})
	fmt.Printf(" Request after recovery: '%s', new state: %s\n", val, cb.State())
}

func runRateLimiterDemo() {
	fmt.Println("\n--- [5] Concurrency: Token Bucket Rate Limiter ---")
	tb := ratelimiter.NewTokenBucket(10, 2) // 10 tokens/sec, capacity 2

	for i := 1; i <= 4; i++ {
		allowed := tb.Allow()
		fmt.Printf(" Request %d: allowed = %v\n", i, allowed)
	}
}

func runFunctionalOptionsDemo() {
	fmt.Println("\n--- [6] GoF / Idiomatic: Functional Options Pattern ---")
	srv, err := functionaloptions.NewServer("api.prod.cloud",
		functionaloptions.WithPort(443),
		functionaloptions.WithTimeout(15*time.Second),
		functionaloptions.WithMaxConns(10000),
		functionaloptions.WithTLS(true),
		functionaloptions.WithRateLimiter(true),
	)
	if err != nil {
		log.Fatalf("failed to create server: %v", err)
	}
	fmt.Printf(" Configured Server: host=%s:%d, timeout=%v, maxConns=%d, TLS=%v, RateLimiter=%v\n",
		srv.Host(), srv.Port(), srv.Timeout(), srv.MaxConns(), srv.TLSEnabled(), srv.RateLimiter())
}

func runStrategyDemo() {
	fmt.Println("\n--- [7] GoF: Dynamic Strategy Pattern ---")
	ctx := context.Background()
	cc := &strategy.CreditCardStrategy{CardNumber: "4111222233339876", CVV: "888"}
	crypto := &strategy.CryptoStrategy{WalletAddress: "0xDA71c845175574b885D", Network: "POLYGON"}

	payment := strategy.NewPaymentContext(cc)
	res1, _ := payment.ExecutePayment(ctx, 250.0)
	fmt.Printf(" Executed: %+v\n", res1)

	payment.SetStrategy(crypto)
	res2, _ := payment.ExecutePayment(ctx, 500.0)
	fmt.Printf(" Executed: %+v\n", res2)
}

func runMiddlewareDemo() {
	fmt.Println("\n--- [8] GoF / Idiomatic: HTTP Middleware Decorator Chain ---")
	chain := middleware.Chain(
		middleware.RequestID(func() string { return "req-uuid-999" }),
		middleware.RequestLogger(func(msg string) { fmt.Printf(" [Audit Log] %s\n", msg) }),
	)

	handler := chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := r.Context().Value(middleware.RequestIDKey)
		fmt.Printf(" [Core Handler] Handled request with Correlation-ID: %v\n", reqID)
		w.WriteHeader(http.StatusOK)
	}))

	rec := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/api/v1/orders", nil)
	handler.ServeHTTP(rec, req)
}

func runSingleflightDemo() {
	fmt.Println("\n--- [9] Concurrency: Singleflight (Duplicate Request Suppression) ---")
	group := singleflight.NewGroup[string]()

	var callCount int
	expensiveFetch := func() (string, error) {
		callCount++
		time.Sleep(30 * time.Millisecond) // simulate heavy DB query
		return "user-profile-data-cached", nil
	}

	done := make(chan struct{})
	for i := 1; i <= 5; i++ {
		go func(callerID int) {
			res, _, shared := group.Do("user:42", expensiveFetch)
			fmt.Printf(" [Caller %d] Received: '%s' (Shared: %v)\n", callerID, res, shared)
			done <- struct{}{}
		}(i)
	}

	for i := 1; i <= 5; i++ {
		<-done
	}
	fmt.Printf(" Total DB/Service Calls executed for 5 concurrent callers: %d\n", callCount)
}

func runPubSubDemo() {
	fmt.Println("\n--- [10] Concurrency: Publish-Subscribe Event Bus (Fan-Out & Backpressure) ---")
	bus := pubsub.New[string]()
	defer bus.Close()

	// 1. Subscribe to exact topic
	emailSub, _ := bus.Subscribe("orders.created", 5, pubsub.DropOldest)
	defer emailSub.Unsubscribe()

	// 2. Subscribe to wildcard topic pattern
	auditSub, _ := bus.Subscribe("orders.*", 5, pubsub.DropOldest)
	defer auditSub.Unsubscribe()

	ctx := context.Background()

	// Publish domain events
	_ = bus.Publish(ctx, "orders.created", "Order #90210 ($129.99)")
	_ = bus.Publish(ctx, "orders.shipped", "Order #90210 tracking: TRK-5541")

	// Read from subscribers
	fmt.Printf(" [Email Service] Received: '%s'\n", <-emailSub.C())
	fmt.Printf(" [Audit Logger]  Received: '%s'\n", <-auditSub.C())
	fmt.Printf(" [Audit Logger]  Received: '%s'\n", <-auditSub.C())
}

func runHedgedDemo() {
	fmt.Println("\n--- [11] Concurrency: Hedged Requests (Tail-Latency Mitigation) ---")
	engine := hedged.New[string](hedged.WithDelay(30 * time.Millisecond))
	ctx := context.Background()

	// Scenario 1: Primary is fast (< 30ms) -> No hedge fired
	fmt.Println(" [Scenario 1] Primary replica responds in 10ms (SLA met):")
	res1, _ := engine.Execute(ctx,
		func(ctx context.Context) (string, error) {
			time.Sleep(10 * time.Millisecond)
			return "Primary-DB: 200 OK (Latency: 10ms)", nil
		},
		func(ctx context.Context) (string, error) {
			return "Replica-DB: 200 OK", nil
		},
	)
	fmt.Printf("   Result: %s\n", res1)

	// Scenario 2: Primary experiences tail latency (150ms) -> Hedge replica fired at 30ms and wins!
	fmt.Println(" [Scenario 2] Primary replica hangs with 150ms tail-latency; Hedge replica fired:")
	res2, _ := engine.Execute(ctx,
		func(ctx context.Context) (string, error) {
			select {
			case <-time.After(150 * time.Millisecond):
				return "Primary-DB (Late)", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		},
		func(ctx context.Context) (string, error) {
			time.Sleep(15 * time.Millisecond)
			return "Replica-DB (Speculative Hedge Won!): 200 OK", nil
		},
	)
	fmt.Printf("   Result: %s\n", res2)

	// Scenario 3: Primary fails fast -> Hedge replica dispatched immediately without waiting for delay
	fmt.Println(" [Scenario 3] Primary fails immediately; Hedge replica auto-promoted:")
	res3, _ := engine.Execute(ctx,
		func(ctx context.Context) (string, error) {
			return "", fmt.Errorf("connection reset by primary host")
		},
		func(ctx context.Context) (string, error) {
			time.Sleep(5 * time.Millisecond)
			return "Replica-DB (Instant Failover): 200 OK", nil
		},
	)
	fmt.Printf("   Result: %s\n", res3)

	stats := engine.Stats()
	fmt.Printf(" [Hedged Telemetry] Total: %d, PrimaryWins: %d, HedgeWins: %d, WinRatio: %.1f%%\n",
		stats.TotalRequests, stats.PrimaryWins, stats.HedgeWins, stats.WinRatio())
}

func runBulkheadDemo() {
	fmt.Println("\n--- [12] Concurrency: Bulkhead Resource Isolation Pattern ---")
	bh := bulkhead.New[string](bulkhead.Config{
		MaxConcurrent: 2,
		MaxWaitQueue:  2,
		QueueTimeout:  60 * time.Millisecond,
	})

	ctx := context.Background()

	done := make(chan struct{})
	for i := 1; i <= 5; i++ {
		go func(taskID int) {
			res, err := bh.Execute(ctx, func(ctx context.Context) (string, error) {
				time.Sleep(30 * time.Millisecond)
				return fmt.Sprintf("Result-%d", taskID), nil
			})
			if err != nil {
				fmt.Printf(" [Bulkhead Worker %d] Rejected / Error: %v\n", taskID, err)
			} else {
				fmt.Printf(" [Bulkhead Worker %d] Completed: %s\n", taskID, res)
			}
			done <- struct{}{}
		}(i)
	}

	for i := 1; i <= 5; i++ {
		<-done
	}

	stats := bh.Stats()
	fmt.Printf(" [Bulkhead Telemetry] Executed: %d, Rejected: %d, TimedOut: %d\n",
		stats.TotalExecuted, stats.TotalRejected, stats.TotalTimedOut)
}

func runRetryDemo() {
	fmt.Println("\n--- [13] Concurrency: Resilient Exponential Backoff & Jitter ---")
	ctx := context.Background()
	attemptCount := 0

	retrier := retry.New[string](
		retry.WithMaxAttempts(4),
		retry.WithInitialInterval(10*time.Millisecond),
		retry.WithMultiplier(2.0),
		retry.WithJitter(retry.FullJitter),
		retry.WithOnRetry(func(attempt int, err error, nextBackoff time.Duration) {
			fmt.Printf(" [Retry Attempt %d Failed: '%v'] Backing off for %v with Full Jitter\n",
				attempt, err, nextBackoff)
		}),
	)

	res, err := retrier.Execute(ctx, func(ctx context.Context) (string, error) {
		attemptCount++
		if attemptCount < 3 {
			return "", fmt.Errorf("connection reset by peer (503 Service Unavailable)")
		}
		return "HTTP/2 200 OK (Payload Delivered)", nil
	})

	if err != nil {
		fmt.Printf(" [Retry Final] Failed: %v\n", err)
	} else {
		fmt.Printf(" [Retry Final] Success: %s (Total attempts: %d)\n", res, attemptCount)
	}

	stats := retrier.Stats()
	fmt.Printf(" [Retry Telemetry] Total Calls: %d, Total Retries: %d, Success: %d, Backoff Duration: %v\n",
		stats.TotalCalls, stats.TotalRetries, stats.SuccessfulCalls, stats.TotalBackoffDuration)
}

func runScatterGatherDemo() {
	fmt.Println("\n--- [14] Concurrency: Scatter-Gather with Quorum & Cancellation ---")
	ctx := context.Background()

	// Example: Query 4 distributed inventory shards with a quorum requirement of 2.
	// As soon as 2 fastest shards respond, slower shards are cancelled immediately!
	engine := scattergather.New[string](
		scattergather.WithMinQuorum[string](2),
		scattergather.WithFastExitOnQuorum[string](true),
	)

	fmt.Println(" -> Scattering query across 4 distributed inventory shards (Quorum: 2)...")
	results, err := engine.Execute(ctx,
		func(ctx context.Context) (string, error) {
			time.Sleep(10 * time.Millisecond)
			return "Shard-US-East: 142 items in stock", nil
		},
		func(ctx context.Context) (string, error) {
			time.Sleep(15 * time.Millisecond)
			return "Shard-EU-Central: 98 items in stock", nil
		},
		func(ctx context.Context) (string, error) {
			select {
			case <-time.After(150 * time.Millisecond):
				return "Shard-AP-South: 45 items in stock", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		},
		func(ctx context.Context) (string, error) {
			select {
			case <-time.After(200 * time.Millisecond):
				return "Shard-SA-East: 21 items in stock", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		},
	)

	if err != nil {
		fmt.Printf(" [Scatter-Gather Error] %v\n", err)
	} else {
		fmt.Printf(" [Quorum Met Early!] Collected %d results:\n", len(results))
		for _, r := range results {
			if r.Err == nil {
				fmt.Printf("   ✓ Shard Result: %s (took %v)\n", r.Value, r.Duration)
			}
		}
	}

	stats := engine.Stats()
	fmt.Printf(" [Scatter-Gather Telemetry] Ops: %d, QuorumEarlyExits: %d, FullCompletions: %d, EarlyExitRatio: %.1f%%\n",
		stats.TotalOperations, stats.QuorumEarlyExits, stats.FullCompletions, stats.QuorumEarlyExitRatio())
}

type OrderCheckoutState struct {
	OrderID         string
	Amount          float64
	PaymentAuthID   string
	InventoryLocked bool
	LoyaltyPoints   int
	TrackingNumber  string
	AuditJournal    []string
}

func runSagaDemo() {
	fmt.Println("\n--- [15] Distributed Patterns: Saga Orchestrator (Compensating Transactions) ---")
	ctx := context.Background()

	// 1. Successful Saga Workflow
	fmt.Println(" -> [Scenario 1] Executing Happy Path Checkout Saga:")
	coordSuccess := saga.New[OrderCheckoutState](
		saga.WithDefaultStepTimeout[OrderCheckoutState](5 * time.Second),
	)

	coordSuccess.AddStep(saga.NewStep(
		"AuthorizePayment",
		func(ctx context.Context, s *OrderCheckoutState) error {
			s.PaymentAuthID = "AUTH-TX-99881"
			s.AuditJournal = append(s.AuditJournal, fmt.Sprintf("Authorized $%.2f (ID: %s)", s.Amount, s.PaymentAuthID))
			return nil
		},
		func(ctx context.Context, s *OrderCheckoutState) error {
			s.AuditJournal = append(s.AuditJournal, fmt.Sprintf("Refunded $%.2f (ID: %s)", s.Amount, s.PaymentAuthID))
			s.PaymentAuthID = ""
			return nil
		},
	))

	coordSuccess.AddConcurrentSteps(
		saga.NewStep(
			"ReserveInventory",
			func(ctx context.Context, s *OrderCheckoutState) error {
				s.InventoryLocked = true
				s.AuditJournal = append(s.AuditJournal, "Locked 2x Units in Warehouse-East")
				return nil
			},
			func(ctx context.Context, s *OrderCheckoutState) error {
				s.InventoryLocked = false
				s.AuditJournal = append(s.AuditJournal, "Released Units back to Inventory")
				return nil
			},
		),
		saga.NewStep(
			"AccrueLoyaltyPoints",
			func(ctx context.Context, s *OrderCheckoutState) error {
				s.LoyaltyPoints = 150
				s.AuditJournal = append(s.AuditJournal, "Credited 150 Loyalty Points to Member")
				return nil
			},
			func(ctx context.Context, s *OrderCheckoutState) error {
				s.LoyaltyPoints = 0
				s.AuditJournal = append(s.AuditJournal, "Revoked 150 Loyalty Points")
				return nil
			},
		),
	)

	coordSuccess.AddStep(saga.NewStep(
		"DispatchCarrierOrder",
		func(ctx context.Context, s *OrderCheckoutState) error {
			s.TrackingNumber = "FEDEX-8821-TRACK"
			s.AuditJournal = append(s.AuditJournal, fmt.Sprintf("Assigned Courier: %s", s.TrackingNumber))
			return nil
		},
		func(ctx context.Context, s *OrderCheckoutState) error {
			s.AuditJournal = append(s.AuditJournal, fmt.Sprintf("Cancelled Waybill: %s", s.TrackingNumber))
			s.TrackingNumber = ""
			return nil
		},
	))

	state1 := &OrderCheckoutState{OrderID: "ORD-9901", Amount: 149.99}
	res1, err1 := coordSuccess.Execute(ctx, state1)
	if err1 != nil {
		fmt.Printf(" [Saga Error] %v\n", err1)
	} else {
		fmt.Printf("   ✓ Saga Finished: Order %s CONFIRMED (took %v)\n", state1.OrderID, res1.Duration)
		for _, entry := range state1.AuditJournal {
			fmt.Printf("     [Forward Action] %s\n", entry)
		}
	}

	// 2. Simulated Downstream Failure & Automatic LIFO Rollback
	fmt.Println("\n -> [Scenario 2] Executing Saga with Failure (Automatic Compensating Rollback):")
	coordRollback := saga.New[OrderCheckoutState](
		saga.WithCompensationRetries[OrderCheckoutState](2, 5*time.Millisecond),
	)

	coordRollback.AddStep(saga.NewStep(
		"AuthorizePayment",
		func(ctx context.Context, s *OrderCheckoutState) error {
			s.PaymentAuthID = "AUTH-TX-44001"
			fmt.Printf("   [Forward 1/3] Authorized $%.2f (ID: %s)\n", s.Amount, s.PaymentAuthID)
			return nil
		},
		func(ctx context.Context, s *OrderCheckoutState) error {
			fmt.Printf("   [Rollback 2/2] Voids/Refunds $%.2f to customer (ID: %s)\n", s.Amount, s.PaymentAuthID)
			s.PaymentAuthID = ""
			return nil
		},
	))

	coordRollback.AddStep(saga.NewStep(
		"ReserveInventory",
		func(ctx context.Context, s *OrderCheckoutState) error {
			s.InventoryLocked = true
			fmt.Printf("   [Forward 2/3] Reserved stock in Fulfillment Center\n")
			return nil
		},
		func(ctx context.Context, s *OrderCheckoutState) error {
			fmt.Printf("   [Rollback 1/2] Released reserved stock back into warehouse bin\n")
			s.InventoryLocked = false
			return nil
		},
	))

	coordRollback.AddStep(saga.NewStep(
		"ComplianceFraudCheck",
		func(ctx context.Context, s *OrderCheckoutState) error {
			fmt.Printf("   [Forward 3/3] Running Anti-Fraud & AML check...\n")
			return errors.New("fraud compliance rejected: high risk score 94/100")
		},
		nil,
	))

	state2 := &OrderCheckoutState{OrderID: "ORD-9902", Amount: 850.00}
	res2, err2 := coordRollback.Execute(ctx, state2)
	if err2 != nil {
		fmt.Printf("   ⚠️  Saga Failed as expected: %v\n", err2)
		fmt.Printf("   ✓ Eventual Consistency Preserved: Compensated=%v, Duration=%v\n",
			res2.Compensated, res2.Duration)
	}

	stats := coordSuccess.Stats()
	rollbackStats := coordRollback.Stats()
	fmt.Printf(" [Saga Telemetry] Total: %d, Success: %d, RolledBack: %d, CompensationFailures: %d\n",
		stats.TotalSagas+rollbackStats.TotalSagas,
		stats.SuccessfulSagas+rollbackStats.SuccessfulSagas,
		stats.CompensatedSagas+rollbackStats.CompensatedSagas,
		stats.FailedCompensations+rollbackStats.FailedCompensations)
}

func runAdaptiveLimitDemo() {
	fmt.Println("\n--- [16] Concurrency: Adaptive Concurrency Limiting (TCP Vegas & Gradient2) ---")

	limiter := adaptivelimit.New(
		adaptivelimit.WithInitialLimit(5.0),
		adaptivelimit.WithLimitBounds(1.0, 20.0),
		adaptivelimit.WithAlgorithm(adaptivelimit.NewVegasAlgorithm(func(v *adaptivelimit.VegasAlgorithm) {
			v.Alpha = 2.0
			v.Beta = 4.0
			v.StepSize = 1.0
		})),
		adaptivelimit.WithQueue(5, 50*time.Millisecond),
	)

	ctx := context.Background()

	fmt.Println(" -> [Phase 1] Establishing fast baseline latency (minRTT):")
	tok, _ := limiter.Acquire(ctx)
	time.Sleep(5 * time.Millisecond)
	tok.OnSuccess()

	snap1 := limiter.Snapshot()
	fmt.Printf("    Initial State: CurrentLimit=%.1f, InFlight=%d, MinRTT=%v\n",
		snap1.CurrentLimit, snap1.InFlight, snap1.MinRTT)

	fmt.Println("\n -> [Phase 2] Simulating fast healthy traffic (low queue delay):")
	for i := 0; i < 4; i++ {
		t, err := limiter.Acquire(ctx)
		if err == nil {
			time.Sleep(2 * time.Millisecond)
			t.OnSuccess()
		}
	}
	snap2 := limiter.Snapshot()
	fmt.Printf("    Traffic Burst: Limit expanded dynamically to %.1f (MinRTT: %v)\n",
		snap2.CurrentLimit, snap2.MinRTT)

	fmt.Println("\n -> [Phase 3] Simulating downstream congestion (latency spike & queueing):")
	var tokens []adaptivelimit.Token
	for i := 0; i < int(snap2.CurrentLimit); i++ {
		t, ok := limiter.TryAcquire()
		if ok {
			tokens = append(tokens, t)
		}
	}
	time.Sleep(40 * time.Millisecond) // artificially high RTT
	for _, t := range tokens {
		t.OnSuccess()
	}

	snap3 := limiter.Snapshot()
	fmt.Printf("    Congestion Detected: Limit contracted to %.1f to prevent cascading collapse\n",
		snap3.CurrentLimit)
	fmt.Printf(" [Adaptive Limit Telemetry] Acquired: %d, Rejected: %d, Success: %d, Errors: %d, Algorithm: %s\n",
		snap3.TotalAcquired, snap3.TotalRejected, snap3.TotalSuccess, snap3.TotalErrors, snap3.Algorithm)
}

func runFutureDemo() {
	fmt.Println("\n--- [17] Concurrency: Future & Promise with Async Combinators ---")

	ctx := context.Background()

	// Scenario 1: Parallel Microservice Aggregation with All
	fmt.Println(" -> [Scenario 1] Concurrent microservice aggregation with All():")
	userFuture := future.Spawn(ctx, func(ctx context.Context) (string, error) {
		time.Sleep(20 * time.Millisecond)
		return "User: David Hernandez (Senior Distributed Systems Engineer)", nil
	})
	walletFuture := future.Spawn(ctx, func(ctx context.Context) (string, error) {
		time.Sleep(15 * time.Millisecond)
		return "Balance: $12,450.00 USD", nil
	})
	tierFuture := future.Spawn(ctx, func(ctx context.Context) (string, error) {
		time.Sleep(10 * time.Millisecond)
		return "Membership: Enterprise Platinum", nil
	})

	allFut := future.All(ctx, userFuture, walletFuture, tierFuture)
	profileData, err := allFut.Get(ctx)
	if err != nil {
		log.Fatalf("allFut failed: %v", err)
	}
	for _, entry := range profileData {
		fmt.Printf("    * %s\n", entry)
	}

	// Scenario 2: Monadic chaining with Then and Catch fallback
	fmt.Println("\n -> [Scenario 2] Monadic composition with Then() and Catch() recovery:")
	rawInput := future.Resolved(100)
	taxCalc := future.Then(rawInput, func(amount int) (float64, error) {
		return float64(amount) * 1.19, nil
	})
	formatted := future.Then(taxCalc, func(total float64) (string, error) {
		return fmt.Sprintf("$%.2f (inclusive of 19%% VAT)", total), nil
	})
	finalBill, _ := formatted.Get(ctx)
	fmt.Printf("    Calculated Invoice: %s\n", finalBill)

	// Scenario 3: Redundant service query with Race() (Fastest replica wins)
	fmt.Println("\n -> [Scenario 3] Speculative multi-region lookup with Race() (Fastest replica):")
	usEast := future.Spawn(ctx, func(ctx context.Context) (string, error) {
		time.Sleep(35 * time.Millisecond)
		return "Data from us-east-1 (35ms)", nil
	})
	euWest := future.Spawn(ctx, func(ctx context.Context) (string, error) {
		time.Sleep(12 * time.Millisecond)
		return "Data from eu-west-1 (12ms - Fastest)", nil
	})
	fastestReplica := future.Race(ctx, usEast, euWest)
	res, _ := fastestReplica.Get(ctx)
	fmt.Printf("    Winner Replica: %s\n", res)
}

func runWorkStealingDemo() {
	fmt.Println("\n--- [18] Concurrency: Work-Stealing Task Scheduler (Per-Worker Deques) ---")

	ctx := context.Background()
	sched := workstealing.New(workstealing.WithWorkers(4), workstealing.WithMaxStealBatch(8))
	defer sched.Stop()

	// Scenario 1: Skewed Workload Balancing via Batch Stealing
	fmt.Println(" -> [Scenario 1] Submitting 40 tasks exclusively to Worker 0 (skewed load):")
	tasks := make([]workstealing.Task, 40)
	for i := range tasks {
		tasks[i] = func(taskCtx context.Context) error {
			time.Sleep(2 * time.Millisecond)
			return nil
		}
	}
	if _, err := sched.SubmitBatchTo(0, ctx, tasks); err != nil {
		log.Fatalf("SubmitBatchTo failed: %v", err)
	}
	sched.Wait()

	stats := sched.Stats()
	fmt.Printf("    Total Executed: %d | Tasks Stolen: %d (%d steal ops)\n",
		stats.TotalExecuted, stats.TotalStolen, stats.TotalStealOps)
	fmt.Printf("    Per-Worker Execution Balance: %v\n", stats.WorkerExecuted)

	// Scenario 2: Ordered ParallelMap across Work-Stealing Pool
	fmt.Println("\n -> [Scenario 2] ParallelMap preserving order across work-stealing workers:")
	shards := []string{"us-east", "eu-west", "ap-south", "sa-east"}
	results, err := workstealing.ParallelMap(sched, ctx, shards, func(taskCtx context.Context, region string) (string, error) {
		time.Sleep(3 * time.Millisecond)
		return fmt.Sprintf("%s:healthy", region), nil
	})
	if err != nil {
		log.Fatalf("ParallelMap failed: %v", err)
	}
	fmt.Printf("    Mapped Results: %v\n", results)
}

func runTimingWheelDemo() {
	fmt.Println("\n--- [19] Concurrency: Hashed Timing Wheel (High-Resolution Timer Facility) ---")

	tw, err := timingwheel.New(
		timingwheel.WithTick(5*time.Millisecond),
		timingwheel.WithWheelSize(64),
		timingwheel.WithWorkers(4),
	)
	if err != nil {
		log.Fatalf("timingwheel.New failed: %v", err)
	}
	defer func() { _ = tw.Stop() }()

	// Scenario 1: O(1) Timer Scheduling & Speculative Cancellation (Heartbeat/SLA Monitor)
	fmt.Println(" -> [Scenario 1] SLA Timeout Guard with O(1) Cancellation:")
	slaTimer, err := tw.Schedule(50*time.Millisecond, func(ctx context.Context) {
		fmt.Println("    [SLA ALERT] Request breached 50ms SLA deadline!")
	})
	if err != nil {
		log.Fatalf("tw.Schedule failed: %v", err)
	}

	// Simulating fast microservice operation completing in 10ms
	time.Sleep(10 * time.Millisecond)
	if stopped := slaTimer.Stop(); stopped {
		fmt.Println("    Fast request completed in 10ms. SLA timer cancelled in O(1) before firing.")
	}

	// Scenario 2: Multi-Round Circular Execution
	fmt.Println("\n -> [Scenario 2] Multi-Round Timer (Delay exceeding total wheel span):")
	start := time.Now()
	wheelSpan := tw.Tick() * time.Duration(tw.WheelSize())
	multiRoundTimer, _ := tw.Schedule(wheelSpan*2, func(ctx context.Context) {
		fmt.Printf("    Multi-Round Task executed successfully after %v (Wheel Span: %v)\n",
			time.Since(start).Round(time.Millisecond), wheelSpan)
	})
	<-multiRoundTimer.Done()

	// Scenario 3: Periodic Recurring Telemetry Heartbeat
	fmt.Println("\n -> [Scenario 3] Periodic Recurring Telemetry Heartbeat (15ms cadence):")
	var heartbeatCount int
	heartbeatTimer, _ := tw.SchedulePeriodic(15*time.Millisecond, func(ctx context.Context) {
		heartbeatCount++
		fmt.Printf("    [Heartbeat #%d] Cluster node alive at %s\n",
			heartbeatCount, time.Now().Format("15:04:05.000"))
	})

	time.Sleep(50 * time.Millisecond)
	heartbeatTimer.Stop()
	fmt.Println("    Heartbeat stopped gracefully.")

	stats := tw.Stats()
	fmt.Printf("\n    Timing Wheel Telemetry: %d Scheduled | %d Expired | %d Cancelled\n",
		stats.TotalScheduled, stats.TotalExpired, stats.TotalCancelled)
}

func runDisruptorDemo() {
	fmt.Println("\n--- [20] Concurrency: LMAX Disruptor (Lock-Free Ring Buffer & Diamond Dependency DAG) ---")

	type TradeEvent struct {
		OrderID    int64
		Symbol     string
		Price      float64
		Shares     int
		Journaled  bool
		Replicated bool
	}

	d, err := disruptor.New[*TradeEvent](
		disruptor.WithBufferSize[*TradeEvent](1024),
		disruptor.WithProducerType[*TradeEvent](disruptor.ProducerTypeSingle),
		disruptor.WithWaitStrategy[*TradeEvent](disruptor.NewYieldWaitStrategy()),
	)
	if err != nil {
		log.Fatalf("disruptor.New failed: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Scenario 1 & 2: Diamond Dependency Pipeline
	// Parallel Stage 1: Journaler (WAL persistence) & Replicator (Network standby)
	journaler := disruptor.EventHandlerFunc[*TradeEvent](func(ctx context.Context, e *TradeEvent, seq int64, end bool) error {
		e.Journaled = true
		return nil
	})
	replicator := disruptor.EventHandlerFunc[*TradeEvent](func(ctx context.Context, e *TradeEvent, seq int64, end bool) error {
		e.Replicated = true
		return nil
	})

	stage1, err := d.HandleEventsWith(journaler, replicator)
	if err != nil {
		log.Fatalf("HandleEventsWith failed: %v", err)
	}

	// Dependent Stage 2: Business Order Matching Engine (blocked until Journaled AND Replicated)
	var processedCount int64
	matchingDone := make(chan struct{})
	totalOrders := 5

	matchingEngine := disruptor.EventHandlerFunc[*TradeEvent](func(ctx context.Context, e *TradeEvent, seq int64, end bool) error {
		if !e.Journaled || !e.Replicated {
			log.Fatalf("CRITICAL: Order %d reached matching engine before journal/replication!", e.OrderID)
		}
		processedCount++
		fmt.Printf("    [Matching Engine] Order #%d matched: %s %d shares @ $%.2f (seq=%d, endOfBatch=%v)\n",
			e.OrderID, e.Symbol, e.Shares, e.Price, seq, end)
		if processedCount == int64(totalOrders) {
			close(matchingDone)
		}
		return nil
	})

	if _, err := stage1.Then(matchingEngine); err != nil {
		log.Fatalf("stage1.Then failed: %v", err)
	}

	if err := d.Start(context.Background()); err != nil {
		log.Fatalf("d.Start failed: %v", err)
	}

	fmt.Println(" -> [Scenario 1] High-Frequency Trading Orders in Diamond Topology:")
	orders := []*TradeEvent{
		{OrderID: 101, Symbol: "NVDA", Price: 145.20, Shares: 50},
		{OrderID: 102, Symbol: "GOOGL", Price: 178.60, Shares: 100},
		{OrderID: 103, Symbol: "AAPL", Price: 228.40, Shares: 80},
		{OrderID: 104, Symbol: "MSFT", Price: 425.10, Shares: 40},
		{OrderID: 105, Symbol: "AMZN", Price: 198.80, Shares: 120},
	}

	for _, order := range orders {
		if _, err := d.Publish(order); err != nil {
			log.Fatalf("Publish failed: %v", err)
		}
	}

	<-matchingDone
	fmt.Printf("\n    Disruptor Telemetry: Cursor=%d | RemainingCapacity=%d\n",
		d.Cursor(), d.RemainingCapacity())
	fmt.Println("    Diamond dependency validated: All orders journaled + replicated prior to matching.")
}

func runActorDemo() {
	fmt.Println("\n--- [21] Concurrency: Actor Model (Typed Mailboxes & Supervision Trees) ---")

	sys := actor.NewSystem(actor.WithDeadLetterHandler(func(dl actor.DeadLetter) {
		fmt.Printf("    [DeadLetter] actor=%s reason=%v\n", dl.ActorName, dl.Reason)
	}))
	defer func() { _ = sys.Shutdown(context.Background()) }()

	type accountCmd struct {
		op     string
		amount int
		reply  func(int, error)
	}

	ledger, err := actor.Spawn(sys, "ledger-actor", func() actor.Handler[accountCmd] {
		balance := 100
		return func(ctx *actor.Context[accountCmd], cmd accountCmd) error {
			switch cmd.op {
			case "deposit":
				balance += cmd.amount
				cmd.reply(balance, nil)
			case "corrupt":
				panic("simulated state corruption")
			case "balance":
				cmd.reply(balance, nil)
			}
			return nil
		}
	},
		actor.WithMailboxSize[accountCmd](64),
		actor.WithSupervisor[accountCmd](actor.OneForOneStrategy(3, 5*time.Second, actor.AlwaysRestart)),
		actor.WithLifecycleHooks(actor.LifecycleHooks[accountCmd]{
			PreRestart: func(ctx *actor.Context[accountCmd], reason error) {
				fmt.Printf("    [Supervisor] Restarting '%s' after failure: %v\n", ctx.Name(), reason)
			},
		}),
	)
	if err != nil {
		log.Fatalf("actor.Spawn failed: %v", err)
	}

	bal, _ := actor.Ask(context.Background(), ledger, func(r func(int, error)) accountCmd {
		return accountCmd{op: "deposit", amount: 50, reply: r}
	})
	fmt.Printf("    [Tell/Ask] Balance after +50 deposit: $%d\n", bal)

	_, crashErr := actor.Ask(context.Background(), ledger, func(r func(int, error)) accountCmd {
		return accountCmd{op: "corrupt", reply: r}
	})
	fmt.Printf("    [Fault Isolation] Caught panic cleanly: %v\n", crashErr)

	resetBal, _ := actor.Ask(context.Background(), ledger, func(r func(int, error)) accountCmd {
		return accountCmd{op: "balance", reply: r}
	})
	stats := ledger.Stats()
	fmt.Printf("    [Recovered State] Balance after supervised restart: $%d (Restarts=%d, Panics=%d)\n",
		resetBal, stats.Restarts, stats.Panics)
}

func runBatcherDemo() {
	fmt.Println("\n--- [22] Concurrency: Group-Commit Micro-Batcher (Size, Weight & Linger Coalescing) ---")

	type walWrite struct {
		key   string
		bytes int
	}

	var batchNum int
	bat, err := batcher.New(func(ctx context.Context, writes []walWrite) ([]uint64, error) {
		batchNum++
		lsns := make([]uint64, len(writes))
		for i := range writes {
			lsns[i] = uint64(batchNum*100 + i + 1)
		}
		fmt.Printf("    [WAL Group Commit #%d] Flushed %d writes in 1 fsync\n", batchNum, len(writes))
		return lsns, nil
	},
		batcher.WithMaxBatchSize[walWrite, uint64](4),
		batcher.WithMaxBatchWeight[walWrite, uint64](256, func(w walWrite) int { return w.bytes }),
		batcher.WithMaxWait[walWrite, uint64](15*time.Millisecond),
		batcher.WithMaxConcurrentFlushes[walWrite, uint64](1),
	)
	if err != nil {
		log.Fatalf("batcher.New failed: %v", err)
	}
	defer func() { _ = bat.Shutdown(context.Background()) }()

	// Concurrent callers coalesce into shared fsync batches via Execute.
	errCh := make(chan error, 6)
	for i := 1; i <= 6; i++ {
		i := i
		go func() {
			lsn, err := bat.Execute(context.Background(), walWrite{
				key:   fmt.Sprintf("order-%d", i),
				bytes: 64,
			})
			if err == nil {
				fmt.Printf("    [Caller %d] Committed at LSN=%d\n", i, lsn)
			}
			errCh <- err
		}()
	}

	for i := 0; i < 6; i++ {
		if err := <-errCh; err != nil {
			log.Fatalf("Execute failed: %v", err)
		}
	}

	st := bat.Stats()
	fmt.Printf("    Batcher Telemetry: Batches=%d | Items=%d | SizeFlushes=%d | TimerFlushes=%d\n",
		st.BatchesFlushed, st.ItemsProcessed, st.SizeFlushes, st.TimerFlushes)
}

func runFairSchedulerDemo() {
	fmt.Println("\n--- [23] Concurrency: Multi-Tenant DRR Fair Scheduler (Noisy-Neighbor Isolation) ---")

	sched, err := fairscheduler.New(func(ctx context.Context, tenant string, jobID int) (string, error) {
		if tenant == "noisy-batch" {
			time.Sleep(8 * time.Millisecond)
		} else {
			time.Sleep(2 * time.Millisecond)
		}
		return fmt.Sprintf("%s:job-%d", tenant, jobID), nil
	},
		fairscheduler.WithWorkers[string, int, string](4),
		fairscheduler.WithMaxQueuePerTenant[string, int, string](32),
		fairscheduler.WithMaxTenantInFlight[string, int, string](2),
		fairscheduler.WithBaseQuantum[string, int, string](1),
		fairscheduler.WithTenantWeight[string, int, string]("enterprise-api", 3),
		fairscheduler.WithTenantWeight[string, int, string]("noisy-batch", 1),
		fairscheduler.WithOverflowStrategy[string, int, string](fairscheduler.OverflowDropOldest),
	)
	if err != nil {
		log.Fatalf("fairscheduler.New failed: %v", err)
	}
	defer func() { _ = sched.Shutdown(context.Background()) }()

	// Noisy tenant floods its isolated queue while enterprise-api submits interactive requests.
	for i := 1; i <= 16; i++ {
		_ = sched.TrySubmit("noisy-batch", i)
	}

	resCh := make(chan string, 4)
	for i := 1; i <= 4; i++ {
		i := i
		go func() {
			res, err := sched.Execute(context.Background(), "enterprise-api", i)
			if err == nil {
				resCh <- res
			}
		}()
	}

	for i := 0; i < 4; i++ {
		fmt.Printf("    [Interactive Tenant] Completed %s without noisy-neighbor starvation\n", <-resCh)
	}

	_ = sched.Shutdown(context.Background())
	st := sched.Stats()
	fmt.Printf("    FairScheduler Telemetry: Submitted=%d | Dispatched=%d | Completed=%d | Dropped=%d\n",
		st.Submitted, st.Dispatched, st.Completed, st.Dropped)
}

func runSWRCacheDemo() {
	fmt.Println("\n--- [24] Concurrency: Stale-While-Revalidate Coalescing Cache ---")

	var originCalls int
	cache, err := swrcache.New(func(ctx context.Context, key string) (string, error) {
		originCalls++
		time.Sleep(15 * time.Millisecond)
		return fmt.Sprintf("profile:%s:v%d", key, originCalls), nil
	},
		swrcache.WithShards[string, string](8),
		swrcache.WithMaxEntries[string, string](256),
		swrcache.WithFreshTTL[string, string](25*time.Millisecond),
		swrcache.WithStaleTTL[string, string](200*time.Millisecond),
	)
	if err != nil {
		log.Fatalf("swrcache.New failed: %v", err)
	}
	defer func() { _ = cache.Close(context.Background()) }()

	ctx := context.Background()
	v1, _ := cache.Get(ctx, "acct-42")
	fmt.Printf("    Cold Miss -> %s\n", v1)

	// Wait until entry enters Stale-While-Revalidate window.
	time.Sleep(35 * time.Millisecond)
	v2, _ := cache.Get(ctx, "acct-42")
	fmt.Printf("    Stale Hit (0ms block, triggers async reload) -> %s\n", v2)

	time.Sleep(30 * time.Millisecond)
	v3, _ := cache.Get(ctx, "acct-42")
	fmt.Printf("    Fresh Hit (after async SWR refresh) -> %s\n", v3)

	st := cache.Stats()
	fmt.Printf("    SWRCache Telemetry: Hits=%d | StaleHits=%d | Misses=%d | BgRefreshes=%d\n",
		st.Hits, st.StaleHits, st.Misses, st.BackgroundRefreshes)
}

func runConsistentHashDemo() {
	fmt.Println("\n--- [25] Concurrency: Consistent Hashing Ring with Virtual Nodes & Bounded Loads ---")

	ring, err := consistenthash.New[string](
		consistenthash.WithReplicas[string](128),
		consistenthash.WithLoadFactor[string](1.25),
	)
	if err != nil {
		log.Fatalf("consistenthash.New failed: %v", err)
	}
	for _, shard := range []string{"cache-us-east-1", "cache-us-west-2", "cache-eu-west-1"} {
		_ = ring.Add(shard)
	}

	replicas, _ := ring.LocateN("tenant:acme:session", 2)
	fmt.Printf("    Replication Placement (RF=2): %v\n", replicas)

	// Simulate a hot-key burst exceeding bounded load on primary node -> automatic spillover.
	var leases []*consistenthash.Lease[string]
	dist := make(map[string]int)
	for i := 0; i < 12; i++ {
		lease, err := ring.Acquire("hot-key:flash-sale")
		if err != nil {
			log.Fatalf("Acquire failed: %v", err)
		}
		leases = append(leases, lease)
		dist[lease.Node()]++
	}
	for _, l := range leases {
		l.Release()
	}

	st := ring.Stats()
	fmt.Printf("    Hot-Key Distribution (Bounded Load=1.25): %v | Spillovers=%d | Lookups=%d\n",
		dist, st.BoundedSpillovers, st.Lookups)
}

func runWeightedSemaphoreDemo() {
	fmt.Println("\n--- [26] Concurrency: Weighted Fair Semaphore (FIFO Anti-Starvation) ---")

	sem := semaphore.MustNew(10)
	ctx := context.Background()

	_ = sem.Acquire(ctx, 6)
	fmt.Printf("    Acquired 6/10 permits -> InUse=%d, Available=%d\n",
		sem.Stats().InUse, sem.Stats().Available)

	// Remaining 4 permits allow a medium task, while a weight-7 task waits in FIFO order.
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := sem.Acquire(ctx, 7); err == nil {
			fmt.Printf("    Heavy task (weight=7) admitted cleanly without starvation! InUse=%d\n",
				sem.Stats().InUse)
			_ = sem.Release(7)
		}
	}()

	time.Sleep(10 * time.Millisecond)
	_ = sem.Release(6)
	<-done

	st := sem.Stats()
	fmt.Printf("    Semaphore Telemetry: Capacity=%d | Acquired=%d | Released=%d | Rejected=%d\n",
		st.Capacity, st.TotalAcquired, st.TotalReleased, st.TotalRejected)
}

func runKeyedLockDemo() {
	fmt.Println("\n--- [27] Concurrency: Sharded Reference-Counted Keyed Lock ---")

	kl := keyedlock.MustNew[string](keyedlock.WithShardCount[string](32))
	ctx := context.Background()

	_ = kl.Do(ctx, "wallet:user-1", func(context.Context) error {
		fmt.Println("    Acquired exclusive per-key lock for wallet:user-1")
		return nil
	})

	if unlock, ok := kl.TryLock("wallet:user-2"); ok {
		fmt.Println("    TryLock succeeded on independent key wallet:user-2")
		unlock()
	}

	st := kl.Stats()
	fmt.Printf("    KeyedLock Telemetry: Shards=%d | ActiveKeys=%d | Acquired=%d | Released=%d (Zero-Leak)\n",
		st.ShardCount, st.ActiveKeys, st.TotalAcquired, st.TotalReleased)
}
