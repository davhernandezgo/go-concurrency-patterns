# Go Concurrency & Design Patterns in Action

[![Go Version](https://img.shields.io/badge/Go-1.22+-00ADD8?style=for-the-badge&logo=go&logoColor=white)](https://golang.org)
[![CI](https://github.com/davhernandezgo/go-concurrency-patterns/actions/workflows/ci.yml/badge.svg)](https://github.com/davhernandezgo/go-concurrency-patterns/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://opensource.org/licenses/MIT)
[![Coverage](https://img.shields.io/badge/Coverage-100%25-brightgreen?style=for-the-badge)](https://github.com/davhernandezgo/go-concurrency-patterns)

> A production-ready, benchmarked suite of **Idiomatic Design Patterns** and **Advanced Concurrency Primitives** in Go. Designed for high-throughput microservices, distributed pipelines, and resilient backend systems.

---

## 📑 Table of Contents

- [Overview](#-overview)
- [Architecture & Concurrency Visualizations](#-architecture--concurrency-visualizations)
  - [1. Worker Pool with Backpressure](#1-worker-pool-with-backpressure)
  - [2. Multi-Stage Pipeline](#2-multi-stage-pipeline)
  - [3. Fan-Out / Fan-In](#3-fan-out--fan-in)
  - [4. Resilient Circuit Breaker](#4-resilient-circuit-breaker)
  - [5. Concurrent Event Bus (Pub/Sub)](#5-concurrent-event-bus-pubsub)
  - [6. Hedged Requests (Tail-Tolerance)](#6-hedged-requests-tail-tolerance)
  - [7. Bulkhead Resource Isolation](#7-bulkhead-resource-isolation)
  - [8. Resilient Exponential Backoff & Jitter](#8-resilient-exponential-backoff--jitter)
  - [9. Scatter-Gather with Quorum & Cancellation](#9-scatter-gather-with-quorum--cancellation)
  - [10. Distributed Saga Orchestrator (Compensating Transactions)](#10-distributed-saga-orchestrator-compensating-transactions)
  - [11. Adaptive Concurrency Limiting (TCP Vegas & Gradient2)](#11-adaptive-concurrency-limiting-tcp-vegas--gradient2)
  - [12. Future & Promise with Async Combinators](#12-future--promise-with-async-combinators)
  - [13. Work-Stealing Task Scheduler](#13-work-stealing-task-scheduler)
  - [14. Hashed Timing Wheel (High-Resolution Timer Facility)](#14-hashed-timing-wheel-high-resolution-timer-facility)
  - [15. LMAX Disruptor (Lock-Free Ring Buffer & Diamond DAG)](#15-lmax-disruptor-lock-free-ring-buffer--diamond-dag)
  - [16. Actor Model (Typed Mailboxes & Supervision Trees)](#16-actor-model-typed-mailboxes--supervision-trees)
  - [17. Group-Commit Micro-Batcher (Size, Weight & Linger Coalescing)](#17-group-commit-micro-batcher-size-weight--linger-coalescing)
  - [18. Multi-Tenant DRR Fair Scheduler (Noisy-Neighbor Isolation)](#18-multi-tenant-drr-fair-scheduler-noisy-neighbor-isolation)
  - [19. Stale-While-Revalidate (SWR) Coalescing Cache](#19-stale-while-revalidate-swr-coalescing-cache)
  - [20. Consistent Hashing Ring with Bounded Loads](#20-consistent-hashing-ring-with-bounded-loads)
  - [21. Weighted Fair Semaphore (FIFO Anti-Starvation)](#21-weighted-fair-semaphore-fifo-anti-starvation)
  - [22. Sharded Reference-Counted Keyed Lock (Zero-Leak)](#22-sharded-reference-counted-keyed-lock-zero-leak)
- [Catalog of Patterns](#-catalog-of-patterns)
  - [Concurrency Primitives](#concurrency-primitives)
  - [Idiomatic & GoF Design Patterns](#idiomatic--gof-design-patterns)
- [Performance & Benchmarks](#-performance--benchmarks)
- [Getting Started](#-getting-started)
- [Author & Contact](#-author--contact)

---

## 🎯 Overview

In Go, applying classic Object-Oriented patterns blindly often leads to unidiomatic and inefficient code. True Go mastery lies in combining **CSP (Communicating Sequential Processes)** concurrency models with **Go-idiomatic software composition** (interfaces, functional options, middleware decorators, and channel topologies).

This repository serves as a **battle-tested reference** showcasing:
1. **Zero-leak concurrency**: Context cancellation, bounded channel buffers, and guaranteed goroutine lifecycle control.
2. **Backpressure management**: Non-blocking `TrySubmit` and bounded worker queues to prevent out-of-memory cascades under burst traffic.
3. **Resilience engineering**: Circuit Breaker with automatic half-open health checks and Token-Bucket Rate Limiting.
4. **Clean Code & Idiomatic Patterns**: Functional Options, Onion-style HTTP Middleware Chains, and Dynamic Strategy swapping.

---

## 📐 Architecture & Concurrency Visualizations

### 1. Worker Pool with Backpressure
```mermaid
flowchart LR
    A[Incoming Requests] -->|Submit| B[(Job Queue Buffer)]
    B --> W1[Worker Goroutine 1]
    B --> W2[Worker Goroutine 2]
    B --> W3[Worker Goroutine 3]
    B --> Wn[Worker Goroutine N]
    W1 --> C[(Results Channel)]
    W2 --> C
    W3 --> C
    Wn --> C
    C --> D[Consumer / Aggregator]
```

### 2. Multi-Stage Pipeline
```mermaid
flowchart LR
    Gen[Generator Stage] -->|stream chan| Map[Transform Stage]
    Map -->|stream chan| Filter[Filter Stage]
    Filter -->|stream chan| Batch[Batch / Window Stage]
    Batch -->|stream chan| Sink[Final Consumer / DB]
```

### 3. Fan-Out / Fan-In
```mermaid
flowchart TD
    In[High-Volume Input Stream] --> Split{Fan-Out Splitter}
    Split --> P1[Worker 1]
    Split --> P2[Worker 2]
    Split --> P3[Worker 3]
    P1 --> Merge{Fan-In Multiplexer}
    P2 --> Merge
    P3 --> Merge
    Merge --> Out[Unified Output Stream]
```

### 4. Resilient Circuit Breaker
```mermaid
stateDiagram-v2
    [*] --> Closed
    Closed --> Open : Consecutive Failures >= Threshold
    Open --> HalfOpen : Cooldown Timeout Elapsed
    HalfOpen --> Closed : Consecutive Successes >= Threshold
    HalfOpen --> Open : Any Failure Occurs
```

### 5. Concurrent Event Bus (Pub/Sub)
```mermaid
flowchart TD
    P1[Publisher 1] -->|Publish| Bus{Event Bus}
    P2[Publisher 2] -->|Publish| Bus
    Bus -->|Topic: orders.created| S1[Subscriber 1: Email Notification]
    Bus -->|Topic: orders.created| S2[Subscriber 2: Inventory Allocation]
    Bus -->|Topic: orders.*| S3[Subscriber 3: Audit Event Logger]
```

### 6. Hedged Requests (Tail-Tolerance)
```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant Engine as Hedged Engine
    participant P as Primary Replica
    participant H as Hedged Replica (Secondary)

    Client->>Engine: Execute(tasks)
    Engine->>P: Dispatch Task 1 (Primary)
    Note over Engine: Start Hedged Delay Timer (e.g. 30ms)
    Note over P: P99 Tail Latency / Network Jitter...
    Engine-->>Engine: Delay Elapsed (30ms)
    Engine->>H: Dispatch Task 2 (Speculative Hedge)
    H-->>Engine: Response: 200 OK (15ms)
    Note over Engine: Winner Found!
    Engine->>P: Cancel in-flight Context
    Engine-->>Client: Return Result
```

### 7. Bulkhead Resource Isolation
```mermaid
flowchart TD
    Req[Incoming Requests] --> Limit{Active < MaxConcurrent?}
    Limit -->|Yes: Permit Granted| Exec[Execute In-Flight Task]
    Limit -->|No: Capacity Reached| QCheck{Queue < MaxWaitQueue?}
    QCheck -->|Yes: Enqueue| Queue[(Bounded Wait Queue)]
    QCheck -->|No: Full| Reject[Fail-Fast: ErrBulkheadFull]
    Queue -->|QueueTimeout Elapsed| TimedOut[ErrQueueTimeout]
    Queue -->|Permit Freed| Exec
    Exec --> Done[Release Permit & Complete]
```

### 8. Resilient Exponential Backoff & Jitter
```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant Retrier as Retry Engine
    participant S as Downstream Service / DB

    Client->>Retrier: Execute(task)
    Retrier->>S: Attempt 1
    S-->>Retrier: 503 Transient Failure
    Note over Retrier: Full Jitter Sleep: rand(0, base * 2^0)
    Retrier->>S: Attempt 2
    S-->>Retrier: 503 Transient Failure
    Note over Retrier: Full Jitter Sleep: rand(0, base * 2^1)
    Retrier->>S: Attempt 3
    S-->>Retrier: 200 OK (Recovered)
    Retrier-->>Client: Return Result
```

### 9. Scatter-Gather with Quorum & Cancellation
```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant SG as ScatterGather Coordinator
    participant S1 as Shard 1 (Fast)
    participant S2 as Shard 2 (Fast)
    participant S3 as Shard 3 (Slow / Hangs)
    participant S4 as Shard 4 (Slow / Hangs)

    Client->>SG: Execute(4 shards, MinQuorum: 2)
    par Scatter Phase
        SG->>S1: Query Shard 1
        SG->>S2: Query Shard 2
        SG->>S3: Query Shard 3
        SG->>S4: Query Shard 4
    end
    S1-->>SG: 200 OK (10ms) [Success 1/2]
    S2-->>SG: 200 OK (15ms) [Success 2/2: Quorum Met!]
    Note over SG: Quorum Satisfied! Cancel in-flight slow shards
    SG->>S3: Cancel Context (Abort I/O)
    SG->>S4: Cancel Context (Abort I/O)
    SG-->>Client: Return Aggregated Quorum Results (15ms total)
```

### 10. Distributed Saga Orchestrator (Compensating Transactions)
```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant Saga as Saga Coordinator
    participant Pay as Payment Service
    participant Inv as Warehouse (Inventory)
    participant Ship as Shipping Service

    Client->>Saga: Execute(OrderCheckoutState)
    Saga->>Pay: Action: AuthorizePayment($850)
    Pay-->>Saga: 200 OK (Auth-ID: TX-44001)
    Saga->>Inv: Action: ReserveStock(Warehouse-East)
    Inv-->>Saga: 200 OK (Stock Locked)
    Saga->>Ship: Action: DispatchCarrier()
    Ship-->>Saga: 500 Error (Carrier Outage / Reject)
    Note over Saga: Step Failed! Initiate LIFO Compensating Rollback
    Saga->>Inv: Compensate: ReleaseStock(Warehouse-East)
    Inv-->>Saga: Stock Released (Compensated)
    Saga->>Pay: Compensate: Void/Refund($850)
    Pay-->>Saga: Funds Refunded (Compensated)
    Saga-->>Client: Return SagaError (Eventual Consistency Preserved)
```

### 11. Adaptive Concurrency Limiting (TCP Vegas & Gradient2)
```mermaid
flowchart TD
    Req[Incoming Request] --> Limiter{In-Flight < Limit?}
    Limiter -->|Yes| Exec[Execute Operation & Start Timer]
    Limiter -->|No & Queue Full| Rej[429 / ErrLimitExceeded]
    Limiter -->|No & Queue Space| Queue[Wait in Queue for Permit]
    Queue --> Exec
    Exec --> Measure[Stop Timer: Observe RTT]
    Measure --> MinTracker[(Sliding Window Min-RTT Tracker)]
    Measure --> Algo{Algorithm Engine}
    MinTracker --> Algo
    Algo -->|Vegas: Queue < Alpha| Expand[Increase Concurrency Limit +1]
    Algo -->|Vegas: Queue > Beta| Contract[Throttle Concurrency Limit -1]
    Algo -->|Gradient2 / Drop| Backoff[Multiplicative Backoff / Headroom Recalculation]
    Expand --> NextSlot[Signal Next Queued Waiter]
    Contract --> NextSlot
    Backoff --> NextSlot
```

### 12. Future & Promise with Async Combinators
```mermaid
flowchart TD
    Client[Caller / Producer] -->|Spawn / NewPromise| P[Promise / Future]
    P -->|Background Goroutine| Task[Async Task Computation]
    Task -->|Success| Fulfilled[Resolve Value: FULFILLED]
    Task -->|Failure| Rejected[Reject Error: REJECTED]
    Task -->|Cancel| Cancelled[Cancel: CANCELLED]
    Fulfilled --> DoneChan[Close f.Done Channel & Memoize Result]
    Rejected --> DoneChan
    Cancelled --> DoneChan
    DoneChan --> Reader1[Consumer 1: f.Get / Fast Memoized Read]
    DoneChan --> Reader2[Consumer 2: f.Get / Fast Memoized Read]
    DoneChan --> ThenChain[Then Monadic Pipe: f -> NextFuture]
    DoneChan --> CatchHandler[Catch Recovery: Error -> Fallback]
    DoneChan --> Comb[Combinators: All / Any / Race / AllSettled]
```

### 13. Work-Stealing Task Scheduler
```mermaid
flowchart TD
    Ext["External Producer (P2C Routing)"] -->|PushBottom| D0["Worker 0 Local Deque"]
    Ext -->|PushBottom| D1["Worker 1 Local Deque"]
    W0["Worker 0"] -->|PopBottom LIFO| D0
    W0 -->|Spawn Subtasks| D0
    W1["Worker 1 (Idle Thief)"] -->|Empty Local Deque| Probe{"Randomized Victim Probe"}
    Probe -->|StealBatch FIFO Half| D0
    D0 -->|Batch Stolen Tasks| D1
    W1 -->|Execute First & Push Surplus| D1
```

### 14. Hashed Timing Wheel (High-Resolution Timer Facility)
```mermaid
flowchart TD
    Sched["Producer / Caller"] -->|Schedule(delay)| Target{"Target Slot Calc:<br/>slot = (curr + delay/tick) & mask"}
    Target -->|O(1) Insert| B["Slot Bucket (Doubly-Linked List)"]
    Ticker["Clock Ticker Loop (tick = 10ms)"] -->|Advancing CurrentTick| Scan["Process Current Slot"]
    Scan --> B
    B -->|targetTick <= currentTick| Expired["Flush Expired Timers"]
    B -->|targetTick > currentTick| Retain["Retain Multi-Round Timers"]
    Expired --> Dispatcher{"Task Queue Dispatcher"}
    Dispatcher -->|Bounded Buffer| WP["Worker Pool Goroutines"]
    WP --> Task1["Execute User Task"]
    WP -->|interval > 0| Resched["Re-Arm Periodic Timer & Insert Next Slot"]
    Resched --> Target
    Cancel["Caller Stop() / Ctx Cancel"] -->|O(1) Unlink| B
```

### 15. LMAX Disruptor (Lock-Free Ring Buffer & Diamond DAG)
```mermaid
flowchart TD
    subgraph Producers ["Publishers"]
        P1["Producer Goroutine 1"]
        P2["Producer Goroutine N"]
    end

    subgraph Sequencer ["Sequencer & Cache-Line Padded Cursor"]
        CAS{"CAS Claim (Multi) / Next (Single)"}
        SeqBarrier["Sequence Barrier"]
    end

    subgraph RingBuffer ["Pre-Allocated RingBuffer[T] (Power of 2)"]
        RB["[0] | [1] | [2] | [3] | ... | [2^N - 1]<br/>Bitwise Masking: index = seq & mask<br/>Zero GC Allocations in Steady-State"]
    end

    subgraph DiamondDAG ["Diamond Dependency Processing DAG"]
        direction TB
        subgraph Stage1 ["Stage 1: Parallel Consumers"]
            C1["Journaler<br/>(WAL Persistence)"]
            C2["Replicator<br/>(Standby Sync)"]
        end
        subgraph Stage2 ["Stage 2: Dependent Consumer"]
            C3["Business Logic Matching Engine<br/>(Blocked until min(C1, C2) >= seq)"]
        end
    end

    P1 & P2 -->|Next(n)| CAS
    CAS -->|Slot Indexed| RB
    P1 & P2 -->|Publish(seq)| SeqBarrier
    SeqBarrier -->|WaitStrategy| C1 & C2
    C1 & C2 -->|Barrier.WaitFor(seq)| C3
    C3 -.->|Gating Sequence (Prevents Overwrite)| CAS
```

### 16. Actor Model (Typed Mailboxes & Supervision Trees)
```mermaid
flowchart TD
    Caller["Producers / Callers"] -->|"Tell / TryTell / Ask"| MB["Bounded Typed Mailbox<br/>(Block | Reject | DropNewest | DropOldest)"]
    MB -->|"Full / Stopped"| DLQ["Dead Letter Handler & Metrics"]
    MB -->|"FIFO Single-Writer Loop"| Loop["Actor Goroutine<br/>(Isolated Closure State)"]
    Loop -->|"Success + Ask Reply"| Caller
    Loop -->|"Error or Recovered Panic"| Sup{"Supervisor Strategy<br/>(Sliding-Window Restart Budget)"}
    Sup -->|"DirectiveResume"| Loop
    Sup -->|"DirectiveRestart<br/>(PreRestart -> Factory -> PreStart)"| Loop
    Sup -->|"DirectiveStop"| Term["Stop Children & PostStop"]
    Sup -->|"DirectiveEscalate"| Parent["Parent Supervisor"]
```

### 17. Group-Commit Micro-Batcher (Size, Weight & Linger Coalescing)
```mermaid
flowchart TD
    Producers["Concurrent Callers<br/>(Execute / Submit / TrySubmit)"] -->|"Backpressure Policy<br/>(Block | Reject | DropOldest)"| Ring["Bounded Circular Ring Queue"]
    Ring -->|"Count >= MaxBatchSize"| Coord{"Batch Coordinator<br/>(Dual-Trigger + Linger Timer)"}
    Ring -->|"Weight >= MaxBatchWeight"| Coord
    Ring -->|"MaxWait Linger Expired"| Coord
    Ring -->|"Manual Flush / Shutdown"| Coord
    Coord -->|"Acquire Flush Slot (Semaphore)"| Workers["Concurrent Flush Workers<br/>(Panic Recovery + Result Fan-Out)"]
    Workers -->|"Per-Item R / error"| Producers
```

### 18. Multi-Tenant DRR Fair Scheduler (Noisy-Neighbor Isolation)
```mermaid
flowchart TD
    Producers["Multi-Tenant Callers<br/>(Execute / Submit / TrySubmit)"] -->|"Per-Tenant Overflow<br/>(Block | Reject | DropOldest)"| TQueues["Isolated Tenant Ring Queues<br/>(Tenant A Weight=3 | Tenant B Weight=1 | ...)"]
    TQueues -->|"Active List (O(1) Doubly-Linked)"| DRR{"Deficit Round-Robin (DRR)<br/>+ MaxTenantInFlight Cap"}
    DRR -->|"deficit >= task.cost & inFlight < Cap"| Workers["Shared Worker Pool<br/>(Work-Conserving + Panic Recovery)"]
    DRR -->|"deficit < task.cost"| Rotate["Preserve Deficit & Rotate to Tail"]
    Rotate --> DRR
    Workers -->|"Per-Task Result / Error"| Producers
```

### 19. Stale-While-Revalidate (SWR) Coalescing Cache
```mermaid
flowchart TD
    Caller["Concurrent Readers"] -->|"hash(key) & shardMask"| Shard["Sharded LRU Bucket + Singleflight"]
    Shard -->|"t < SoftExpiry"| Fresh["Fresh Hit (0 allocs/op)"]
    Shard -->|"SoftExpiry <= t < HardExpiry"| Stale["Return Stale Immediately"]
    Stale -->|"1st stale caller & sem slot free"| Bg["Async Background Refresh"]
    Shard -->|"Miss or t >= HardExpiry"| SF{"In-Flight Load Exists?"}
    SF -->|"Yes (Coalesced)"| Wait["Await Shared Result"]
    SF -->|"No (Leader)"| Load["Invoke Loader + Update LRU"]
    Load --> Wait
```

### 20. Consistent Hashing Ring with Bounded Loads
```mermaid
flowchart TD
    Req["Locate / Acquire(key)"] -->|"FNV-1a + SplitMix64"| Search["Binary Search Sorted Virtual Ring"]
    Search -->|"Locate(key)"| Fast["Zero-Alloc Primary Node"]
    Search -->|"Acquire(key)"| Check{"node.load < ceil((total+1)*c*w/W)?"}
    Check -->|"Yes (CAS +1)"| Lease["Return Active Lease[N]"]
    Check -->|"No (Hot-Key Cap)"| Walk["Clockwise Spillover to Next Physical Node"]
    Walk --> Check
    Lease -->|"Release()"| Dec["Atomic Load Decrement"]
```

### 21. Weighted Fair Semaphore (FIFO Anti-Starvation)
```mermaid
flowchart TD
    Req["Acquire(ctx, weight)"] -->|"weight <= available & queue empty"| Fast["Fast-Path Grant"]
    Req -->|"insufficient capacity or waiters > 0"| Queue["Enqueue Waiter in Strict FIFO List"]
    Queue -->|"ctx.Done()"| Cancel["Remove Waiter & Wake Eligible Next"]
    Release["Release(weight) / SetCapacity(new)"] -->|"Check head of FIFO queue"| Wake{"available >= front.weight?"}
    Wake -->|"Yes"| Grant["Grant & Close front.ready"]
    Grant --> Wake
    Wake -->|"No (Preserve Fairness)"| Stop["Stop Scan (Anti-Starvation)"]
```

### 22. Sharded Reference-Counted Keyed Lock (Zero-Leak)
```mermaid
flowchart TD
    Req["Lock(ctx, key) / TryLock(key)"] -->|"FNV-1a / SplitMix64 & shardMask"| Shard["Lock Stripe (64 Shards)"]
    Shard -->|"entry == nil or unlocked"| Grant["Create/Reuse Entry (refs++) & Grant"]
    Shard -->|"entry.locked == true"| Wait["Enqueue FIFO Waiter (refs++)"]
    Wait -->|"ctx.Done()"| Cancel["Remove Waiter (refs--) & Evict if 0"]
    Unlock["unlock() (sync.Once)"] -->|"refs--"| Next{"Waiters > 0?"}
    Next -->|"Yes"| HandOff["Transfer Lock to FIFO Head"]
    Next -->|"No & refs == 0"| Evict["Delete Key From Shard Map (Zero-Leak)"]
```

---

## 📦 Catalog of Patterns

### Concurrency Primitives

| Pattern | Description | Key Features |
| :--- | :--- | :--- |
| **Worker Pool** (`pkg/concurrency/workerpool`) | Manages fixed workers consuming from a synchronized queue. | Dynamic types via Go Generics, graceful shutdown via `Stop()` and `StopNow()`, non-blocking `TrySubmit()`. |
| **Pipeline** (`pkg/concurrency/pipeline`) | Composable data transformations connected via channels. | `Generator`, `Map`, `Filter`, `Batch` with time-window fallback, and `Reduce`. |
| **Fan-Out / Fan-In** (`pkg/concurrency/fanout`) | Distributes workloads across goroutines and multiplexes results. | Parallel CPU/IO multiplexing with `sync.WaitGroup` and leak-free cancellation. |
| **Circuit Breaker** (`pkg/concurrency/circuitbreaker`) | Prevents cascading system failures during downstream outages. | Three-state machine (`CLOSED`, `OPEN`, `HALF_OPEN`), thread-safe state transitions, zero external dependencies. |
| **Token Bucket Limiter** (`pkg/concurrency/ratelimiter`) | Throttles traffic allowing bursts up to bucket capacity. | Float precision refill calculation, instant `Allow()`, and non-busy-waiting `Wait(ctx)`. |
| **Singleflight** (`pkg/concurrency/singleflight`) | Suppresses duplicate in-flight requests (cache stampede prevention). | Executes identical concurrent requests only once, broadcasting results across all waiting callers. Supports blocking `Do()` and non-blocking `DoChan()` for timeout/context select loops. |
| **Event Bus (Pub/Sub)** (`pkg/concurrency/pubsub`) | High-performance in-memory 1-to-N publish/subscribe broker. | Generic types, hierarchical/wildcard topic matching (`*`, `prefix.*`), configurable backpressure (`Block`, `DropOldest`, `DropNewest`), and leak-free graceful shutdown. |
| **Hedged Requests** (`pkg/concurrency/hedged`) | Eliminates high-percentile (P99/P99.9) tail latency via speculative execution. | Configurable hedging delay, capped concurrency (`WithMaxHedges`), instant failover on early errors, context cancellation for losers, and atomic telemetry metrics. |
| **Bulkhead** (`pkg/concurrency/bulkhead`) | Isolates downstream dependency resources and throttles execution. | Bounded concurrency limit, queue capacity buffering, strict queue wait timeout, fail-fast `TryExecute()`, zero allocations on fast-path. |
| **Retry & Jitter** (`pkg/concurrency/retry`) | Resilient transient failure recovery with backoff and anti-collision jitter. | Exponential growth, configurable jitter strategies (`FullJitter`, `EqualJitter`, `NoJitter`), error classification predicates (`WithRetryIf`), and non-leaking context timers. |
| **Scatter-Gather** (`pkg/concurrency/scattergather`) | Parallel query federation across distributed shards/replicas with quorum. | MinQuorum fast-exit, deadline-bounded graceful degradation, fail-fast on impossible quorum, early context cancellation of slower in-flight tasks, custom aggregation folding, and atomic telemetry. |
| **Adaptive Concurrency Limiter** (`pkg/concurrency/adaptivelimit`) | Dynamic auto-tuning concurrency limit based on live latency feedback (TCP Vegas & Netflix Gradient2). | Replaces fragile static bulkheads with dynamic Little's Law feedback. Expands capacity during low latency and automatically throttles during congestion/GC pauses, sliding-window min-RTT tracking, bounded wait queue, and zero-allocation updates (380M+ ops/sec). |
| **Future & Promise** (`pkg/concurrency/future`) | Type-safe asynchronous computation with monadic chaining and combinators. | Thread-safe zero-contention memoization (23M+ ops/sec), `Promise.Resolve()` / `Reject()`, monadic `.Then()` / `.Catch()`, non-blocking `.Done()`, context-aware `.Get()`, and async combinators (`All` fail-fast, `Any` aggregate-error, `Race` fastest-replica, `AllSettled`). |
| **Work-Stealing Scheduler** (`pkg/concurrency/workstealing`) | Multi-core task scheduler with per-worker double-ended queues and randomized batch stealing. | Power-of-Two-Choices routing, cache-local LIFO `PopBottom` & FIFO half-batch `StealBatch`, context-aware fork-join `Spawn()`, generic `SubmitAsync` / `ParallelMap` / `ParallelForEach`, panic recovery, and zero-busy-wait parking. |
| **Hashed Timing Wheel** (`pkg/concurrency/timingwheel`) | High-resolution, low-overhead timer facility for millions of concurrent deadlines and heartbeats (Varghese & Lauck). | O(1) scheduling, cancellation (`Stop()`), and re-arming (`Reset()`), fine-grained per-slot bucket mutexes, multi-round circular slots, non-blocking worker pool dispatcher, periodic recurring timers, context cancellation, panic recovery, and atomic telemetry. |
| **LMAX Disruptor** (`pkg/concurrency/disruptor`) | Mechanical sympathy lock-free ring buffer for ultra-high-throughput inter-thread event messaging with complex dependency graphs. | Cache-line padded atomic 64-bit sequences (false sharing prevention), power-of-two pre-allocated circular buffer with bitwise masking, single-producer & multi-producer CAS sequencers, wait strategies (`BusySpin`, `Yield`, `Sleeping`, `Blocking`), sequence barriers, Diamond DAG dependencies (e.g. parallel Journaler + Replicator -> Business Matching Engine), contiguous batch processing, zero-allocation steady state (14M+ ops/sec), and graceful drain. |
| **Actor Model** (`pkg/concurrency/actor`) | Fault-tolerant message-driven concurrency with isolated state, bounded mailboxes, and hierarchical supervision trees. | Generic `Tell`/`TryTell` & typed `Ask` request-reply, 4 overflow strategies (`Block`, `Reject`, `DropNewest`, `DropOldest`), automatic panic recovery (`*PanicError`), `OneForOne` supervision (`Resume`, `Restart`, `Stop`, `Escalate`) with sliding-window restart limits & exponential backoff, parent-child cascade shutdown, dead-letter telemetry, and zero-allocation `Tell` fast path (~4.6M msg/sec). |
| **Group-Commit Micro-Batcher** (`pkg/concurrency/batcher`) | High-throughput request coalescing and adaptive micro-batching for WAL group commits, bulk DB writes, and telemetry sinks. | Generic `Execute` synchronous group-commit & `Submit`/`TrySubmit` async paths (`0 allocs/op`), dual-trigger flushing (`MaxBatchSize`, `MaxBatchWeight` custom sizer, and `MaxWait` linger timer), bounded circular ring buffer with `Block`/`Reject`/`DropOldest` backpressure, concurrent flush semaphore, context cancellation skip, panic recovery, `Flush` barriers, and graceful `Shutdown` drain. |
| **Multi-Tenant DRR Fair Scheduler** (`pkg/concurrency/fairscheduler`) | Deficit Round-Robin (DRR) task scheduler isolating noisy neighbors with weighted fairness and work conservation. | Generic `Scheduler[K, T, R]`, O(1) intrusive active-tenant list, weighted DRR quantum + custom `CostFunc` with fast-forward round advancement, optional `MaxTenantInFlight` concurrency caps, per-tenant bounded ring queues (`Block`/`Reject`/`DropOldest`), runtime `SetTenantWeight`, idle ephemeral-tenant cleanup, panic recovery, `Shutdown`/`ShutdownNow`, and zero-alloc `TrySubmit` fast path. |
| **SWR Coalescing Cache** (`pkg/concurrency/swrcache`) | Sharded Stale-While-Revalidate (SWR) cache with per-key singleflight coalescing and bounded O(1) LRU eviction. | Generic `Cache[K, V]`, power-of-2 FNV-1a sharding, zero-alloc fresh hits (`65 ns/op`), non-blocking SWR background reloads capped by bounded semaphore, thundering-herd singleflight coalescing detached from single-waiter cancellation, negative-TTL error shielding, panic recovery, and atomic telemetry. |
| **Consistent Hash Ring (Bounded Loads)** (`pkg/concurrency/consistenthash`) | Virtual-node consistent hashing ring with weighted capacity, replication-aware `LocateN`, and Mirrokni-Thorup-Zadimoghaddam bounded-load spillover. | Generic `Ring[N comparable]`, zero-alloc FNV-1a + SplitMix64 `Locate` (`25 ns/op`, `0 B/op`), atomic CAS `Acquire`/`Release` leases preventing hot-key cascades, stack-allocated distinct-node tracking, safe dynamic `AddWeighted`/`Remove`, and telemetry counters. |
| **Weighted Fair Semaphore** (`pkg/concurrency/semaphore`) | Bounded weighted resource admission control with strict FIFO waiter queue and dynamic capacity resizing. | Anti-starvation FIFO queueing, `TryAcquire`, `Acquire(ctx, weight)` with safe cancellation cleanup that wakes subsequent waiters, `SetCapacity`, bounds validation (`ErrExceedsCapacity`, `ErrReleaseExceedsAcquired`), and `StatsSnapshot` telemetry. |
| **Sharded Keyed Lock** (`pkg/concurrency/keyedlock`) | Generic sharded per-key mutual exclusion with automatic reference-counted eviction and context cancellation. | `KeyedLock[K comparable]` with power-of-2 FNV-1a/SplitMix64 shards, FIFO per-key wait queue, `Lock(ctx, key)`, `TryLock(key)`, panic-safe `Do()`, idempotent `sync.Once` unlock, zero-leak map eviction when `refs == 0`, and atomic telemetry. |

### Idiomatic & GoF Design Patterns

| Pattern | Package | Real-World Application |
| :--- | :--- | :--- |
| **Functional Options** | `pkg/patterns/functionaloptions` | Flexible, backward-compatible constructor for servers, HTTP clients, and database connection pools without constructor telescoping. |
| **Middleware / Decorator** | `pkg/patterns/middleware` | Onion-style HTTP request decorators for Distributed Tracing (Correlation ID), Request Timing, and Panic Recovery. |
| **Strategy** | `pkg/patterns/strategy` | Polymorphic payment engines (Credit Card, Crypto, ACH) hot-swappable at runtime. |
| **Thread-Safe Singleton** | `pkg/patterns/singleton` | Safe single-instance initialization using `sync.Once`. |
| **Saga Orchestrator** | `pkg/patterns/saga` | Distributed multi-service transaction coordinator featuring generic typed state, concurrent step groups, automatic reverse (LIFO) compensating rollback, and fault tolerance without 2PC. |

---

## ⚡ Performance & Benchmarks

Run benchmarks locally on your machine:
```bash
make bench
# or
go test -bench=. -benchmem ./...
```

Sample benchmark output (`Apple M1 Pro`, `Go 1.22+`):
```text
BenchmarkPubSub_Publish_SingleSub-10           11990934        101.2 ns/op          8 B/op          1 allocs/op
BenchmarkPubSub_Publish_FanOut_10Subs-10       2239363        525.9 ns/op         80 B/op          1 allocs/op
BenchmarkPubSub_Publish_DropOldest-10          6577617        192.5 ns/op          8 B/op          1 allocs/op
BenchmarkPubSub_Publish_Wildcard-10            3938796        303.6 ns/op         24 B/op          2 allocs/op
BenchmarkHedged_PrimaryFast-10                 1321935        864.7 ns/op        648 B/op          9 allocs/op
BenchmarkHedged_ParallelRace-10                1689344        722.1 ns/op        464 B/op          7 allocs/op
BenchmarkCircuitBreaker_Execute_Closed-10     31254645         37.6 ns/op          0 B/op          0 allocs/op
BenchmarkBulkhead_Execute_UnderLimit-10       19077610         65.8 ns/op          0 B/op          0 allocs/op
BenchmarkBulkhead_TryExecute-10               17008509         70.0 ns/op          0 B/op          0 allocs/op
BenchmarkRetry_ImmediateSuccess-10           13846765        116.0 ns/op          0 B/op          0 allocs/op
BenchmarkRetry_TransientWithJitter-10           273542       3740.0 ns/op        247 B/op          2 allocs/op
BenchmarkScatterGather_FastQuorum-10           1334749        804.4 ns/op        984 B/op         16 allocs/op
BenchmarkScatterGather_AllComplete-10          1414911        828.4 ns/op        984 B/op         16 allocs/op
BenchmarkScatterGather_Aggregator-10           1941706        619.5 ns/op        936 B/op         15 allocs/op
BenchmarkFuture_Resolved_Get-10               22998363         51.7 ns/op          0 B/op          0 allocs/op
BenchmarkFuture_Promise_Resolve-10            19597155         60.8 ns/op        176 B/op          2 allocs/op
BenchmarkFuture_Then_Chain-10                  2115434        563.3 ns/op        408 B/op          6 allocs/op
BenchmarkFuture_Spawn_Get-10                   2011544        592.4 ns/op        352 B/op          6 allocs/op
BenchmarkFuture_All_10Tasks-10                  251983       4711.0 ns/op       3216 B/op         38 allocs/op
BenchmarkLimiter_TryAcquire_Release-10         6397892        170.0 ns/op         64 B/op          1 allocs/op
BenchmarkLimiter_Acquire_Parallel-10           2430813        491.7 ns/op         64 B/op          1 allocs/op
BenchmarkLimiter_Vegas_Update-10             385538967          3.1 ns/op          0 B/op          0 allocs/op
BenchmarkLimiter_Gradient_Update-10          382247167          3.1 ns/op          0 B/op          0 allocs/op
BenchmarkSaga_Success-10                       2898758        411.4 ns/op        856 B/op          7 allocs/op
BenchmarkSaga_CompensateOnFailure-10           1528015        798.6 ns/op       1832 B/op         15 allocs/op
BenchmarkSaga_ConcurrentStepGroups-10          1579855        775.2 ns/op       1544 B/op         18 allocs/op
BenchmarkDeque_PushPopBottom-10               43363773         27.6 ns/op          0 B/op          0 allocs/op
BenchmarkDeque_StealBatch-10                   5026946        239.1 ns/op          0 B/op          0 allocs/op
BenchmarkScheduler_ParallelSubmit-10           2078265        552.7 ns/op          0 B/op          0 allocs/op
BenchmarkScheduler_RecursiveSpawn-10             89515      13544.0 ns/op          0 B/op          0 allocs/op
BenchmarkTimingWheel_Schedule_Stop-10          6942525        153.5 ns/op        376 B/op          4 allocs/op
BenchmarkTimingWheel_Schedule_Parallel-10      2388354        509.9 ns/op        376 B/op          4 allocs/op
BenchmarkSingleProducer_PublishConsume-10     17445219         70.8 ns/op          0 B/op          0 allocs/op
BenchmarkMultiProducer_ParallelPublish-10      5850979        228.7 ns/op          0 B/op          0 allocs/op
BenchmarkBatchPublish_PublishConsume-10        3362719        387.4 ns/op         11 B/op          1 allocs/op
BenchmarkDiamondPipeline-10                    8456863        123.7 ns/op          0 B/op          0 allocs/op
BenchmarkActor_Tell-10                         5952658        215.3 ns/op          0 B/op          0 allocs/op
BenchmarkActor_Tell_Parallel-10                5983480        200.8 ns/op          0 B/op          0 allocs/op
BenchmarkActor_Ask_RoundTrip-10                1430326       1314.0 ns/op        216 B/op          5 allocs/op
BenchmarkActor_DropOldest_Overflow-10          4581324        260.4 ns/op          7 B/op          0 allocs/op
BenchmarkBatcher_Submit_Async-10              21509680         48.4 ns/op         10 B/op          0 allocs/op
BenchmarkBatcher_Execute_GroupCommit_Parallel-10 825765      2550.0 ns/op        224 B/op          2 allocs/op
BenchmarkBatcher_TrySubmit_DropOldest-10       8034760        131.2 ns/op         16 B/op          0 allocs/op
BenchmarkFairScheduler_TrySubmit_MultiTenant-10 3448310        338.7 ns/op         52 B/op          0 allocs/op
BenchmarkFairScheduler_Execute_Parallel-10       915055       1269.0 ns/op        226 B/op          2 allocs/op
BenchmarkFairScheduler_DRR_Contention_8Tenants-10 4785285      245.4 ns/op         18 B/op          0 allocs/op
BenchmarkSWRCache_Get_FreshHit-10                 18401416        65.2 ns/op          0 B/op          0 allocs/op
BenchmarkSWRCache_Get_FreshHit_Parallel-10        14173765        84.4 ns/op          0 B/op          0 allocs/op
BenchmarkSWRCache_Get_CoalescedMiss_Parallel-10    1530444       772.4 ns/op        147 B/op          2 allocs/op
BenchmarkConsistentHash_Locate-10                   47207016        25.1 ns/op          0 B/op          0 allocs/op
BenchmarkConsistentHash_Locate_Parallel-10           7730312       163.7 ns/op          0 B/op          0 allocs/op
BenchmarkConsistentHash_AcquireRelease_Parallel-10   3448284       323.1 ns/op         48 B/op          1 allocs/op
BenchmarkWeightedSemaphore_Uncontended-10            4205196        28.0 ns/op          0 B/op          0 allocs/op
BenchmarkWeightedSemaphore_Contended-10               558734       208.9 ns/op          2 B/op          0 allocs/op
BenchmarkWeightedSemaphore_TryAcquire-10              701702       186.3 ns/op          0 B/op          0 allocs/op
BenchmarkKeyedLock_Uncontended-10                     509580       250.4 ns/op        160 B/op          4 allocs/op
BenchmarkKeyedLock_MultiKeyParallel-10                286772       439.0 ns/op        161 B/op          4 allocs/op
BenchmarkKeyedLock_TryLockUncontended-10              484416       214.0 ns/op        128 B/op          3 allocs/op
BenchmarkWorkerPool-10                            2457     481460 ns/op       4363 B/op         16 allocs/op
BenchmarkUnboundedGoroutines-10                   3879     294619 ns/op      40059 B/op       2001 allocs/op
```

> **Engineering Insight**: While spawning unconstrained goroutines is quick for small tasks, a bounded Worker Pool dramatically caps memory allocations, prevents thread thrashing, and shields downstream databases/APIs from resource exhaustion. The striped generic Pub/Sub broker processes over 11M msg/sec with sub-microsecond latency and negligible allocations under backpressure.

---

## 🚀 Getting Started

### Prerequisites
- **Go 1.22+** installed.
- Optional: `make` command-line utility.

### Running the Live Interactive Demo
```bash
# Clone the repository
git clone https://github.com/davhernandezgo/go-concurrency-patterns.git
cd go-concurrency-patterns

# Run live demonstrations of all patterns
go run ./cmd/demo/main.go
# or
make run
```

### Running Unit Tests with Race Detection
```bash
make test
# or
go test -v -race ./...
```

---

## 👨‍💻 Author & Contact

**David E. Hernandez G**
- **GitHub**: [@davhernandezgo](https://github.com/davhernandezgo)
- **LinkedIn**: [David Hernandez](https://www.linkedin.com/in/davhernandezgo/)
- **Specialization**: Backend Distributed Systems · Go (Golang) · Java 21 / Spring Boot 3
