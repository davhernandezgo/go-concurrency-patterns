package keyedlock

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/bits"
	"sync"
	"sync/atomic"
)

const defaultShardCount = 64

var (
	// ErrInvalidShardCount is returned when a configured shard count is <= 0.
	ErrInvalidShardCount = errors.New("keyedlock: shard count must be positive")

	// ErrNilContext is returned when a nil context.Context is passed to Lock or Do.
	ErrNilContext = errors.New("keyedlock: context must not be nil")

	// ErrNilFunc is returned when a nil callback is passed to Do.
	ErrNilFunc = errors.New("keyedlock: callback function must not be nil")
)

type waiter struct {
	ready chan struct{}
}

type keyEntry struct {
	locked  bool
	refs    int
	waiters list.List
}

type shard[K comparable] struct {
	mu      sync.Mutex
	entries map[K]*keyEntry
}

// StatsSnapshot captures point-in-time telemetry for a KeyedLock instance.
type StatsSnapshot struct {
	ShardCount       int
	ActiveKeys       int
	TotalAcquired    uint64
	TotalReleased    uint64
	TotalContended   uint64
	TotalTimeouts    uint64
	TotalTryRejected uint64
}

// Option configures a KeyedLock instance.
type Option[K comparable] func(*config[K])

type config[K comparable] struct {
	shardCount int
	hasher     func(K) uint64
}

// WithShardCount sets the number of lock stripes (rounded up to the next power of two).
func WithShardCount[K comparable](n int) Option[K] {
	return func(c *config[K]) {
		c.shardCount = n
	}
}

// WithHasher provides a custom 64-bit hash function for key distribution across shards.
func WithHasher[K comparable](fn func(K) uint64) Option[K] {
	return func(c *config[K]) {
		c.hasher = fn
	}
}

// KeyedLock provides sharded, reference-counted per-key mutual exclusion.
// Independent keys execute concurrently across shards, while identical keys are
// serialized in strict FIFO order with context cancellation and zero-leak cleanup.
type KeyedLock[K comparable] struct {
	shards    []shard[K]
	shardMask uint64
	hasher    func(K) uint64

	totalAcquired    atomic.Uint64
	totalReleased    atomic.Uint64
	totalContended   atomic.Uint64
	totalTimeouts    atomic.Uint64
	totalTryRejected atomic.Uint64
}

// New creates a KeyedLock with the provided options.
func New[K comparable](opts ...Option[K]) (*KeyedLock[K], error) {
	cfg := config[K]{
		shardCount: defaultShardCount,
		hasher:     defaultHash[K],
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.shardCount <= 0 {
		return nil, ErrInvalidShardCount
	}
	if cfg.hasher == nil {
		cfg.hasher = defaultHash[K]
	}

	n := nextPowerOfTwo(cfg.shardCount)
	shards := make([]shard[K], n)
	for i := range shards {
		shards[i].entries = make(map[K]*keyEntry)
	}

	return &KeyedLock[K]{
		shards:    shards,
		shardMask: uint64(n - 1),
		hasher:    cfg.hasher,
	}, nil
}

// MustNew creates a KeyedLock and panics if configuration is invalid.
func MustNew[K comparable](opts ...Option[K]) *KeyedLock[K] {
	kl, err := New(opts...)
	if err != nil {
		panic(err)
	}
	return kl
}

// Lock acquires exclusive access for key, blocking until the lock is granted or ctx is cancelled.
// The returned unlock function is idempotent and safe to call multiple times (e.g. via defer).
func (kl *KeyedLock[K]) Lock(ctx context.Context, key K) (func(), error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		kl.totalTimeouts.Add(1)
		return nil, err
	}

	sh := kl.getShard(key)
	sh.mu.Lock()

	entry := sh.entries[key]
	if entry == nil {
		sh.entries[key] = &keyEntry{
			locked: true,
			refs:   1,
		}
		sh.mu.Unlock()
		kl.totalAcquired.Add(1)
		return kl.makeUnlock(sh, key), nil
	}

	if !entry.locked && entry.waiters.Len() == 0 {
		entry.locked = true
		entry.refs++
		sh.mu.Unlock()
		kl.totalAcquired.Add(1)
		return kl.makeUnlock(sh, key), nil
	}

	entry.refs++
	w := &waiter{ready: make(chan struct{})}
	elem := entry.waiters.PushBack(w)
	sh.mu.Unlock()
	kl.totalContended.Add(1)

	select {
	case <-w.ready:
		kl.totalAcquired.Add(1)
		return kl.makeUnlock(sh, key), nil
	case <-ctx.Done():
		err := ctx.Err()
		sh.mu.Lock()
		select {
		case <-w.ready:
			// Ownership was handed off concurrently with cancellation; release cleanly.
			kl.unlockLocked(sh, key, entry)
		default:
			entry.waiters.Remove(elem)
			entry.refs--
			if entry.refs == 0 && !entry.locked {
				delete(sh.entries, key)
			}
		}
		sh.mu.Unlock()
		kl.totalTimeouts.Add(1)
		return nil, err
	}
}

// TryLock attempts to acquire exclusive access for key immediately without blocking.
// To preserve FIFO fairness, it returns false if another caller holds or waits on key.
func (kl *KeyedLock[K]) TryLock(key K) (func(), bool) {
	sh := kl.getShard(key)
	sh.mu.Lock()

	entry := sh.entries[key]
	if entry != nil && (entry.locked || entry.waiters.Len() > 0) {
		sh.mu.Unlock()
		kl.totalTryRejected.Add(1)
		return nil, false
	}

	if entry == nil {
		sh.entries[key] = &keyEntry{
			locked: true,
			refs:   1,
		}
	} else {
		entry.locked = true
		entry.refs++
	}
	sh.mu.Unlock()
	kl.totalAcquired.Add(1)
	return kl.makeUnlock(sh, key), true
}

// Do acquires the lock for key, executes fn, and guarantees unlock via defer.
func (kl *KeyedLock[K]) Do(ctx context.Context, key K, fn func(context.Context) error) error {
	if fn == nil {
		return ErrNilFunc
	}
	unlock, err := kl.Lock(ctx, key)
	if err != nil {
		return err
	}
	defer unlock()
	return fn(ctx)
}

// Stats returns a point-in-time snapshot of active keys and lock telemetry.
func (kl *KeyedLock[K]) Stats() StatsSnapshot {
	active := 0
	for i := range kl.shards {
		kl.shards[i].mu.Lock()
		active += len(kl.shards[i].entries)
		kl.shards[i].mu.Unlock()
	}
	return StatsSnapshot{
		ShardCount:       len(kl.shards),
		ActiveKeys:       active,
		TotalAcquired:    kl.totalAcquired.Load(),
		TotalReleased:    kl.totalReleased.Load(),
		TotalContended:   kl.totalContended.Load(),
		TotalTimeouts:    kl.totalTimeouts.Load(),
		TotalTryRejected: kl.totalTryRejected.Load(),
	}
}

func (kl *KeyedLock[K]) getShard(key K) *shard[K] {
	return &kl.shards[kl.hasher(key)&kl.shardMask]
}

func (kl *KeyedLock[K]) makeUnlock(sh *shard[K], key K) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			sh.mu.Lock()
			if entry, ok := sh.entries[key]; ok {
				kl.unlockLocked(sh, key, entry)
			}
			sh.mu.Unlock()
		})
	}
}

func (kl *KeyedLock[K]) unlockLocked(sh *shard[K], key K, entry *keyEntry) {
	kl.totalReleased.Add(1)
	entry.refs--

	if entry.waiters.Len() > 0 {
		front := entry.waiters.Front()
		w := front.Value.(*waiter)
		entry.waiters.Remove(front)
		entry.locked = true
		close(w.ready)
		return
	}

	entry.locked = false
	if entry.refs == 0 {
		delete(sh.entries, key)
	}
}

func nextPowerOfTwo(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}

func defaultHash[K comparable](key K) uint64 {
	switch v := any(key).(type) {
	case string:
		return fnv1aString(v)
	case int:
		return splitMix64(uint64(v))
	case int64:
		return splitMix64(uint64(v))
	case int32:
		return splitMix64(uint64(v))
	case uint:
		return splitMix64(uint64(v))
	case uint64:
		return splitMix64(v)
	case uint32:
		return splitMix64(uint64(v))
	case uintptr:
		return splitMix64(uint64(v))
	default:
		h := fnv.New64a()
		_, _ = fmt.Fprint(h, v)
		return h.Sum64()
	}
}

func fnv1aString(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
