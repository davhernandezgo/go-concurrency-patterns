package swrcache

import (
	"fmt"
	"sync"
	"time"
)

type cacheEntry[K comparable, V any] struct {
	key        K
	val        V
	err        error
	isNegative bool
	softExpiry time.Time
	hardExpiry time.Time
	prev       *cacheEntry[K, V]
	next       *cacheEntry[K, V]
}

type inflightCall[V any] struct {
	done chan struct{}
	val  V
	err  error
}

type shard[K comparable, V any] struct {
	mu       sync.Mutex
	items    map[K]*cacheEntry[K, V]
	inflight map[K]*inflightCall[V]
	head     *cacheEntry[K, V] // most recently used
	tail     *cacheEntry[K, V] // least recently used
	maxItems int               // 0 = unbounded
	_pad     [40]byte          // mitigate false sharing across adjacent shards
}

func newShard[K comparable, V any](maxItems int) shard[K, V] {
	return shard[K, V]{
		items:    make(map[K]*cacheEntry[K, V]),
		inflight: make(map[K]*inflightCall[V]),
		maxItems: maxItems,
	}
}

func (s *shard[K, V]) moveToFront(e *cacheEntry[K, V]) {
	if s.head == e {
		return
	}
	s.unlink(e)
	s.pushFront(e)
}

func (s *shard[K, V]) pushFront(e *cacheEntry[K, V]) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	}
	s.head = e
	if s.tail == nil {
		s.tail = e
	}
}

func (s *shard[K, V]) unlink(e *cacheEntry[K, V]) {
	if e.prev != nil {
		e.prev.next = e.next
	} else if s.head == e {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else if s.tail == e {
		s.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (s *shard[K, V]) put(key K, val V, err error, isNeg bool, softExp, hardExp time.Time) (evictedKey K, evictedVal V, evicted bool) {
	if existing, ok := s.items[key]; ok {
		existing.val = val
		existing.err = err
		existing.isNegative = isNeg
		existing.softExpiry = softExp
		existing.hardExpiry = hardExp
		s.moveToFront(existing)
		return evictedKey, evictedVal, false
	}

	if s.maxItems > 0 && len(s.items) >= s.maxItems && s.tail != nil {
		victim := s.tail
		s.unlink(victim)
		delete(s.items, victim.key)
		evictedKey = victim.key
		evictedVal = victim.val
		evicted = !victim.isNegative
	}

	entry := &cacheEntry[K, V]{
		key:        key,
		val:        val,
		err:        err,
		isNegative: isNeg,
		softExpiry: softExp,
		hardExpiry: hardExp,
	}
	s.items[key] = entry
	s.pushFront(entry)
	return evictedKey, evictedVal, evicted
}

// hashKey computes an FNV-1a 64-bit hash for common comparable types with zero heap allocations.
func hashKey[K comparable](key K) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)

	h := uint64(offset64)
	switch v := any(key).(type) {
	case string:
		for i := 0; i < len(v); i++ {
			h ^= uint64(v[i])
			h *= prime64
		}
		return h
	case int:
		return mixUint64(uint64(v))
	case int64:
		return mixUint64(uint64(v))
	case int32:
		return mixUint64(uint64(v))
	case uint64:
		return mixUint64(v)
	case uint32:
		return mixUint64(uint64(v))
	case uint:
		return mixUint64(uint64(v))
	default:
		s := fmt.Sprintf("%v", key)
		for i := 0; i < len(s); i++ {
			h ^= uint64(s[i])
			h *= prime64
		}
		return h
	}
}

func mixUint64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}
