package workstealing

import (
	"math/bits"
	"sync"
	"sync/atomic"
)

const defaultInitialDequeCap = 64

// Deque is a thread-safe, auto-growing double-ended circular buffer queue tailored
// for work-stealing schedulers.
//
// The owning worker pushes and pops tasks at the bottom (LIFO) for maximum CPU cache
// locality, while idle thief workers steal tasks from the top (FIFO) in batches to
// amortize synchronization overhead.
type Deque[T any] struct {
	mu     sync.Mutex
	buf    []T
	head   int
	tail   int
	count  int
	maxCap int
	size   atomic.Int64
}

// NewDeque creates a Deque with the specified initial and optional maximum capacities.
// If initialCap <= 0, a sensible power-of-two default (64) is chosen.
// If maxCap <= 0, the deque grows dynamically without an upper bound.
func NewDeque[T any](initialCap, maxCap int) *Deque[T] {
	if initialCap <= 0 {
		initialCap = defaultInitialDequeCap
	}
	capPow2 := nextPowerOfTwo(initialCap)
	if maxCap > 0 && capPow2 > nextPowerOfTwo(maxCap) {
		capPow2 = nextPowerOfTwo(maxCap)
	}
	if capPow2 < 4 {
		capPow2 = 4
	}

	return &Deque[T]{
		buf:    make([]T, capPow2),
		maxCap: maxCap,
	}
}

// PushBottom appends an item to the bottom (tail) of the deque.
// Returns false if a bounded maxCap was configured and is currently reached.
func (d *Deque[T]) PushBottom(item T) bool {
	d.mu.Lock()
	if d.maxCap > 0 && d.count >= d.maxCap {
		d.mu.Unlock()
		return false
	}
	if d.count == len(d.buf) {
		d.grow(d.count + 1)
	}
	d.buf[d.tail] = item
	d.tail = (d.tail + 1) & (len(d.buf) - 1)
	d.count++
	d.size.Store(int64(d.count))
	d.mu.Unlock()
	return true
}

// PushBatch appends multiple items to the bottom of the deque in a single lock acquisition.
// Returns the number of items actually pushed (which may be less than len(items) if bounded).
func (d *Deque[T]) PushBatch(items []T) int {
	if len(items) == 0 {
		return 0
	}
	d.mu.Lock()
	available := len(items)
	if d.maxCap > 0 {
		remaining := d.maxCap - d.count
		if remaining <= 0 {
			d.mu.Unlock()
			return 0
		}
		if available > remaining {
			available = remaining
		}
	}
	if d.count+available > len(d.buf) {
		d.grow(d.count + available)
	}
	mask := len(d.buf) - 1
	for i := 0; i < available; i++ {
		d.buf[d.tail] = items[i]
		d.tail = (d.tail + 1) & mask
	}
	d.count += available
	d.size.Store(int64(d.count))
	d.mu.Unlock()
	return available
}

// PopBottom removes and returns the newest item from the bottom (LIFO).
func (d *Deque[T]) PopBottom() (T, bool) {
	d.mu.Lock()
	if d.count == 0 {
		d.mu.Unlock()
		var zero T
		return zero, false
	}
	d.tail = (d.tail - 1) & (len(d.buf) - 1)
	item := d.buf[d.tail]
	var zero T
	d.buf[d.tail] = zero // prevent retaining GC references
	d.count--
	d.size.Store(int64(d.count))
	d.mu.Unlock()
	return item, true
}

// StealTop removes and returns the oldest item from the top (FIFO).
func (d *Deque[T]) StealTop() (T, bool) {
	d.mu.Lock()
	if d.count == 0 {
		d.mu.Unlock()
		var zero T
		return zero, false
	}
	item := d.buf[d.head]
	var zero T
	d.buf[d.head] = zero // prevent retaining GC references
	d.head = (d.head + 1) & (len(d.buf) - 1)
	d.count--
	d.size.Store(int64(d.count))
	d.mu.Unlock()
	return item, true
}

// StealBatch steals up to half of the deque's items (minimum 1 if non-empty, capped by
// maxSteal and len(dst)) from the top (FIFO) into dst.
// Returns the number of items stolen.
func (d *Deque[T]) StealBatch(dst []T, maxSteal int) int {
	if len(dst) == 0 {
		return 0
	}
	d.mu.Lock()
	if d.count == 0 {
		d.mu.Unlock()
		return 0
	}

	toSteal := d.count / 2
	if toSteal == 0 {
		toSteal = 1
	}
	if maxSteal > 0 && toSteal > maxSteal {
		toSteal = maxSteal
	}
	if toSteal > len(dst) {
		toSteal = len(dst)
	}

	mask := len(d.buf) - 1
	var zero T
	for i := 0; i < toSteal; i++ {
		dst[i] = d.buf[d.head]
		d.buf[d.head] = zero
		d.head = (d.head + 1) & mask
	}
	d.count -= toSteal
	d.size.Store(int64(d.count))
	d.mu.Unlock()
	return toSteal
}

// Clear removes all items from the deque and zeroes backing slots for GC.
func (d *Deque[T]) Clear() int {
	d.mu.Lock()
	removed := d.count
	if removed > 0 {
		var zero T
		mask := len(d.buf) - 1
		for i := 0; i < removed; i++ {
			idx := (d.head + i) & mask
			d.buf[idx] = zero
		}
		d.head = 0
		d.tail = 0
		d.count = 0
		d.size.Store(0)
	}
	d.mu.Unlock()
	return removed
}

// DrainAll removes and returns all items currently in the deque in FIFO order,
// clearing backing slots for GC.
func (d *Deque[T]) DrainAll() []T {
	d.mu.Lock()
	if d.count == 0 {
		d.mu.Unlock()
		return nil
	}
	items := make([]T, d.count)
	mask := len(d.buf) - 1
	var zero T
	for i := 0; i < d.count; i++ {
		idx := (d.head + i) & mask
		items[i] = d.buf[idx]
		d.buf[idx] = zero
	}
	d.head = 0
	d.tail = 0
	d.count = 0
	d.size.Store(0)
	d.mu.Unlock()
	return items
}

// Len returns a lock-free approximation of the current number of queued items.
func (d *Deque[T]) Len() int {
	return int(d.size.Load())
}

// Cap returns the current internal ring buffer capacity.
func (d *Deque[T]) Cap() int {
	d.mu.Lock()
	c := len(d.buf)
	d.mu.Unlock()
	return c
}

func (d *Deque[T]) grow(minCap int) {
	newCap := len(d.buf) * 2
	if newCap == 0 {
		newCap = defaultInitialDequeCap
	}
	for newCap < minCap {
		newCap *= 2
	}
	newBuf := make([]T, newCap)
	if d.count > 0 {
		if d.head < d.tail {
			copy(newBuf, d.buf[d.head:d.tail])
		} else {
			n := copy(newBuf, d.buf[d.head:])
			copy(newBuf[n:], d.buf[:d.tail])
		}
	}
	d.buf = newBuf
	d.head = 0
	d.tail = d.count
}

func nextPowerOfTwo(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}
