package timingwheel

import (
	"sync"
)

// bucket represents a single slot in the timing wheel's circular buffer.
// It maintains a thread-safe, doubly-linked list of timers scheduled for
// this particular slot.
type bucket struct {
	mu    sync.Mutex
	head  *Timer
	tail  *Timer
	count int
}

// newBucket initializes an empty timing wheel bucket.
func newBucket() *bucket {
	return &bucket{}
}

// add appends a timer to the tail of the bucket in O(1) time.
func (b *bucket) add(t *Timer) {
	b.mu.Lock()
	defer b.mu.Unlock()

	t.bucket = b
	if b.tail == nil {
		b.head = t
		b.tail = t
		t.prev = nil
		t.next = nil
	} else {
		b.tail.next = t
		t.prev = b.tail
		t.next = nil
		b.tail = t
	}
	b.count++
}

// remove unlinks a timer from the bucket in O(1) time.
// Returns true if the timer was successfully found and removed from this bucket.
func (b *bucket) remove(t *Timer) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if t.bucket != b {
		return false
	}

	if t.prev != nil {
		t.prev.next = t.next
	} else {
		b.head = t.next
	}

	if t.next != nil {
		t.next.prev = t.prev
	} else {
		b.tail = t.prev
	}

	t.prev = nil
	t.next = nil
	t.bucket = nil
	b.count--
	return true
}

// flushExpired extracts all timers whose target tick has arrived (targetTick <= currentTick).
// Timers whose target tick is still in the future (multi-round timers sharing the same slot)
// remain in the bucket.
func (b *bucket) flushExpired(currentTick int64) []*Timer {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.head == nil {
		return nil
	}

	var expired []*Timer
	curr := b.head
	for curr != nil {
		next := curr.next
		if curr.targetTick <= currentTick {
			// Unlink curr
			if curr.prev != nil {
				curr.prev.next = curr.next
			} else {
				b.head = curr.next
			}

			if curr.next != nil {
				curr.next.prev = curr.prev
			} else {
				b.tail = curr.prev
			}

			curr.prev = nil
			curr.next = nil
			curr.bucket = nil
			b.count--

			expired = append(expired, curr)
		}
		curr = next
	}

	return expired
}

// drain extracts all timers regardless of targetTick, typically during wheel shutdown.
func (b *bucket) drain() []*Timer {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.head == nil {
		return nil
	}

	var all []*Timer
	curr := b.head
	for curr != nil {
		next := curr.next
		curr.prev = nil
		curr.next = nil
		curr.bucket = nil
		all = append(all, curr)
		curr = next
	}

	b.head = nil
	b.tail = nil
	b.count = 0
	return all
}

// len returns the current number of timers in this bucket.
func (b *bucket) len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.count
}
