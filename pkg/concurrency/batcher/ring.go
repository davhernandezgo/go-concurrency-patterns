package batcher

// ringQueue is a dynamically-growing bounded circular buffer for pending batch entries.
// It avoids backing-array memory retention by zeroing popped slots for prompt GC.
type ringQueue[E any] struct {
	buf   []E
	head  int
	tail  int
	count int
	max   int
}

func newRingQueue[E any](initialCap, maxCap int) ringQueue[E] {
	if initialCap < 8 {
		initialCap = 8
	}
	if initialCap > maxCap {
		initialCap = maxCap
	}
	return ringQueue[E]{
		buf: make([]E, initialCap),
		max: maxCap,
	}
}

func (q *ringQueue[E]) len() int {
	return q.count
}

func (q *ringQueue[E]) push(v E) bool {
	if q.count >= q.max {
		return false
	}
	if q.count == len(q.buf) {
		q.grow()
	}
	q.buf[q.tail] = v
	q.tail = (q.tail + 1) % len(q.buf)
	q.count++
	return true
}

func (q *ringQueue[E]) peekFront() (E, bool) {
	if q.count == 0 {
		var zero E
		return zero, false
	}
	return q.buf[q.head], true
}

func (q *ringQueue[E]) popFront() (E, bool) {
	if q.count == 0 {
		var zero E
		return zero, false
	}
	v := q.buf[q.head]
	var zero E
	q.buf[q.head] = zero
	q.head = (q.head + 1) % len(q.buf)
	q.count--
	return v, true
}

func (q *ringQueue[E]) grow() {
	newCap := len(q.buf) * 2
	if newCap > q.max {
		newCap = q.max
	}
	next := make([]E, newCap)
	if q.head < q.tail {
		copy(next, q.buf[q.head:q.tail])
	} else if q.count > 0 {
		n := copy(next, q.buf[q.head:])
		copy(next[n:], q.buf[:q.tail])
	}
	q.buf = next
	q.head = 0
	q.tail = q.count
}
