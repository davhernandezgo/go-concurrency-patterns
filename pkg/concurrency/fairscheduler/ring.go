package fairscheduler

// ringQueue is a bounded circular ring buffer with O(1) push, pop, peek, and oldest-eviction.
type ringQueue[E any] struct {
	buf   []E
	head  int
	tail  int
	count int
	cap   int
}

func newRingQueue[E any](initialCap, maxCap int) ringQueue[E] {
	if initialCap <= 0 || initialCap > maxCap {
		initialCap = maxCap
	}
	return ringQueue[E]{
		buf: make([]E, initialCap),
		cap: maxCap,
	}
}

func (q *ringQueue[E]) len() int {
	return q.count
}

func (q *ringQueue[E]) isFull() bool {
	return q.count == q.cap
}

func (q *ringQueue[E]) grow() {
	newSize := len(q.buf) * 2
	if newSize == 0 {
		newSize = 8
	}
	if newSize > q.cap {
		newSize = q.cap
	}
	next := make([]E, newSize)
	for i := 0; i < q.count; i++ {
		next[i] = q.buf[(q.head+i)%len(q.buf)]
	}
	q.buf = next
	q.head = 0
	q.tail = q.count
}

func (q *ringQueue[E]) push(v E) {
	if q.count == len(q.buf) {
		q.grow()
	}
	q.buf[q.tail] = v
	q.tail = (q.tail + 1) % len(q.buf)
	q.count++
}

func (q *ringQueue[E]) peek() E {
	return q.buf[q.head]
}

func (q *ringQueue[E]) pop() E {
	var zero E
	v := q.buf[q.head]
	q.buf[q.head] = zero
	q.head = (q.head + 1) % len(q.buf)
	q.count--
	return v
}
