package pqueue

// Elem is something we manage in a priority queue.
// A zero-value Elem is valid and not in any queue (index == 0).
type Elem[T any] struct {
	Value    T     // The value of the item; arbitrary.
	Priority int64 // The priority of the item in the queue.
	// index is 1-based position in the heap; 0 means not in any queue.
	index int
}

// InQueue reports whether the element is currently stored in a PriorityQueue.
func (e *Elem[T]) InQueue() bool {
	return e.index > 0
}

type PriorityQueue[T any] struct {
	items  []*Elem[T]
	minCap int
}

func NewPriorityQueue[T any](capacity int) *PriorityQueue[T] {
	if capacity < 0 {
		capacity = 0
	}
	return &PriorityQueue[T]{
		items:  make([]*Elem[T], 0, capacity),
		minCap: capacity,
	}
}

func (pq *PriorityQueue[T]) Push(el *Elem[T]) {
	if el == nil {
		panic("elem is nil")
	}
	n := len(pq.items)
	el.index = n + 1
	pq.items = append(pq.items, el)
	pq.up(n)
}

func (pq *PriorityQueue[T]) Pop() *Elem[T] {
	n := len(pq.items)
	if n == 0 {
		panic("queue is nil")
	}
	el := pq.items[0]
	n--
	if n > 0 {
		last := pq.items[n]
		pq.items[0] = last
		last.index = 1
		pq.items[n] = nil
		pq.items = pq.items[:n]
		pq.down(0, n)
	} else {
		pq.items[0] = nil
		pq.items = pq.items[:0]
	}
	el.index = 0
	pq.maybeShrink()
	return el
}

func (pq *PriorityQueue[T]) Peek() *Elem[T] {
	if len(pq.items) == 0 {
		panic("queue is nil")
	}
	return pq.items[0]
}

// Update modifies the priority of an Item in the queue.
func (pq *PriorityQueue[T]) Update(el *Elem[T], priority int64) {
	if el == nil {
		panic("elem is nil")
	}
	i := el.index - 1
	if i < 0 {
		return
	}
	el.Priority = priority
	if !pq.down(i, len(pq.items)) {
		pq.up(i)
	}
}

func (pq *PriorityQueue[T]) Remove(el *Elem[T]) {
	if el == nil {
		panic("elem is nil")
	}
	i := el.index - 1
	if i < 0 {
		return
	}
	n := len(pq.items) - 1
	if i != n {
		last := pq.items[n]
		pq.items[i] = last
		last.index = i + 1
		pq.items[n] = nil
		pq.items = pq.items[:n]
		if !pq.down(i, n) {
			pq.up(i)
		}
	} else {
		pq.items[n] = nil
		pq.items = pq.items[:n]
	}
	el.index = 0
	pq.maybeShrink()
}

// Reset removes all elements from the queue and releases excess capacity.
func (pq *PriorityQueue[T]) Reset() {
	for i, el := range pq.items {
		if el != nil {
			el.index = 0
			pq.items[i] = nil
		}
	}
	if cap(pq.items) > max(pq.minCap*2, 256) {
		pq.items = make([]*Elem[T], 0, pq.minCap)
	} else {
		pq.items = pq.items[:0]
	}
}

func (pq *PriorityQueue[T]) maybeShrink() {
	c := cap(pq.items)
	threshold := max(pq.minCap, 64)
	if c > threshold && len(pq.items)*4 <= c {
		newCap := max(c/2, threshold)
		shrunk := make([]*Elem[T], len(pq.items), newCap)
		copy(shrunk, pq.items)
		pq.items = shrunk
	}
}

func (pq *PriorityQueue[T]) Len() int {
	return len(pq.items)
}

func (pq *PriorityQueue[T]) IsEmpty() bool {
	return len(pq.items) == 0
}

func (pq *PriorityQueue[T]) up(j int) {
	items := pq.items
	el := items[j]
	prio := el.Priority
	for j > 0 {
		i := (j - 1) >> 2
		parent := items[i]
		if prio >= parent.Priority {
			break
		}
		items[j] = parent
		parent.index = j + 1
		j = i
	}
	items[j] = el
	el.index = j + 1
}

func (pq *PriorityQueue[T]) down(i0, n int) bool {
	items := pq.items
	i := i0
	el := items[i]
	prio := el.Priority
	for {
		j := (i << 2) + 1
		if j >= n || j < 0 {
			break
		}
		best := j
		bestChild := items[j]
		bestPrio := bestChild.Priority
		end := j + 4
		if end > n {
			end = n
		}
		for k := j + 1; k < end; k++ {
			if c := items[k]; c.Priority < bestPrio {
				best = k
				bestChild = c
				bestPrio = c.Priority
			}
		}
		if prio <= bestPrio {
			break
		}
		items[i] = bestChild
		bestChild.index = i + 1
		i = best
	}
	if i != i0 {
		items[i] = el
		el.index = i + 1
		return true
	}
	return false
}
