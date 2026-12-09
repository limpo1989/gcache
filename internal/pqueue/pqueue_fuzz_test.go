package pqueue

import "testing"

func assertHeapInvariants[T any](t testing.TB, pq *PriorityQueue[T]) {
	t.Helper()
	n := len(pq.items)
	for i := 0; i < n; i++ {
		el := pq.items[i]
		if el == nil {
			t.Fatalf("nil elem at index %d", i)
		}
		if el.index != i+1 {
			t.Fatalf("elem at %d has index=%d, want %d", i, el.index, i+1)
		}
		if i > 0 {
			parent := (i - 1) >> 2
			if pq.items[parent].Priority > el.Priority {
				t.Fatalf("4-ary heap order violated: parent[%d]=%d > child[%d]=%d",
					parent, pq.items[parent].Priority, i, el.Priority)
			}
		}
	}
}

func FuzzPriorityQueue(f *testing.F) {
	f.Add([]byte{0, 10, 0, 5, 0, 20, 0, 1, 2, 1, 3, 0, 1, 0, 4, 0})
	f.Add([]byte{0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 2, 3, 1, 0, 3, 2})

	f.Fuzz(func(t *testing.T, ops []byte) {
		pq := NewPriorityQueue[int](4)
		pool := make([]*Elem[int], 32)
		for i := range pool {
			pool[i] = &Elem[int]{Value: i}
		}

		for i := 0; i+1 < len(ops); i += 2 {
			op := ops[i] % 5
			arg := int(ops[i+1])
			el := pool[arg%len(pool)]

			switch op {
			case 0: // Push (or Update if already in queue)
				prio := int64(arg*17 - 100)
				if el.InQueue() {
					pq.Update(el, prio)
				} else {
					el.Priority = prio
					pq.Push(el)
				}
			case 1: // Pop
				if !pq.IsEmpty() {
					top := pq.Peek()
					popped := pq.Pop()
					if top != popped || popped.InQueue() {
						t.Fatalf("Pop mismatch or element still marked InQueue")
					}
				}
			case 2: // Update
				pq.Update(el, int64(arg*31-200))
			case 3: // Remove
				pq.Remove(el)
				if el.InQueue() {
					t.Fatalf("removed element still marked InQueue")
				}
			case 4: // Reset
				pq.Reset()
				for _, e := range pool {
					if e.InQueue() {
						t.Fatalf("element still InQueue after Reset")
					}
				}
			}

			assertHeapInvariants(t, pq)
		}

		// Drain remaining elements and verify monotonic non-decreasing order.
		var prev int64
		first := true
		for !pq.IsEmpty() {
			el := pq.Pop()
			if !first && el.Priority < prev {
				t.Fatalf("drain order violated: %d < %d", el.Priority, prev)
			}
			prev = el.Priority
			first = false
			assertHeapInvariants(t, pq)
		}
	})
}
