package pqueue

import (
	"testing"
	"time"
)

func TestHeapQueueBasicOperations(t *testing.T) {
	pq := NewPriorityQueue[int](10)

	// Test Push and Len
	if pq.Len() != 0 {
		t.Errorf("Expected length 0, got %d", pq.Len())
	}

	items := []*Elem[int]{
		{Value: 1, Priority: 3},
		{Value: 2, Priority: 1},
		{Value: 3, Priority: 2},
	}

	for _, item := range items {
		pq.Push(item)
	}

	if pq.Len() != 3 {
		t.Errorf("Expected length 3 after push, got %d", pq.Len())
	}

	// Test Peek
	peeked := pq.Peek()
	if peeked.Value != 2 || peeked.Priority != 1 {
		t.Errorf("Peek expected {2 1}, got {%d %d}", peeked.Value, peeked.Priority)
	}

	// Test Pop order
	first := pq.Pop()
	if first.Value != 2 || first.Priority != 1 {
		t.Errorf("First pop expected {2 1}, got {%d %d}", first.Value, first.Priority)
	}

	second := pq.Pop()
	if second.Value != 3 || second.Priority != 2 {
		t.Errorf("Second pop expected {3 2}, got {%d %d}", second.Value, second.Priority)
	}

	third := pq.Pop()
	if third.Value != 1 || third.Priority != 3 {
		t.Errorf("Third pop expected {1 3}, got {%d %d}", third.Value, third.Priority)
	}

	if pq.Len() != 0 {
		t.Errorf("Expected length 0 after pops, got %d", pq.Len())
	}
}

func TestHeapQueueUpdate(t *testing.T) {
	pq := NewPriorityQueue[string](5)

	items := []*Elem[string]{
		{Value: "a", Priority: 10},
		{Value: "b", Priority: 20},
		{Value: "c", Priority: 30},
	}

	for _, item := range items {
		pq.Push(item)
	}

	// Update priority of "b" to be the highest
	item := items[1]
	pq.Update(item, 5)

	// Now "b" should be at the top
	peeked := pq.Peek()
	if peeked.Value != "b" || peeked.Priority != 5 {
		t.Errorf("After update, peek expected {b 5}, got {%s %d}", peeked.Value, peeked.Priority)
	}

	// Pop should return "b" first
	first := pq.Pop()
	if first.Value != "b" {
		t.Errorf("After update, first pop expected b, got %s", first.Value)
	}
}

func TestHeapQueueRemove(t *testing.T) {
	pq := NewPriorityQueue[float64](5)

	items := []*Elem[float64]{
		{Value: 1.1, Priority: 100},
		{Value: 2.2, Priority: 200},
		{Value: 3.3, Priority: 300},
	}

	for _, item := range items {
		pq.Push(item)
	}

	// Remove the middle item
	itemToRemove := items[1]
	pq.Remove(itemToRemove)

	if pq.Len() != 2 {
		t.Errorf("After remove, expected length 2, got %d", pq.Len())
	}

	// Check remaining items
	first := pq.Pop()
	if first.Value != 1.1 {
		t.Errorf("After remove, first pop expected 1.1, got %f", first.Value)
	}

	second := pq.Pop()
	if second.Value != 3.3 {
		t.Errorf("After remove, second pop expected 3.3, got %f", second.Value)
	}
}

func TestHeapQueueEmpty(t *testing.T) {
	pq := NewPriorityQueue[int](0)

	t.Run("peek_empty", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Error("Peek on empty queue should panic")
			}
		}()
		pq.Peek()
	})

	t.Run("pop_empty", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Error("Pop on empty queue should panic")
			}
		}()
		pq.Pop()
	})
}

func TestHeapQueueWithTimePriority(t *testing.T) {
	pq := NewPriorityQueue[string](10)

	now := time.Now().UnixNano()
	items := []*Elem[string]{
		{Value: "later", Priority: now + 1000},
		{Value: "now", Priority: now},
		{Value: "earlier", Priority: now - 1000},
	}

	for _, item := range items {
		pq.Push(item)
	}

	// Items should come out in order: earlier, now, later
	first := pq.Pop()
	if first.Value != "earlier" {
		t.Errorf("Expected 'earlier', got '%s'", first.Value)
	}

	second := pq.Pop()
	if second.Value != "now" {
		t.Errorf("Expected 'now', got '%s'", second.Value)
	}

	third := pq.Pop()
	if third.Value != "later" {
		t.Errorf("Expected 'later', got '%s'", third.Value)
	}
}

func TestHeapQueueInitialCapacity(t *testing.T) {
	capacity := 100
	pq := NewPriorityQueue[int](capacity)

	// Check initial capacity
	if cap(pq.items) != capacity {
		t.Errorf("Expected initial capacity %d, got %d", capacity, cap(pq.items))
	}

	// Push more than initial capacity
	for i := 0; i < capacity*2; i++ {
		pq.Push(&Elem[int]{Value: i, Priority: int64(i)})
	}

	if pq.Len() != capacity*2 {
		t.Errorf("Expected length %d after pushing, got %d", capacity*2, pq.Len())
	}
}

func TestHeapQueueResetAndNegativeCapacity(t *testing.T) {
	pq := NewPriorityQueue[int](-5)
	if !pq.IsEmpty() {
		t.Fatalf("expected empty queue")
	}

	e1 := &Elem[int]{Value: 1, Priority: 20}
	e2 := &Elem[int]{Value: 2, Priority: 10}
	pq.Push(e1)
	pq.Push(e2)
	pq.Update(e1, 5)
	if pq.Peek().Value != 1 {
		t.Fatalf("expected value 1 after update, got %d", pq.Peek().Value)
	}

	pq.Reset()
	if !pq.IsEmpty() || pq.Len() != 0 {
		t.Fatalf("expected empty queue after Reset, got len=%d", pq.Len())
	}
	if e1.InQueue() || e2.InQueue() {
		t.Fatalf("expected elements not in queue after Reset")
	}

	pq.Push(&Elem[int]{Value: 3, Priority: 1})
	if pq.Pop().Value != 3 {
		t.Fatalf("expected queue to be reusable after Reset")
	}
}

func TestHeapQueue4AryOrderingStress(t *testing.T) {
	const n = 200
	pq := NewPriorityQueue[int](n)
	elems := make([]*Elem[int], n)
	for i := 0; i < n; i++ {
		// Pseudo-shuffled priorities
		prio := int64((i*73 + 19) % n)
		elems[i] = &Elem[int]{Value: i, Priority: prio}
		pq.Push(elems[i])
	}
	// Update half of them
	for i := 0; i < n; i += 2 {
		pq.Update(elems[i], int64((i*37+11)%(n*2)))
	}
	// Remove every 5th element
	removed := 0
	for i := 0; i < n; i += 5 {
		pq.Remove(elems[i])
		removed++
	}
	if pq.Len() != n-removed {
		t.Fatalf("expected len %d, got %d", n-removed, pq.Len())
	}
	// Verify strictly non-decreasing pop order
	var prev int64 = -1
	for !pq.IsEmpty() {
		el := pq.Pop()
		if el.Priority < prev {
			t.Fatalf("heap order violated: %d < %d", el.Priority, prev)
		}
		prev = el.Priority
	}
}

func TestHeapQueueEdgeCases(t *testing.T) {
	pq := NewPriorityQueue[int](4)

	// Nil element panics on Push/Update/Remove.
	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"push_nil", func() { pq.Push(nil) }},
		{"update_nil", func() { pq.Update(nil, 1) }},
		{"remove_nil", func() { pq.Remove(nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("expected panic for %s", tc.name)
				}
			}()
			tc.fn()
		})
	}

	// Update/Remove on an element not in the queue must be safe no-ops.
	orphan := &Elem[int]{Value: 99, Priority: 50}
	pq.Update(orphan, 10)
	pq.Remove(orphan)
	if pq.Len() != 0 {
		t.Fatalf("expected empty queue, got %d", pq.Len())
	}

	// Removing the last (and only) element in the heap.
	e1 := &Elem[int]{Value: 1, Priority: 10}
	e2 := &Elem[int]{Value: 2, Priority: 20}
	pq.Push(e1)
	pq.Push(e2)
	pq.Remove(e2) // last element (i == n)
	if pq.Len() != 1 || e2.InQueue() {
		t.Fatalf("expected len 1 and e2 not in queue, got len=%d inQueue=%v", pq.Len(), e2.InQueue())
	}
	pq.Remove(e1) // only remaining element
	if !pq.IsEmpty() || e1.InQueue() {
		t.Fatalf("expected empty queue after removing last element")
	}

	// Verify backing slice shrinks after large spike on Pop and Reset.
	pq2 := NewPriorityQueue[int](8)
	for i := 0; i < 512; i++ {
		pq2.Push(&Elem[int]{Value: i, Priority: int64(i)})
	}
	peakCap := cap(pq2.items)
	for pq2.Len() > 16 {
		pq2.Pop()
	}
	if cap(pq2.items) >= peakCap {
		t.Fatalf("expected Pop to shrink backing slice below peak %d, got %d", peakCap, cap(pq2.items))
	}

	for i := 0; i < 512; i++ {
		pq2.Push(&Elem[int]{Value: i, Priority: int64(i)})
	}
	pq2.Reset()
	if cap(pq2.items) != 8 {
		t.Fatalf("expected Reset to shrink capacity back to minCap=8, got %d", cap(pq2.items))
	}
}
