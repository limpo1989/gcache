package gcache

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestARCGet(t *testing.T) {
	size := 1000
	gc := buildTestCache[string, string](t, TypeArc, size)
	testSetCache(t, gc, size)
	testGetCache(t, gc, size)
}

func TestLoadingARCGet(t *testing.T) {
	size := 1000
	numbers := 1000
	testGetCache(t, buildTestLoadingCache[string, string](t, TypeArc, size, loader), numbers)
}

func TestARCLength(t *testing.T) {
	clk := NewFakeClock()
	gc := New[string, string](2).
		ARC().
		Clock(clk).
		Expiration(10 * time.Millisecond).
		LoaderFunc(loader[string, string]).
		EvictedFunc(getSimpleEvictedFunc[string, string](t)).
		Build()
	gc.Get(context.Background(), "test1")
	gc.Get(context.Background(), "test2")
	gc.Get(context.Background(), "test3")
	length := gc.Len()
	expectedLength := 2
	if length != expectedLength {
		t.Errorf("Expected length is %v, not %v", expectedLength, length)
	}
	clk.Advance(11 * time.Millisecond)
	gc.Get(context.Background(), "test4")
	gc.Compact()
	length = gc.Len()
	expectedLength = 1
	if length != expectedLength {
		t.Errorf("Expected length is %v, not %v", expectedLength, length)
	}
}

func TestARCEvictItem(t *testing.T) {
	cacheSize := 10
	numbers := cacheSize + 1
	gc := buildTestLoadingCache[string, string](t, TypeArc, cacheSize, loader)

	for i := 0; i < numbers; i++ {
		_, err := gc.Get(context.Background(), fmt.Sprintf("Key-%d", i))
		if err != nil {
			t.Errorf("Unexpected error: %v", err)
		}
	}
}

func TestARCPurgeCache(t *testing.T) {
	cacheSize := 10
	purgeCount := 0
	gc := New[string, string](cacheSize).
		ARC().
		LoaderFunc(loader[string, string]).
		PurgeVisitorFunc(func(k string, v string) {
			purgeCount++
		}).
		Build()

	for i := 0; i < cacheSize; i++ {
		_, err := gc.Get(context.Background(), fmt.Sprintf("Key-%d", i))
		if err != nil {
			t.Errorf("Unexpected error: %v", err)
		}
	}

	gc.Clear()

	if purgeCount != cacheSize {
		t.Errorf("failed to purge everything")
	}
}

func TestARCGetIFPresent(t *testing.T) {
	testGetIFPresent(t, TypeArc)
}

func TestARCHas(t *testing.T) {
	clk := NewFakeClock()
	gc := buildTestLoadingCacheWithExpiration[string, string](t, TypeArc, 2, 10*time.Millisecond, clk)

	for i := 0; i < 10; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			gc.Get(context.Background(), "test1")
			gc.Get(context.Background(), "test2")

			if gc.Has("test0") {
				t.Fatal("should not have test0")
			}
			if !gc.Has("test1") {
				t.Fatal("should have test1")
			}
			if !gc.Has("test2") {
				t.Fatal("should have test2")
			}

			clk.Advance(11 * time.Millisecond)

			if gc.Has("test0") {
				t.Fatal("should not have test0")
			}
			if gc.Has("test1") {
				t.Fatal("should not have test1")
			}
			if gc.Has("test2") {
				t.Fatal("should not have test2")
			}
		})
	}
}

func TestARCEdgePaths(t *testing.T) {
	clk := NewFakeClock()
	c := New[int, int](3).ARC().Clock(clk).Build().(*ARC[int, int])
	ctx := context.Background()

	// Insert 3 keys into t1, promote all 3 into t2 so t2 = [3, 2, 1].
	for i := 1; i <= 3; i++ {
		_ = c.Set(i, i*10)
		if _, err := c.Get(ctx, i); err != nil {
			t.Fatal(err)
		}
	}
	// Hit middle (2) and tail (1) in t2 to exercise arcItemList.moveToFront.
	if v, err := c.Get(ctx, 2); err != nil || v != 20 {
		t.Fatalf("expected 20, got %d (%v)", v, err)
	}
	if v, err := c.Get(ctx, 1); err != nil || v != 10 {
		t.Fatalf("expected 10, got %d (%v)", v, err)
	}

	// Evict from t2 (t1 is empty) -> pushes evicted key (3) into b2;
	// then re-inserting 3 triggers b2 hit and decreases part.
	_ = c.Set(4, 40) // evicts 3 from t2 -> b2=[3], t1=[4], t2=[1,2]
	if !c.b2.Has(3) {
		t.Fatal("expected key 3 in b2 after eviction from t2")
	}
	_ = c.Set(3, 30) // b2 hit -> moves 3 to t2

	// Exercise GetAndRemove on t2 item and expired t2 item.
	_ = c.SetWithExpire(1, 11, 5*time.Second) // already in t2
	if v, err := c.GetAndRemove(1); err != nil || v != 11 {
		t.Fatalf("expected GetAndRemove(1) = (11, nil), got (%d, %v)", v, err)
	}

	_ = c.SetWithExpire(2, 22, 2*time.Second) // in t2
	clk.Advance(3 * time.Second)
	if _, err := c.GetAndRemove(2); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound for expired t2 GetAndRemove, got %v", err)
	}

	// Exercise SetIfAbsent on expired t2 item and GetMany on expired t2 item.
	c.Clear()
	_ = c.SetWithExpire(10, 100, 2*time.Second)
	_, _ = c.Get(ctx, 10) // promote 10 to t2
	_ = c.SetWithExpire(20, 200, 2*time.Second)
	_, _ = c.Get(ctx, 20) // promote 20 to t2
	clk.Advance(3 * time.Second)
	if !c.SetIfAbsent(10, 101) {
		t.Fatal("expected SetIfAbsent to replace expired t2 item")
	}
	if got := c.GetMany([]int{20}); len(got) != 0 {
		t.Fatalf("expected GetMany to skip expired t2 item, got %v", got)
	}

	// Exercise arcGhostList.PushFront deduplication (moving existing ghost node to front).
	var gl arcGhostList[int]
	gl.init()
	gl.PushFront(1)
	gl.PushFront(2)
	gl.PushFront(3) // head=3, mid=2, tail=1
	gl.PushFront(3) // already head (no-op)
	gl.PushFront(2) // move middle to front -> [2, 3, 1]
	gl.PushFront(1) // move tail to front -> [1, 2, 3]
	if tail := gl.RemoveTail(); tail != 3 {
		t.Fatalf("expected tail 3 after moveToFront promotions, got %d", tail)
	}
}
