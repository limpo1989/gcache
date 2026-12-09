package gcache

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestS3FIFOGet(t *testing.T) {
	size := 1000
	gc := buildTestCache[string, string](t, TypeS3Fifo, size)
	testSetCache(t, gc, size)
	testGetCache(t, gc, size)
}

func TestLoadingS3FIFOGet(t *testing.T) {
	size := 1000
	numbers := 1000
	testGetCache(t, buildTestLoadingCache[string, string](t, TypeS3Fifo, size, loader), numbers)
}

func TestS3FIFOLength(t *testing.T) {
	clk := NewFakeClock()
	gc := New[string, string](2).
		S3FIFO().
		Clock(clk).
		Expiration(10 * time.Millisecond).
		LoaderFunc(loader[string, string]).
		EvictedFunc(getSimpleEvictedFunc[string, string](t)).
		Build()
	_, _ = gc.Get(context.Background(), "test1")
	_, _ = gc.Get(context.Background(), "test2")
	_, _ = gc.Get(context.Background(), "test3")
	if l := gc.Len(); l != 2 {
		t.Errorf("Expected length is 2, not %v", l)
	}
	clk.Advance(11 * time.Millisecond)
	_, _ = gc.Get(context.Background(), "test4")
	gc.Compact()
	if l := gc.Len(); l != 1 {
		t.Errorf("Expected length is 1, not %v", l)
	}
}

func TestS3FIFOEvictItem(t *testing.T) {
	cacheSize := 10
	numbers := cacheSize + 1
	gc := buildTestLoadingCache[string, string](t, TypeS3Fifo, cacheSize, loader)

	for i := 0; i < numbers; i++ {
		_, err := gc.Get(context.Background(), fmt.Sprintf("Key-%d", i))
		if err != nil {
			t.Errorf("Unexpected error: %v", err)
		}
	}
}

func TestS3FIFOPurgeCache(t *testing.T) {
	cacheSize := 10
	purgeCount := 0
	gc := New[string, string](cacheSize).
		S3FIFO().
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
		t.Errorf("failed to purge everything: got %d, want %d", purgeCount, cacheSize)
	}
}

func TestS3FIFOGetIFPresent(t *testing.T) {
	testGetIFPresent(t, TypeS3Fifo)
}

func TestS3FIFOHas(t *testing.T) {
	clk := NewFakeClock()
	gc := buildTestLoadingCacheWithExpiration[string, string](t, TypeS3Fifo, 2, 10*time.Millisecond, clk)

	for i := 0; i < 10; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			_, _ = gc.Get(context.Background(), "test1")
			_, _ = gc.Get(context.Background(), "test2")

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

func TestS3FIFOPromotionAndGhostRescue(t *testing.T) {
	// size=10 => smallCap=1, mainCap=9.
	c := New[int, int](10).S3FIFO().Build().(*S3FIFOCache[int, int])
	ctx := context.Background()

	// Insert 10 items (all start in Small, pushed to fill cache).
	// Read key 0 so it gets freq=1 and is promoted to Main instead of evicted.
	_ = c.Set(0, 100)
	if _, err := c.Get(ctx, 0); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < 10; i++ {
		_ = c.Set(i, i*10)
	}
	// Cache is now full (10 items). Insert key 10 -> evicts from Small.
	// Key 0 had freq=1 so it must be promoted to Main (freq reset to 0) and survive!
	_ = c.Set(10, 1000)

	it0, ok := c.items[0]
	if !ok {
		t.Fatal("expected hit key 0 to be promoted to Main and survive eviction")
	}
	if it0.queueKind != s3QueueMain || it0.freq.Load() != 0 {
		t.Fatalf("expected key 0 in Main with freq=0, got queue=%d freq=%d", it0.queueKind, it0.freq.Load())
	}

	// Insert key 11 (without hitting key 1): key 1 (freq=0) is evicted from Small into Ghost.
	_ = c.Set(11, 1100)
	if c.Has(1) {
		t.Fatal("expected one-hit wonder key 1 to be evicted from Small")
	}

	// Re-inserting key 1 must hit Ghost and place key 1 directly into Main!
	_ = c.Set(1, 111)
	it1, ok := c.items[1]
	if !ok || it1.queueKind != s3QueueMain {
		t.Fatalf("expected ghost-rescued key 1 to be inserted directly into Main, ok=%v queue=%d", ok, it1.queueKind)
	}
}

func TestS3FIFOMainSecondChance(t *testing.T) {
	// size=4 => smallCap=1, mainCap=3.
	c := New[int, int](4).S3FIFO().Build().(*S3FIFOCache[int, int])
	ctx := context.Background()

	// Put keys 1,2,3 into Main by hitting them in Small.
	for i := 1; i <= 3; i++ {
		_ = c.Set(i, i)
		_, _ = c.Get(ctx, i) // freq=1 -> promotes when Small evicts
	}
	// Trigger promotion of 1,2,3 into Main and fill Small with 4.
	_ = c.Set(4, 4)
	_ = c.Set(5, 5)

	// Hit key 1 three times in Main so freq saturates at s3MaxFreq (3).
	for j := 0; j < 5; j++ {
		_, _ = c.Get(ctx, 1)
	}
	if it, ok := c.items[1]; !ok || it.freq.Load() != s3MaxFreq {
		t.Fatalf("expected key 1 freq saturated at %d, got ok=%v freq=%d", s3MaxFreq, ok, it.freq.Load())
	}

	// Evict several items from Main via ghost-rescued or promoted keys; key 1 must survive initial rounds
	// because its freq decrements 3 -> 2 -> 1 -> 0 before eviction.
	for k := 10; k < 14; k++ {
		_ = c.Set(k, k)
		_, _ = c.Get(ctx, k) // promote k into Main, forcing Main eviction
	}
	if !c.Has(1) {
		t.Fatal("expected hot key 1 (freq=3) to survive early Main eviction rounds via second chance")
	}
}

func TestS3FIFOScanResistanceVsLRU(t *testing.T) {
	const (
		cacheSize = 100
		hotSet    = 50
		scanSize  = 500
	)
	ctx := context.Background()

	s3 := New[int, int](cacheSize).S3FIFO().Build()
	lru := New[int, int](cacheSize).LRU().Build()

	// Warm up 50 hot keys (accessed multiple times so S3-FIFO promotes them to Main with high freq).
	for round := 0; round < 4; round++ {
		for i := 0; i < hotSet; i++ {
			if round == 0 {
				_ = s3.Set(i, i)
				_ = lru.Set(i, i)
			} else {
				_, _ = s3.Get(ctx, i)
				_, _ = lru.Get(ctx, i)
			}
		}
	}
	// Push hot items through Small into Main.
	for i := 1000; i < 1000+cacheSize; i++ {
		_ = s3.Set(i, i)
	}
	// Re-warm the hot set inside Main.
	for round := 0; round < 3; round++ {
		for i := 0; i < hotSet; i++ {
			if !s3.Has(i) {
				_ = s3.Set(i, i)
			}
			_, _ = s3.Get(ctx, i)
			_ = lru.Set(i, i)
			_, _ = lru.Get(ctx, i)
		}
	}

	// Simulate a one-hit sequential scan of 5x cache size.
	for i := 10000; i < 10000+scanSize; i++ {
		_ = s3.Set(i, i)
		_ = lru.Set(i, i)
	}

	s3Survived := 0
	lruSurvived := 0
	for i := 0; i < hotSet; i++ {
		if s3.Has(i) {
			s3Survived++
		}
		if lru.Has(i) {
			lruSurvived++
		}
	}

	if lruSurvived != 0 {
		t.Fatalf("expected LRU to lose all hot keys during 5x scan, got %d", lruSurvived)
	}
	if s3Survived < hotSet*8/10 {
		t.Fatalf("expected S3-FIFO to retain >=80%% of hot keys after scan, got %d/%d", s3Survived, hotSet)
	}
}

func TestS3FIFOGhostQueueWrapAndReinsert(t *testing.T) {
	var g s3GhostQueue
	g.init(0) // clamps to 1
	if len(g.ring) != 1 {
		t.Fatalf("expected min ring cap 1, got %d", len(g.ring))
	}

	g.init(3)
	g.push(10)
	g.push(10) // duplicate push is no-op
	g.push(20)
	g.push(30) // ring=[10, 20, 30]
	if !g.remove(10) {
		t.Fatal("expected 10 in ghost queue")
	}
	if g.remove(10) {
		t.Fatal("expected 10 already removed")
	}
	// Re-push 10 at newer slot; overwriting old slot 0 must NOT remove the newer 10!
	g.push(10) // overwrites slot 0 (old 10 already removed), puts 10 at slot 0
	g.push(40) // overwrites slot 1 (evicts 20)
	if g.remove(20) {
		t.Fatal("expected 20 to be evicted from ghost queue")
	}
	if !g.remove(10) {
		t.Fatal("expected re-inserted 10 to still be present in ghost queue")
	}
}

func TestS3FIFOAutoCleanupAndConcurrentRLockStress(t *testing.T) {
	var evicted atomic.Int32
	c := New[int, int](128).
		S3FIFO().
		ExactClock().
		AutoCleanup(5 * time.Millisecond).
		EvictedFunc(func(k, v int) { evicted.Add(1) }).
		Build()

	for i := 0; i < 80; i++ {
		_ = c.SetWithExpire(i, i, 15*time.Millisecond)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for evicted.Load() < 80 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if evicted.Load() != 80 || c.Len() != 0 {
		t.Fatalf("expected AutoCleanup to evict all 80 items, evicted=%d len=%d", evicted.Load(), c.Len())
	}

	// High-concurrency RLock Get + Set + GetMany + AutoCleanup stress under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < 300; i++ {
				k := (g*29 + i) % 100
				_ = c.SetWithExpire(k, i, time.Duration(2+i%8)*time.Millisecond)
				_, _ = c.Get(ctx, k)
				_ = c.GetMany([]int{k, (k + 1) % 100})
				if i%40 == 0 {
					c.Remove(k)
				}
			}
		}()
	}
	wg.Wait()
}
