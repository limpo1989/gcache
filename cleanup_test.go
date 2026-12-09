package gcache

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"
)

func TestAutoCleanupDisabledByDefault(t *testing.T) {
	c := New[int, int](16).LRU().ExactClock().Expiration(10 * time.Millisecond).Build().(*LRUCache[int, int])
	if c.cleaner != nil {
		t.Fatal("expected AutoCleanup to be disabled by default")
	}
	_ = c.Set(1, 100)
	time.Sleep(30 * time.Millisecond)
	if c.Len() != 1 {
		t.Fatalf("expected expired item to remain until Compact/access when AutoCleanup is disabled, len=%d", c.Len())
	}
	if n := c.Compact(); n != 1 {
		t.Fatalf("expected Compact to remove 1 item, got %d", n)
	}
}

func TestAutoCleanupIdleMultiBatchAndEarlierReschedule(t *testing.T) {
	builders := []struct {
		name string
		make func(evicted *atomic.Int32) Cache[int, int]
	}{
		{
			"simple",
			func(ev *atomic.Int32) Cache[int, int] {
				return New[int, int](256).Simple().ExactClock().AutoCleanup(5 * time.Millisecond).
					EvictedFunc(func(k, v int) { ev.Add(1) }).Build()
			},
		},
		{
			"lru",
			func(ev *atomic.Int32) Cache[int, int] {
				return New[int, int](256).LRU().ExactClock().AutoCleanup(5 * time.Millisecond).
					EvictedFunc(func(k, v int) { ev.Add(1) }).Build()
			},
		},
		{
			"lfu",
			func(ev *atomic.Int32) Cache[int, int] {
				return New[int, int](256).LFU().ExactClock().AutoCleanup(5 * time.Millisecond).
					EvictedFunc(func(k, v int) { ev.Add(1) }).Build()
			},
		},
		{
			"arc",
			func(ev *atomic.Int32) Cache[int, int] {
				return New[int, int](256).ARC().ExactClock().AutoCleanup(5 * time.Millisecond).
					EvictedFunc(func(k, v int) { ev.Add(1) }).Build()
			},
		},
		{
			"sharded_lru",
			func(ev *atomic.Int32) Cache[int, int] {
				return New[int, int](512).LRU().Shard(4).ExactClock().AutoCleanup(5 * time.Millisecond).
					EvictedFunc(func(k, v int) { ev.Add(1) }).Build()
			},
		},
	}

	for _, tc := range builders {
		t.Run(tc.name, func(t *testing.T) {
			var evicted atomic.Int32
			c := tc.make(&evicted)

			// Insert 150 short-lived items (> 2 batches of 64) + 10 long-lived items.
			for i := 0; i < 150; i++ {
				_ = c.SetWithExpire(i, i, 20*time.Millisecond)
			}
			for i := 1000; i < 1010; i++ {
				_ = c.SetWithExpire(i, i, 10*time.Second)
			}

			// Idle wait: no Get/Set/Compact calls — AutoCleanup must evict all 150 items.
			deadline := time.Now().Add(500 * time.Millisecond)
			for evicted.Load() < 150 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if got := evicted.Load(); got != 150 {
				t.Fatalf("expected 150 idle evictions, got %d (len=%d)", got, c.Len())
			}
			if c.Len() != 10 {
				t.Fatalf("expected 10 long-lived items remaining, got %d", c.Len())
			}

			// Now insert a much earlier-expiring key while the 10s timer is armed:
			// timer must reschedule earlier and evict it promptly.
			_ = c.SetWithExpire(2000, 2000, 15*time.Millisecond)
			deadline = time.Now().Add(300 * time.Millisecond)
			for evicted.Load() < 151 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if got := evicted.Load(); got != 151 {
				t.Fatalf("expected earlier-expiring key to reschedule timer and evict, evicted=%d", got)
			}

			// Clear should cancel pending timer and leave cache empty.
			c.Clear()
			if c.Len() != 0 {
				t.Fatalf("expected empty cache after Clear, len=%d", c.Len())
			}
		})
	}
}

func TestAutoCleanupGCNoLeak(t *testing.T) {
	var wp weak.Pointer[LRUCache[int, int]]
	var st *cleanupState

	func() {
		c := New[int, int](16).LRU().AutoCleanup(10 * time.Millisecond).Build().(*LRUCache[int, int])
		_ = c.SetWithExpire(1, 42, time.Hour) // arms a 1-hour timer
		st = c.cleaner
		if st.scheduledAt.Load() == 0 {
			t.Fatal("expected timer to be scheduled")
		}
		wp = weak.Make(c)
	}()

	// Trigger GC until the unreachable cache is collected and AddCleanup stops its timer.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if wp.Value() == nil {
			st.mu.Lock()
			stopped := st.stopped && st.timer == nil
			st.mu.Unlock()
			if stopped {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	t.Fatalf("cache was not GC'd or timer not stopped: wpAlive=%v stopped=%v timerNil=%v",
		wp.Value() != nil, st.stopped, st.timer == nil)
}

func TestAutoCleanupConcurrentStress(t *testing.T) {
	caches := []Cache[int, int]{
		New[int, int](128).LRU().ExactClock().AutoCleanup(2 * time.Millisecond).Build(),
		New[int, int](256).Simple().Shard(4).ExactClock().AutoCleanup(2 * time.Millisecond).Build(),
	}

	for _, c := range caches {
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			g := g
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx := context.Background()
				for i := 0; i < 300; i++ {
					k := (g*31 + i) % 100
					_ = c.SetWithExpire(k, i, time.Duration(1+i%10)*time.Millisecond)
					_, _ = c.Get(ctx, k)
					if i%50 == 0 {
						c.Remove(k)
					}
					if i%120 == 0 {
						c.Clear()
					}
				}
			}()
		}
		wg.Wait()
	}
}

func TestAutoCleanupStateMachineEdges(t *testing.T) {
	st := &cleanupState{}
	now := time.Now().UnixNano()
	called := 0
	cb := func(gen uint64) { called++ }

	// Schedule at +1s, then trying to schedule a LATER time (+2s) must not override.
	st.schedule(now+int64(time.Second), now, 10*time.Millisecond, cb)
	firstSched := st.scheduledAt.Load()
	st.schedule(now+int64(2*time.Second), now, 10*time.Millisecond, cb)
	if st.scheduledAt.Load() != firstSched {
		t.Fatalf("later deadline should not override earlier timer: got %d, want %d", st.scheduledAt.Load(), firstSched)
	}

	// Stale generation must be rejected by beginRun.
	if st.beginRun(99999) {
		t.Fatal("expected stale generation to be rejected by beginRun")
	}

	// While running, schedule is a no-op until finishRun.
	curGen := st.gen
	if !st.beginRun(curGen) {
		t.Fatal("expected current generation to succeed in beginRun")
	}
	st.schedule(now+int64(20*time.Millisecond), now, 10*time.Millisecond, cb)
	if st.scheduledAt.Load() != -1 {
		t.Fatalf("expected scheduledAt to remain -1 while running, got %d", st.scheduledAt.Load())
	}

	// Stop prevents future scheduling.
	st.finishRun(0, now, 10*time.Millisecond, cb)
	st.stop()
	st.schedule(now+int64(20*time.Millisecond), now, 10*time.Millisecond, cb)
	if st.scheduledAt.Load() != 0 {
		t.Fatalf("expected stopped state not to schedule timer, got %d", st.scheduledAt.Load())
	}
}

func TestAutoCleanupWithDefaultCoarseClock(t *testing.T) {
	var evicted atomic.Int32
	c := New[int, int](32).
		LRU().
		AutoCleanup(10 * time.Millisecond).
		EvictedFunc(func(k, v int) { evicted.Add(1) }).
		Build()

	for i := 0; i < 10; i++ {
		_ = c.SetWithExpire(i, i, 20*time.Millisecond)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for evicted.Load() < 10 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if evicted.Load() != 10 || c.Len() != 0 {
		t.Fatalf("expected 10 evictions under default coarse clock, got evicted=%d len=%d", evicted.Load(), c.Len())
	}
}
