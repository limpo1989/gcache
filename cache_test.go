package gcache

import (
	"context"
	"errors"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"
)

func TestLoaderFunc(t *testing.T) {
	size := 2
	var testCaches = []*CacheBuilder[int, int64]{
		New[int, int64](size).Simple(),
		New[int, int64](size).LRU(),
		New[int, int64](size).LFU(),
		New[int, int64](size).ARC(),
	}
	for _, builder := range testCaches {
		var testCounter int64
		counter := 1000
		cache := builder.
			LoaderFunc(func(ctx context.Context, key int) (int64, error) {
				time.Sleep(10 * time.Millisecond)
				return atomic.AddInt64(&testCounter, 1), nil
			}).
			EvictedFunc(func(key int, value int64) {
				panic(key)
			}).Build()

		var wg sync.WaitGroup
		for i := 0; i < counter; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := cache.Get(context.Background(), 0)
				if err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()

		if testCounter != 1 {
			t.Errorf("testCounter != %v", testCounter)
		}
	}
}

func TestLoaderExpireFuncWithoutExpire(t *testing.T) {
	size := 2
	var testCaches = []*CacheBuilder[int, int64]{
		New[int, int64](size).Simple(),
		New[int, int64](size).LRU(),
		New[int, int64](size).LFU(),
		New[int, int64](size).ARC(),
	}
	for _, builder := range testCaches {
		var testCounter int64
		counter := 1000
		cache := builder.
			LoaderExpireFunc(func(ctx context.Context, key int) (int64, time.Duration, error) {
				return atomic.AddInt64(&testCounter, 1), 0, nil
			}).
			EvictedFunc(func(key int, value int64) {
				panic(key)
			}).Build()

		var wg sync.WaitGroup
		for i := 0; i < counter; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := cache.Get(context.Background(), 0)
				if err != nil {
					t.Error(err)
				}
			}()
		}

		wg.Wait()

		if testCounter != 1 {
			t.Errorf("testCounter != %v", testCounter)
		}
	}
}

func TestLoaderExpireFuncWithExpire(t *testing.T) {
	size := 2
	var testCaches = []*CacheBuilder[int, int64]{
		New[int, int64](size).Simple(),
		New[int, int64](size).LRU(),
		New[int, int64](size).LFU(),
		New[int, int64](size).ARC(),
	}
	for _, builder := range testCaches {
		var testCounter int64
		counter := 1000
		expire := 200 * time.Millisecond
		cache := builder.
			LoaderExpireFunc(func(ctx context.Context, key int) (int64, time.Duration, error) {
				return atomic.AddInt64(&testCounter, 1), expire, nil
			}).
			Build()

		var wg sync.WaitGroup
		for i := 0; i < counter; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := cache.Get(context.Background(), 0)
				if err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		time.Sleep(expire + 25*time.Millisecond) // Waiting for key expiration
		for i := 0; i < counter; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := cache.Get(context.Background(), 0)
				if err != nil {
					t.Error(err)
				}
			}()
		}

		wg.Wait()

		if testCounter != 2 {
			t.Errorf("testCounter != %v", testCounter)
		}
	}
}

func TestLoaderPurgeVisitorFunc(t *testing.T) {
	size := 7
	tests := []struct {
		name         string
		cacheBuilder *CacheBuilder[int, int64]
	}{
		{
			name:         "simple",
			cacheBuilder: New[int, int64](size).Simple(),
		},
		{
			name:         "lru",
			cacheBuilder: New[int, int64](size).LRU(),
		},
		{
			name:         "lfu",
			cacheBuilder: New[int, int64](size).LFU(),
		},
		{
			name:         "arc",
			cacheBuilder: New[int, int64](size).ARC(),
		},
	}

	for _, test := range tests {
		var purgeCounter, evictCounter, loaderCounter int64
		counter := 1000
		cache := test.cacheBuilder.
			LoaderFunc(func(ctx context.Context, key int) (int64, error) {
				return atomic.AddInt64(&loaderCounter, 1), nil
			}).
			EvictedFunc(func(key int, value int64) {
				atomic.AddInt64(&evictCounter, 1)
			}).
			PurgeVisitorFunc(func(k int, v int64) {
				atomic.AddInt64(&purgeCounter, 1)
			}).
			Build()

		var wg sync.WaitGroup
		for i := 0; i < counter; i++ {
			i := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := cache.Get(context.Background(), i)
				if err != nil {
					t.Error(err)
				}
			}()
		}

		wg.Wait()

		if loaderCounter != int64(counter) {
			t.Errorf("%s: loaderCounter != %v", test.name, loaderCounter)
		}

		cache.Clear()

		if evictCounter+purgeCounter != loaderCounter {
			t.Logf("%s: evictCounter: %d", test.name, evictCounter)
			t.Logf("%s: purgeCounter: %d", test.name, purgeCounter)
			t.Logf("%s: loaderCounter: %d", test.name, loaderCounter)
			t.Errorf("%s: load != evict+purge", test.name)
		}
	}
}

func TestDeserializeFunc(t *testing.T) {
	var cases = []struct {
		tp string
	}{
		{TypeSimple},
		{TypeLru},
		{TypeLfu},
		{TypeArc},
	}

	for _, cs := range cases {
		key1, value1 := "key1", "value1"
		key2, value2 := "key2", "value2"
		cc := New[string, string](32).
			EvictType(cs.tp).
			LoaderFunc(func(ctx context.Context, k string) (string, error) {
				return value1, nil
			}).
			Build()
		v, err := cc.Get(context.Background(), key1)
		if err != nil {
			t.Fatal(err)
		}
		if v != value1 {
			t.Errorf("%v != %v", v, value1)
		}
		v, err = cc.Get(context.Background(), key1)
		if err != nil {
			t.Fatal(err)
		}
		if v != value1 {
			t.Errorf("%v != %v", v, value1)
		}
		if err := cc.Set(key2, value2); err != nil {
			t.Error(err)
		}
		v, err = cc.Get(context.Background(), key2)
		if err != nil {
			t.Error(err)
		}
		if v != value2 {
			t.Errorf("%v != %v", v, value2)
		}
	}
}

func TestExpiredItems(t *testing.T) {
	var tps = []string{
		TypeSimple,
		TypeLru,
		TypeLfu,
		TypeArc,
	}
	for _, tp := range tps {
		t.Run(tp, func(t *testing.T) {
			testExpiredItems(t, tp)
		})
	}
}

func TestTouchItems(t *testing.T) {
	var tps = []string{
		TypeSimple,
		TypeLru,
		TypeLfu,
		TypeArc,
	}
	for _, tp := range tps {
		t.Run(tp, func(t *testing.T) {
			testTouchItems(t, tp)
		})
	}
}

func TestSlowLoaderFunc(t *testing.T) {
	size := 2000
	var testCaches = []*CacheBuilder[int, int64]{
		New[int, int64](size).Simple(),
		New[int, int64](size).LRU(),
		New[int, int64](size).LFU(),
		New[int, int64](size).ARC(),
	}
	for _, builder := range testCaches {
		var startTime = time.Now()
		counter := 1000
		cache := builder.
			LoaderFunc(func(ctx context.Context, key int) (int64, error) {
				time.Sleep(10 * time.Millisecond)
				return int64(key), nil
			}).Build()

		var wg sync.WaitGroup
		for i := 0; i < counter; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := cache.Get(context.Background(), i)
				if err != nil {
					t.Error(err)
				}
			}()
		}

		wg.Wait()
		t.Logf("load all items cost %v", time.Since(startTime))
	}
}

func TestShardIndependentLocksAndStats(t *testing.T) {
	tps := []string{TypeSimple, TypeLru, TypeLfu, TypeArc}
	for _, tp := range tps {
		t.Run(tp, func(t *testing.T) {
			c := New[int, int](128).EvictType(tp).Shard(8).Build()
			sc, ok := c.(*shardCache[int, int])
			if !ok {
				t.Fatalf("expected *shardCache, got %T", c)
			}

			// Verify each shard has its own mutex instance.
			seenMu := make(map[any]bool)
			for i, shard := range sc.caches {
				var mu any
				switch s := shard.(type) {
				case *SimpleCache[int, int]:
					mu = &s.mu
				case *LRUCache[int, int]:
					mu = &s.mu
				case *LFUCache[int, int]:
					mu = &s.mu
				case *ARC[int, int]:
					mu = &s.mu
				}
				if seenMu[mu] {
					t.Fatalf("shard %d shares mutex with another shard", i)
				}
				seenMu[mu] = true
			}

			// Concurrent read/write/remove/stats stress under -race.
			var wg sync.WaitGroup
			for g := 0; g < 16; g++ {
				g := g
				wg.Add(1)
				go func() {
					defer wg.Done()
					ctx := context.Background()
					for i := 0; i < 200; i++ {
						k := g*200 + i
						_ = c.Set(k, k)
						_, _ = c.Get(ctx, k)
						_, _ = c.GetIfPresent(ctx, k+100000)
						_ = c.Has(k)
						if i%10 == 0 {
							c.Remove(k)
						}
					}
				}()
			}
			wg.Wait()

			if c.HitCount() == 0 || c.MissCount() == 0 {
				t.Fatalf("expected non-zero hit/miss counts, got hits=%d misses=%d", c.HitCount(), c.MissCount())
			}
			if c.LookupCount() != c.HitCount()+c.MissCount() {
				t.Fatalf("lookup count mismatch: %d != %d + %d", c.LookupCount(), c.HitCount(), c.MissCount())
			}
			if rate := c.HitRate(); rate <= 0 || rate >= 1 {
				t.Fatalf("unexpected hit rate: %v", rate)
			}
		})
	}
}

func TestShardUnboundedAndBuilderValidation(t *testing.T) {
	// Unbounded SimpleCache with Shard should remain unbounded.
	c := New[int, int](0).Simple().Shard(4).Build()
	for i := 0; i < 100; i++ {
		_ = c.Set(i, i)
	}
	if c.Len() != 100 {
		t.Fatalf("expected unbounded sharded SimpleCache to keep all 100 items, got %d", c.Len())
	}

	// Reusing builder must produce independent caches.
	b := New[int, int](16).LRU().Shard(4)
	c1 := b.Build()
	c2 := b.Build()
	_ = c1.Set(1, 100)
	if c2.Has(1) {
		t.Fatal("caches built from same builder should not share state")
	}
	_, _ = c1.Get(context.Background(), 1)
	if c2.HitCount() != 0 {
		t.Fatalf("caches built from same builder should not share stats, got %d", c2.HitCount())
	}

	// Negative sizes must panic even with Simple+Expiration or Shard.
	panicCases := []struct {
		name string
		fn   func()
	}{
		{"negative_simple_expire", func() { New[int, int](-1).Simple().Expiration(time.Second).Build() }},
		{"negative_lru_shard", func() { New[int, int](-1).LRU().Shard(4).Build() }},
		{"zero_lru_shard", func() { New[int, int](0).LRU().Shard(4).Build() }},
	}
	for _, tc := range panicCases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("expected panic for %s", tc.name)
				}
			}()
			tc.fn()
		})
	}
}

func TestSimpleEvictWithExpirationRespectsSize(t *testing.T) {
	clk := NewFakeClock()
	c := New[int, int](10).Simple().Clock(clk).Expiration(time.Hour).Build()

	for i := 0; i < 50; i++ {
		if err := c.Set(i, i); err != nil {
			t.Fatal(err)
		}
	}
	if c.Len() != 10 {
		t.Fatalf("SimpleCache exceeded size limit: got len=%d, want 10", c.Len())
	}

	// Expired items should be evicted before unexpired items.
	c.Clear()
	for i := 0; i < 5; i++ {
		_ = c.SetWithExpire(i, i, time.Second)
	}
	for i := 5; i < 10; i++ {
		_ = c.SetWithExpire(i, i, time.Hour)
	}
	clk.Advance(2 * time.Second)
	_ = c.SetWithExpire(100, 100, time.Hour)
	for i := 5; i < 10; i++ {
		if !c.Has(i) {
			t.Fatalf("expected unexpired key %d to be preserved when expired keys exist", i)
		}
	}
	if !c.Has(100) {
		t.Fatal("expected newly inserted key 100 to exist")
	}
}

func TestSetWithExpireUpgradeFromNoExpiration(t *testing.T) {
	tps := []string{TypeSimple, TypeLru, TypeLfu, TypeArc}
	for _, tp := range tps {
		t.Run(tp, func(t *testing.T) {
			clk := NewFakeClock()
			c := New[string, int](10).EvictType(tp).Clock(clk).Build()

			// Initially set without expiration.
			if err := c.Set("k", 1); err != nil {
				t.Fatal(err)
			}
			// Upgrade the existing key to have an expiration.
			if err := c.SetWithExpire("k", 2, 5*time.Second); err != nil {
				t.Fatal(err)
			}

			clk.Advance(6 * time.Second)
			if n := c.Compact(); n != 1 {
				t.Fatalf("expected Compact() to remove 1 upgraded expiring item, got %d", n)
			}
			if c.Has("k") || c.Len() != 0 {
				t.Fatalf("expected key to be evicted after Compact(), len=%d", c.Len())
			}
		})
	}
}

func TestARCGhostListBoundedAndClearResetsPart(t *testing.T) {
	c := New[int, int](4).ARC().Build().(*ARC[int, int])

	// Repeatedly insert and remove keys; ghost lists b1/b2 must stay bounded.
	for i := 0; i < 500; i++ {
		_ = c.Set(i, i)
		c.Remove(i)
	}
	if total := c.b1.Len() + c.b2.Len(); total > 2*c.size {
		t.Fatalf("ARC ghost lists grew unbounded: b1=%d b2=%d (size=%d)", c.b1.Len(), c.b2.Len(), c.size)
	}

	// Drive part > 0 via a genuine b1 hit, then verify Clear() resets part to 0.
	c.Clear()
	for i := 0; i < 4; i++ {
		_ = c.Set(i, i)
	}
	_, _ = c.Get(context.Background(), 3) // promote 3 to t2 -> t1=[2,1,0], t2=[3]
	_ = c.Set(4, 4)                       // evicts 0 from t1 into b1 -> b1=[0]
	_ = c.Set(0, 0)                       // b1 hit -> increases c.part
	if c.part == 0 {
		t.Fatalf("expected c.part > 0 before Clear")
	}
	c.Clear()
	if c.part != 0 {
		t.Fatalf("expected c.part == 0 after Clear, got %d", c.part)
	}
}

func TestLFUEvictMultipleAcrossBuckets(t *testing.T) {
	c := New[int, int](5).LFU().Build().(*LFUCache[int, int])
	ctx := context.Background()

	for i := 1; i <= 3; i++ {
		_ = c.Set(i, i)
		for j := 0; j < i; j++ {
			_, _ = c.Get(ctx, i)
		}
	}

	c.mu.Lock()
	c.evict(3)
	c.mu.Unlock()

	if c.Len() != 0 {
		t.Fatalf("expected all 3 items evicted across buckets, got len=%d", c.Len())
	}
}

func TestKeysFiltersExpiredItems(t *testing.T) {
	tps := []string{TypeSimple, TypeLru, TypeLfu, TypeArc}
	for _, tp := range tps {
		t.Run(tp, func(t *testing.T) {
			clk := NewFakeClock()
			c := New[string, int](10).EvictType(tp).Clock(clk).Build()

			_ = c.SetWithExpire("expired", 1, time.Second)
			_ = c.Set("alive", 2)

			clk.Advance(2 * time.Second)

			keys := c.Keys()
			if len(keys) != 1 || keys[0] != "alive" {
				t.Fatalf("expected Keys() to return only [alive], got %v", keys)
			}
		})
	}
}

func TestSimpleConcurrentRLockFastPathAndExpiration(t *testing.T) {
	for _, autoRenewal := range []bool{false, true} {
		c := New[int, int](64).Simple().Expiration(5 * time.Millisecond).AutoRenewal(autoRenewal).Build()
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx := context.Background()
				for i := 0; i < 200; i++ {
					k := i % 32
					_ = c.Set(k, i)
					_, _ = c.Get(ctx, k)
					_ = c.Keys()
					if i%25 == 0 {
						c.Compact()
					}
				}
			}()
		}
		wg.Wait()
	}
}

func TestCoarseClockAndDisableStats(t *testing.T) {
	cc := NewCoarseClock(2 * time.Millisecond)
	defer cc.Stop()

	t1 := cc.NowNano()
	time.Sleep(10 * time.Millisecond)
	t2 := cc.NowNano()
	if t2 <= t1 {
		t.Fatalf("expected CoarseClock to advance: t1=%d, t2=%d", t1, t2)
	}
	if cc.Now().IsZero() {
		t.Fatal("expected non-zero time from CoarseClock.Now()")
	}

	// Cache with CoarseClock + DisableStats across all 4 types.
	for _, tp := range []string{TypeSimple, TypeLru, TypeLfu, TypeArc} {
		t.Run(tp, func(t *testing.T) {
			c := New[string, int](16).
				EvictType(tp).
				Clock(cc).
				Expiration(10 * time.Millisecond).
				DisableStats().
				Build()

			_ = c.Set("k", 42)
			v, err := c.Get(context.Background(), "k")
			if err != nil || v != 42 {
				t.Fatalf("expected 42, got %v (err=%v)", v, err)
			}
			_, _ = c.Get(context.Background(), "missing")

			if c.HitCount() != 0 || c.MissCount() != 0 || c.LookupCount() != 0 {
				t.Fatalf("expected stats to remain 0 when DisableStats is set, got hits=%d misses=%d", c.HitCount(), c.MissCount())
			}

			time.Sleep(25 * time.Millisecond)
			if c.Has("k") {
				t.Fatal("expected key to expire under CoarseClock")
			}
		})
	}

	// Double Stop() must be safe.
	cc.Stop()
	cc.Stop()
}

func TestDefaultCoarseClockAndExactClockOption(t *testing.T) {
	// Default cache uses coarse clock (10ms) and still expires items properly.
	c := New[string, int](16).LRU().Expiration(15 * time.Millisecond).Build()
	lru := c.(*LRUCache[string, int])
	if _, ok := lru.clock.(defaultCoarseClock); !ok {
		t.Fatalf("expected default clock to be defaultCoarseClock, got %T", lru.clock)
	}
	_ = c.Set("k", 1)
	if !c.Has("k") {
		t.Fatal("expected key to exist before expiration")
	}
	time.Sleep(35 * time.Millisecond)
	if c.Has("k") {
		t.Fatal("expected key to expire under default coarse clock")
	}

	// ExactClock switches to RealClock.
	ec := New[string, int](16).LRU().ExactClock().Build().(*LRUCache[string, int])
	if _, ok := ec.clock.(RealClock); !ok {
		t.Fatalf("expected ExactClock to use RealClock, got %T", ec.clock)
	}
}

func TestSingleflightContextCancel(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	c := New[string, int](16).
		LRU().
		LoaderFunc(func(ctx context.Context, key string) (int, error) {
			if calls.Add(1) == 1 {
				close(started)
			}
			<-release
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			return 99, nil
		}).
		Build()

	// Pre-canceled context returns immediately without invoking loader.
	preCanceled, cancelPre := context.WithCancel(context.Background())
	cancelPre()
	if _, err := c.Get(preCanceled, "k0"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled for pre-canceled ctx, got %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("loader should not be called for pre-canceled ctx, calls=%d", calls.Load())
	}

	// Caller A initiates load then cancels; Caller B joins and must still succeed.
	ctxA, cancelA := context.WithCancel(context.Background())
	errChA := make(chan error, 1)
	go func() {
		_, err := c.Get(ctxA, "k1")
		errChA <- err
	}()

	<-started

	ctxB, cancelB := context.WithTimeout(context.Background(), time.Second)
	defer cancelB()
	type resB struct {
		v   int
		err error
	}
	chB := make(chan resB, 1)
	go func() {
		v, err := c.Get(ctxB, "k1")
		chB <- resB{v, err}
	}()

	// Give B a moment to enter singleflight wait, then cancel A.
	time.Sleep(10 * time.Millisecond)
	cancelA()

	select {
	case err := <-errChA:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected caller A to get context.Canceled, got %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("caller A did not return promptly upon ctx cancellation")
	}

	// Now release loader: caller B must receive the loaded value cleanly.
	close(release)
	r := <-chB
	if r.err != nil || r.v != 99 {
		t.Fatalf("expected caller B to receive (99, nil), got (%d, %v)", r.v, r.err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected loader to be invoked once, got %d", calls.Load())
	}
}

func TestGetOrLoad(t *testing.T) {
	builders := []struct {
		name string
		make func() Cache[string, int]
	}{
		{"simple", func() Cache[string, int] { return New[string, int](16).Simple().Build() }},
		{"lru", func() Cache[string, int] { return New[string, int](16).LRU().Build() }},
		{"lfu", func() Cache[string, int] { return New[string, int](16).LFU().Build() }},
		{"arc", func() Cache[string, int] { return New[string, int](16).ARC().Build() }},
		{"sharded_lru", func() Cache[string, int] { return New[string, int](32).LRU().Shard(4).Build() }},
	}

	for _, tc := range builders {
		t.Run(tc.name, func(t *testing.T) {
			c := tc.make()
			ctx := context.Background()

			if _, err := c.GetOrLoad(ctx, "missing", nil); !errors.Is(err, ErrKeyNotFound) {
				t.Fatalf("expected ErrKeyNotFound with nil loader, got %v", err)
			}

			var calls atomic.Int32
			var wg sync.WaitGroup
			for i := 0; i < 50; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					v, err := c.GetOrLoad(ctx, "k", func(ctx context.Context, key string) (int, error) {
						time.Sleep(10 * time.Millisecond)
						return int(calls.Add(1)) * 10, nil
					})
					if err != nil || v != 10 {
						t.Errorf("unexpected result: v=%d err=%v", v, err)
					}
				}()
			}
			wg.Wait()
			if calls.Load() != 1 {
				t.Fatalf("expected 1 loader invocation, got %d", calls.Load())
			}

			// Cached hit should not invoke loader again.
			v, err := c.GetOrLoad(ctx, "k", func(ctx context.Context, key string) (int, error) {
				t.Fatal("loader should not be called on cache hit")
				return 0, nil
			})
			if err != nil || v != 10 {
				t.Fatalf("expected (10, nil), got (%d, %v)", v, err)
			}
		})
	}
}

func TestSetIfAbsentAndGetAndRemove(t *testing.T) {
	builders := []struct {
		name string
		make func(Clock) Cache[string, int]
	}{
		{"simple", func(clk Clock) Cache[string, int] { return New[string, int](16).Simple().Clock(clk).Build() }},
		{"lru", func(clk Clock) Cache[string, int] { return New[string, int](16).LRU().Clock(clk).Build() }},
		{"lfu", func(clk Clock) Cache[string, int] { return New[string, int](16).LFU().Clock(clk).Build() }},
		{"arc", func(clk Clock) Cache[string, int] { return New[string, int](16).ARC().Clock(clk).Build() }},
		{"sharded_lru", func(clk Clock) Cache[string, int] { return New[string, int](32).LRU().Clock(clk).Shard(4).Build() }},
	}

	for _, tc := range builders {
		t.Run(tc.name, func(t *testing.T) {
			clk := NewFakeClock()
			c := tc.make(clk)

			if !c.SetIfAbsentWithExpire("a", 1, 5*time.Second) {
				t.Fatal("expected first SetIfAbsentWithExpire to succeed")
			}
			if c.SetIfAbsent("a", 2) {
				t.Fatal("expected second SetIfAbsent on existing key to return false")
			}
			if v, err := c.Get(context.Background(), "a"); err != nil || v != 1 {
				t.Fatalf("expected value to remain 1, got %d (err=%v)", v, err)
			}

			// After expiration, SetIfAbsent should succeed and overwrite.
			clk.Advance(6 * time.Second)
			if !c.SetIfAbsent("a", 3) {
				t.Fatal("expected SetIfAbsent on expired key to succeed")
			}

			// GetAndRemove returns value once and deletes it.
			v, err := c.GetAndRemove("a")
			if err != nil || v != 3 {
				t.Fatalf("expected GetAndRemove to return (3, nil), got (%d, %v)", v, err)
			}
			if _, err := c.GetAndRemove("a"); !errors.Is(err, ErrKeyNotFound) {
				t.Fatalf("expected second GetAndRemove to return ErrKeyNotFound, got %v", err)
			}

			// GetAndRemove on expired key returns ErrKeyNotFound.
			_ = c.SetWithExpire("exp", 9, time.Second)
			clk.Advance(2 * time.Second)
			if _, err := c.GetAndRemove("exp"); !errors.Is(err, ErrKeyNotFound) {
				t.Fatalf("expected GetAndRemove on expired key to return ErrKeyNotFound, got %v", err)
			}
		})
	}
}

func TestExpirationJitter(t *testing.T) {
	clk := NewFakeClock()
	base := 100 * time.Second
	ratio := 0.2
	c := New[int, int](256).
		LRU().
		Clock(clk).
		Expiration(base).
		ExpirationJitter(ratio).
		Build().(*LRUCache[int, int])

	now := clk.Now().UnixNano()
	minExp := now + int64(80*time.Second)
	maxExp := now + int64(120*time.Second)

	seen := make(map[int64]struct{})
	for i := 0; i < 200; i++ {
		_ = c.Set(i, i)
		exp := c.items[i].expiration
		if exp < minExp || exp > maxExp {
			t.Fatalf("expiration %d outside expected jitter range [%d, %d]", exp, minExp, maxExp)
		}
		seen[exp] = struct{}{}
	}
	if len(seen) < 10 {
		t.Fatalf("expected jittered expirations to vary, got only %d distinct values", len(seen))
	}

	// ratio >= 1 must panic.
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for ExpirationJitter(1.0)")
		}
	}()
	New[int, int](10).ExpirationJitter(1.0)
}

func TestAllAndBatchMany(t *testing.T) {
	builders := []struct {
		name string
		make func(Clock) Cache[int, int]
	}{
		{"simple", func(clk Clock) Cache[int, int] { return New[int, int](64).Simple().Clock(clk).Build() }},
		{"lru", func(clk Clock) Cache[int, int] { return New[int, int](64).LRU().Clock(clk).Build() }},
		{"lfu", func(clk Clock) Cache[int, int] { return New[int, int](64).LFU().Clock(clk).Build() }},
		{"arc", func(clk Clock) Cache[int, int] { return New[int, int](64).ARC().Clock(clk).Build() }},
		{"sharded_simple", func(clk Clock) Cache[int, int] { return New[int, int](64).Simple().Clock(clk).Shard(4).Build() }},
		{"sharded_lru", func(clk Clock) Cache[int, int] { return New[int, int](64).LRU().Clock(clk).Shard(4).Build() }},
	}

	for _, tc := range builders {
		t.Run(tc.name, func(t *testing.T) {
			clk := NewFakeClock()
			c := tc.make(clk)

			batch := make(map[int]int, 20)
			for i := 0; i < 20; i++ {
				batch[i] = i * 10
			}
			c.SetMany(batch)
			_ = c.SetWithExpire(999, 9990, time.Second)

			clk.Advance(2 * time.Second)

			// GetMany omits missing and expired keys.
			got := c.GetMany([]int{0, 5, 19, 999, 1000})
			if len(got) != 3 || got[0] != 0 || got[5] != 50 || got[19] != 190 {
				t.Fatalf("unexpected GetMany result: %v", got)
			}
			if c.HitCount() != 3 || c.MissCount() != 2 {
				t.Fatalf("expected 3 hits and 2 misses from GetMany, got hits=%d misses=%d", c.HitCount(), c.MissCount())
			}

			// All() visits all 20 unexpired items and skips expired key 999.
			visited := make(map[int]int)
			for k, v := range c.All() {
				visited[k] = v
			}
			if len(visited) != 20 {
				t.Fatalf("expected All() to visit 20 unexpired items, got %d", len(visited))
			}
			if _, ok := visited[999]; ok {
				t.Fatal("All() should not visit expired key 999")
			}

			// Early break stops iteration cleanly and releases locks.
			count := 0
			for range c.All() {
				count++
				if count == 5 {
					break
				}
			}
			if count != 5 {
				t.Fatalf("expected All() to stop after 5 items, got %d", count)
			}
		})
	}
}

func TestAddedFuncAndNopLocker(t *testing.T) {
	for _, tp := range []string{TypeSimple, TypeLru, TypeLfu, TypeArc} {
		t.Run(tp, func(t *testing.T) {
			var added []int
			c := New[int, int](8).
				EvictType(tp).
				NopLocker().
				AddedFunc(func(k, v int) {
					added = append(added, k)
				}).
				Build()

			_ = c.Set(1, 10)
			_ = c.SetWithExpire(2, 20, time.Minute)
			c.SetIfAbsent(3, 30)
			c.SetMany(map[int]int{4: 40})

			if len(added) != 4 {
				t.Fatalf("expected AddedFunc called 4 times, got %d (%v)", len(added), added)
			}
			if !c.Has(1) || c.Len() != 4 || len(c.Keys()) != 4 {
				t.Fatalf("unexpected state under NopLocker: has=%v len=%d keys=%d", c.Has(1), c.Len(), len(c.Keys()))
			}
			if v, err := c.Get(context.Background(), 2); err != nil || v != 20 {
				t.Fatalf("expected (20, nil), got (%d, %v)", v, err)
			}
			if !c.Remove(1) || c.Len() != 3 {
				t.Fatalf("expected Remove(1) to succeed, len=%d", c.Len())
			}
			c.Clear()
			if c.Len() != 0 {
				t.Fatalf("expected empty after Clear, len=%d", c.Len())
			}
		})
	}
}

func TestLoaderErrorsPanicsAndTouchLoad(t *testing.T) {
	errBoom := errors.New("boom")

	for _, tp := range []string{TypeSimple, TypeLru, TypeLfu, TypeArc} {
		t.Run(tp, func(t *testing.T) {
			c := New[string, int](8).
				EvictType(tp).
				LoaderFunc(func(ctx context.Context, key string) (int, error) {
					switch key {
					case "err":
						return 0, errBoom
					case "panic":
						panic("loader exploded")
					default:
						return 77, nil
					}
				}).
				Build()

			// Loader error is returned and key is not cached.
			if _, err := c.Get(context.Background(), "err"); !errors.Is(err, errBoom) {
				t.Fatalf("expected errBoom, got %v", err)
			}
			if c.Has("err") {
				t.Fatal("failed load must not populate cache")
			}

			// Loader panic is recovered into an error and cache remains usable.
			if _, err := c.Get(context.Background(), "panic"); err == nil {
				t.Fatal("expected error from panicking loader")
			}

			// nil context is safely defaulted to context.Background().
			if v, err := c.Get(nil, "ok"); err != nil || v != 77 {
				t.Fatalf("expected (77, nil) with nil ctx, got (%d, %v)", v, err)
			}

			// Touch on missing key invokes LoaderFunc and caches it.
			if err := c.Touch(context.Background(), "touched"); err != nil {
				t.Fatalf("expected Touch to load missing key, got %v", err)
			}
			if !c.Has("touched") {
				t.Fatal("expected touched key to be cached")
			}
		})
	}
}

func TestGetManyAutoRenewalClearExpirationAndEmptyInputs(t *testing.T) {
	for _, tp := range []string{TypeSimple, TypeLru, TypeLfu, TypeArc} {
		t.Run(tp, func(t *testing.T) {
			clk := NewFakeClock()
			c := New[string, int](16).
				EvictType(tp).
				Clock(clk).
				Expiration(10 * time.Second).
				AutoRenewal(true).
				Build()

			// Empty inputs must be safe no-ops.
			c.SetMany(nil)
			c.SetMany(map[string]int{})
			if got := c.GetMany(nil); len(got) != 0 {
				t.Fatalf("expected empty map for GetMany(nil), got %v", got)
			}
			if got := c.GetMany([]string{}); len(got) != 0 {
				t.Fatalf("expected empty map for GetMany([]), got %v", got)
			}

			// Set key without expiration, then Get with AutoRenewal must attach expiration.
			_ = c.SetWithExpire("noexp", 1, 0)
			if v, err := c.Get(context.Background(), "noexp"); err != nil || v != 1 {
				t.Fatalf("expected (1, nil), got (%d, %v)", v, err)
			}
			clk.Advance(11 * time.Second)
			if c.Has("noexp") {
				t.Fatal("expected AutoRenewal to attach default expiration to non-expiring key")
			}

			// Removing expiration from an expiring key via SetWithExpire(k, v, 0).
			_ = c.SetWithExpire("keep", 10, 5*time.Second)
			_ = c.SetWithExpire("keep", 11, 0)
			clk.Advance(20 * time.Second)
			if !c.Has("keep") {
				t.Fatal("expected key with cleared expiration not to expire")
			}

			// GetMany with AutoRenewal: renews alive items, removes expired items, skips missing.
			_ = c.SetWithExpire("a", 100, 10*time.Second)
			_ = c.SetWithExpire("b", 200, 10*time.Second)
			_ = c.SetWithExpire("exp", 300, 2*time.Second)
			_ = c.SetWithExpire("zero", 400, 0)

			clk.Advance(6 * time.Second) // "exp" is now expired; "a" and "b" have 4s left
			got := c.GetMany([]string{"a", "zero", "exp", "missing"})
			if len(got) != 2 || got["a"] != 100 || got["zero"] != 400 {
				t.Fatalf("unexpected GetMany result with AutoRenewal: %v", got)
			}
			// Advance 6s more: "a" was renewed (10s from t=6 -> expires at t=16), "b" was not renewed (expired at t=10).
			clk.Advance(6 * time.Second)
			if !c.Has("a") {
				t.Fatal("expected renewed key 'a' to still be alive")
			}
			if c.Has("b") {
				t.Fatal("expected unrenewed key 'b' to be expired")
			}
		})
	}
}

func TestShardCacheFullSurface(t *testing.T) {
	clk := NewFakeClock()
	// Non-power-of-2 shard count (3) exercises modulo sharding path.
	c := New[int, int](30).LRU().Shard(3).Clock(clk).Expiration(10 * time.Second).Build()

	// Empty HitRate is 0.0.
	if rate := c.HitRate(); rate != 0.0 {
		t.Fatalf("expected initial HitRate 0.0, got %v", rate)
	}

	// Empty and single-element GetMany / SetMany fast paths.
	c.SetMany(nil)
	if got := c.GetMany(nil); len(got) != 0 {
		t.Fatalf("expected empty GetMany(nil), got %v", got)
	}
	// Small SetMany (<= 4) exercises direct fast path.
	c.SetMany(map[int]int{1: 10, 2: 20})
	if got := c.GetMany([]int{1}); len(got) != 1 || got[1] != 10 {
		t.Fatalf("unexpected single-key GetMany: %v", got)
	}

	// Large SetMany (> 4) exercises sharded bucketing path.
	large := make(map[int]int, 15)
	for i := 0; i < 15; i++ {
		large[i] = i * 10
	}
	c.SetMany(large)
	if len(c.Keys()) != 15 {
		t.Fatalf("expected 15 keys across shards, got %d", len(c.Keys()))
	}

	// Touch renews key 0; other keys expire and Compact removes them across shards.
	clk.Advance(6 * time.Second)
	if err := c.Touch(context.Background(), 0); err != nil {
		t.Fatalf("Touch failed: %v", err)
	}
	clk.Advance(6 * time.Second)
	if n := c.Compact(); n != 14 {
		t.Fatalf("expected Compact across shards to remove 14 keys, got %d", n)
	}
	if c.Len() != 1 || !c.Has(0) {
		t.Fatalf("expected only touched key 0 to remain, len=%d", c.Len())
	}
}

type customOnlyNowClock struct {
	now time.Time
}

func (c customOnlyNowClock) Now() time.Time { return c.now }

func TestBuilderEdgeCasesAndClocks(t *testing.T) {
	// Unknown eviction type panics.
	t.Run("unknown_type", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic for unknown EvictType")
			}
		}()
		New[int, int](10).EvictType("bogus").Build()
	})

	// Negative jitter clamps to 0; tiny 1ns duration with jitter works safely.
	c := New[int, int](8).Simple().Expiration(time.Nanosecond).ExpirationJitter(-0.5).Build()
	_ = c.Set(1, 1)
	c2 := New[int, int](8).Simple().Expiration(time.Nanosecond).ExpirationJitter(0.1).Build()
	_ = c2.Set(1, 1)

	// AutoCleanup(0) defaults to 100ms.
	ac := New[int, int](8).LRU().AutoCleanup(0).Build().(*LRUCache[int, int])
	if ac.cleanupInterval != 100*time.Millisecond {
		t.Fatalf("expected AutoCleanup(0) to default to 100ms, got %v", ac.cleanupInterval)
	}

	// NewCoarseClock(0) defaults to 1ms.
	cc := NewCoarseClock(0)
	defer cc.Stop()
	if cc.NowNano() == 0 {
		t.Fatal("expected non-zero timestamp from NewCoarseClock(0)")
	}

	// Direct Clock interface methods on RealClock and defaultCoarseClock.
	if NewRealClock().Now().IsZero() {
		t.Fatal("expected non-zero RealClock.Now()")
	}
	var dc defaultCoarseClock
	if dc.Now().IsZero() || dc.NowNano() == 0 {
		t.Fatal("expected non-zero defaultCoarseClock timestamps")
	}

	// Custom Clock not implementing nanoClock still works via fallback wrapper.
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ccache := New[string, int](8).Simple().Clock(customOnlyNowClock{now: baseTime}).Expiration(time.Minute).Build()
	_ = ccache.Set("k", 5)
	if v, err := ccache.Get(context.Background(), "k"); err != nil || v != 5 {
		t.Fatalf("expected (5, nil) with custom clock, got (%d, %v)", v, err)
	}
}

func TestReleaseSafetyGuardsAndEdgeCases(t *testing.T) {
	// Invalid builder combinations must panic fast.
	panicCases := []struct {
		name string
		fn   func()
	}{
		{"clock_nil", func() { New[int, int](8).Clock(nil) }},
		{"jitter_nan", func() { New[int, int](8).ExpirationJitter(math.NaN()) }},
		{"noplocker_autocleanup", func() { New[int, int](8).NopLocker().AutoCleanup(time.Second).Build() }},
		{"noplocker_shard", func() { New[int, int](8).NopLocker().Shard(2).Build() }},
	}
	for _, tc := range panicCases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("expected panic for %s", tc.name)
				}
			}()
			tc.fn()
		})
	}

	// Negative Expiration must not expire live keys on AutoRenewal/Touch (including LFU & ARC).
	for _, tp := range []string{TypeSimple, TypeLru, TypeLfu, TypeArc} {
		t.Run("negative_exp_"+tp, func(t *testing.T) {
			c := New[string, int](8).EvictType(tp).Expiration(-time.Second).AutoRenewal(true).Build()
			_ = c.Set("k", 1)
			if v, err := c.Get(context.Background(), "k"); err != nil || v != 1 {
				t.Fatalf("first Get failed: (%d, %v)", v, err)
			}
			if err := c.Touch(context.Background(), "k"); err != nil {
				t.Fatalf("Touch failed: %v", err)
			}
			if v, err := c.Get(context.Background(), "k"); err != nil || v != 1 {
				t.Fatalf("second Get after negative expiration renewal failed: (%d, %v)", v, err)
			}
		})
	}

	// Huge TTL + high jitter must saturate without overflowing or panicking.
	jc := New[string, int](8).LRU().ExpirationJitter(0.6).Build()
	_ = jc.SetWithExpire("huge", 42, math.MaxInt64)
	if v, err := jc.Get(context.Background(), "huge"); err != nil || v != 42 {
		t.Fatalf("expected huge jittered TTL key to stay alive, got (%d, %v)", v, err)
	}

	// Size 1 caches work cleanly across all 4 eviction policies.
	for _, tp := range []string{TypeSimple, TypeLru, TypeLfu, TypeArc} {
		t.Run("size_1_"+tp, func(t *testing.T) {
			c := New[int, int](1).EvictType(tp).Build()
			ctx := context.Background()
			for i := 0; i < 10; i++ {
				_ = c.Set(i, i*10)
				if c.Len() != 1 {
					t.Fatalf("expected Len() == 1, got %d", c.Len())
				}
				if v, err := c.Get(ctx, i); err != nil || v != i*10 {
					t.Fatalf("expected (%d, nil), got (%d, %v)", i*10, v, err)
				}
			}
		})
	}

	// Panic inside EvictedFunc during getValue must release lock (no permanent deadlock).
	for _, tp := range []string{TypeSimple, TypeLru, TypeLfu, TypeArc} {
		t.Run("evicted_panic_unlocks_"+tp, func(t *testing.T) {
			clk := NewFakeClock()
			shouldPanic := true
			c := New[string, int](8).
				EvictType(tp).
				Clock(clk).
				EvictedFunc(func(k string, v int) {
					if shouldPanic {
						panic("evict callback boom")
					}
				}).
				Build()
			_ = c.SetWithExpire("k", 1, time.Second)
			clk.Advance(2 * time.Second)

			func() {
				defer func() { _ = recover() }()
				_, _ = c.Get(context.Background(), "k")
			}()

			// Lock must be released; subsequent Set/Get must succeed without deadlock.
			shouldPanic = false
			_ = c.Set("next", 2)
			if v, err := c.Get(context.Background(), "next"); err != nil || v != 2 {
				t.Fatalf("cache wedged after callback panic: (%d, %v)", v, err)
			}
		})
	}

	// NopLocker + cancelable ctx executes loader synchronously without spawning background race.
	nlc := New[string, int](8).LRU().NopLocker().
		LoaderFunc(func(ctx context.Context, k string) (int, error) { return 55, nil }).Build()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if v, err := nlc.Get(ctx, "k"); err != nil || v != 55 {
		t.Fatalf("NopLocker Get with cancelable ctx failed: (%d, %v)", v, err)
	}

	// Value pointers are released to GC on Remove/Clear.
	type payload struct{ data [1024]byte }
	for _, tp := range []string{TypeSimple, TypeLru, TypeLfu, TypeArc} {
		t.Run("gc_value_release_"+tp, func(t *testing.T) {
			c := New[int, *payload](4).EvictType(tp).Build()
			var wp weak.Pointer[payload]
			func() {
				p := &payload{}
				wp = weak.Make(p)
				_ = c.Set(1, p)
				c.Remove(1)
			}()
			deadline := time.Now().Add(time.Second)
			for wp.Value() != nil && time.Now().Before(deadline) {
				runtime.GC()
				time.Sleep(5 * time.Millisecond)
			}
			if wp.Value() != nil {
				t.Fatalf("removed value pointer was retained by %s cache", tp)
			}
			runtime.KeepAlive(c)
		})
	}
}
