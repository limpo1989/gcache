package gcache

import (
	"context"
	"errors"
	"iter"
	"math/rand/v2"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestSoakChaos subjects all 4 eviction policies (both sharded and unsharded) to
// concurrent high-load chaos: mixed hot/cold reads & writes, TTL jitter, auto-renewal,
// on-demand AutoCleanup, random context cancellations, panicking/failing loaders,
// iter.Pull2 early stops, batch GetMany/SetMany, Clear storms, and post-storm
// structural invariant + goroutine leak + memory stability verification.
//
// Set GCACHE_SOAK_DURATION=30s (or longer) for extended soak runs.
func TestSoakChaos(t *testing.T) {
	dur := 500 * time.Millisecond
	if env := os.Getenv("GCACHE_SOAK_DURATION"); env != "" {
		parsed, err := time.ParseDuration(env)
		if err != nil || parsed <= 0 {
			t.Fatalf("invalid GCACHE_SOAK_DURATION %q: %v", env, err)
		}
		dur = parsed
	} else if testing.Short() {
		dur = 200 * time.Millisecond
	}

	// Warm up shared default coarse clock before taking baseline goroutine & heap snapshots.
	_ = defaultCoarseClock{}.NowNano()
	runtime.GC()
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	errChaosLoad := errors.New("chaos loader error")

	configs := []struct {
		name        string
		tp          string
		shards      int
		autoRenewal bool
	}{
		{"s3fifo_single", TypeS3Fifo, 1, false},
		{"s3fifo_sharded_renew", TypeS3Fifo, 16, true},
		{"lru_sharded_renew", TypeLru, 16, true},
		{"lfu_sharded", TypeLfu, 16, false},
		{"arc_sharded_renew", TypeArc, 16, true},
	}

	perConfigDur := max(150*time.Millisecond, dur/time.Duration(len(configs)))

	for _, cfg := range configs {
		t.Run(cfg.name, func(t *testing.T) {
			var (
				addedCount   atomic.Int64
				evictedCount atomic.Int64
				purgedCount  atomic.Int64
				loadCalls    atomic.Int64
				totalOps     atomic.Int64
			)

			b := New[int, []byte](512).
				EvictType(cfg.tp).
				Expiration(25 * time.Millisecond).
				ExpirationJitter(0.25).
				AutoRenewal(cfg.autoRenewal).
				AutoCleanup(5 * time.Millisecond).
				AddedFunc(func(k int, v []byte) { addedCount.Add(1) }).
				EvictedFunc(func(k int, v []byte) { evictedCount.Add(1) }).
				PurgeVisitorFunc(func(k int, v []byte) { purgedCount.Add(1) }).
				LoaderFunc(func(ctx context.Context, k int) ([]byte, error) {
					n := loadCalls.Add(1)
					// Inject chaos: ~10% error, ~5% panic, ~15% brief latency.
					switch n % 20 {
					case 0:
						panic("chaos loader panic")
					case 1, 2:
						return nil, errChaosLoad
					case 3, 4, 5:
						time.Sleep(time.Millisecond)
					}
					return []byte{byte(k), byte(k >> 8)}, nil
				})
			if cfg.shards > 1 {
				b.Shard(cfg.shards)
			}
			c := b.Build()

			stopAt := time.Now().Add(perConfigDur)
			const workers = 16
			var wg sync.WaitGroup

			for w := 0; w < workers; w++ {
				w := w
				wg.Add(1)
				go func() {
					defer wg.Done()
					rng := rand.New(rand.NewPCG(uint64(w+1), uint64(time.Now().UnixNano())))
					val := make([]byte, 32)

					for time.Now().Before(stopAt) {
						// 60% hot keys [0, 64), 40% cold/scan keys [0, 2048).
						var key int
						if rng.IntN(10) < 6 {
							key = rng.IntN(64)
						} else {
							key = rng.IntN(2048)
						}

						switch rng.IntN(100) {
						case 0, 1, 2, 3, 4, 5, 6, 7, 8, 9,
							10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
							20, 21, 22, 23, 24, 25, 26, 27, 28, 29: // 30% Get (some with tight cancelable ctx)
							if rng.IntN(5) == 0 {
								ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rng.IntN(3)+1)*time.Millisecond)
								_, _ = c.Get(ctx, key)
								cancel()
							} else {
								_, _ = c.Get(context.Background(), key)
							}
						case 30, 31, 32, 33, 34, 35, 36, 37, 38, 39: // 10% GetIfPresent
							_, _ = c.GetIfPresent(context.Background(), key)
						case 40, 41, 42, 43, 44: // 5% GetOrLoad (with chaos ad-hoc loader)
							ctx, cancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
							// Use package-level concurrency-safe rand.IntN because singleflight
							// runs the loader in its own goroutine, which may outlive a canceled ctx.
							_, _ = c.GetOrLoad(ctx, key, func(ctx context.Context, k int) ([]byte, error) {
								if rand.IntN(10) == 0 {
									panic("chaos ad-hoc panic")
								}
								if rand.IntN(5) == 0 {
									return nil, errChaosLoad
								}
								return []byte{byte(k)}, nil
							})
							cancel()
						case 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59: // 15% Set
							_ = c.Set(key, val)
						case 60, 61, 62, 63, 64, 65, 66, 67, 68, 69: // 10% SetWithExpire (varied TTLs)
							ttl := time.Duration(rng.IntN(40)) * time.Millisecond
							_ = c.SetWithExpire(key, val, ttl)
						case 70, 71, 72, 73, 74: // 5% SetIfAbsent / SetIfAbsentWithExpire
							if rng.IntN(2) == 0 {
								c.SetIfAbsent(key, val)
							} else {
								c.SetIfAbsentWithExpire(key, val, time.Duration(rng.IntN(30))*time.Millisecond)
							}
						case 75, 76, 77, 78, 79: // 5% GetAndRemove / Remove
							if rng.IntN(2) == 0 {
								_, _ = c.GetAndRemove(key)
							} else {
								c.Remove(key)
							}
						case 80, 81, 82, 83: // 4% GetMany (with duplicate keys)
							_ = c.GetMany([]int{key, (key + 1) % 2048, key, (key + 7) % 2048})
						case 84, 85, 86: // 3% SetMany
							c.SetMany(map[int][]byte{
								key:                 val,
								(key + 5) % 2048:    val,
								(key + 11) % 2048:   val,
								(key + 23) % 2048:   val,
								(key + 41) % 2048:   val,
							})
						case 87, 88, 89: // 3% Touch
							_ = c.Touch(context.Background(), key)
						case 90, 91, 92: // 3% Has / Len / Keys / Stats
							_ = c.Has(key)
							_ = c.Len()
							_ = c.HitRate()
						case 93, 94: // 2% All() with early break
							seen := 0
							for range c.All() {
								seen++
								if seen >= 8 {
									break
								}
							}
						case 95: // 1% iter.Pull2 + stop()
							next, stop := iter.Pull2(c.All())
							for step := 0; step < 3; step++ {
								if _, _, ok := next(); !ok {
									break
								}
							}
							stop()
						case 96, 97: // 2% Compact
							c.Compact()
						case 98: // 1% Keys
							_ = c.Keys()
						case 99: // 1% occasional Clear storm (1 in 20 -> 0.05% overall)
							if rng.IntN(20) == 0 {
								c.Clear()
							}
						}
						totalOps.Add(1)
					}
				}()
			}

			// Watchdog: fail fast if any deadlock freezes workers beyond deadline + 5s.
			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(perConfigDur + 5*time.Second):
				t.Fatalf("%s: DEADLOCK detected — workers did not finish within watchdog window", cfg.name)
			}

			// Verify structural invariants immediately after chaos storm.
			assertCacheInvariants(t, c)

			// Verify Clear leaves every shard spotless and invariants intact.
			c.Clear()
			assertCacheInvariants(t, c)
			if c.Len() != 0 {
				t.Fatalf("%s: expected Len()==0 after Clear, got %d", cfg.name, c.Len())
			}

			t.Logf("%s: ops=%d loads=%d added=%d evicted=%d purged=%d hitRate=%.2f%%",
				cfg.name, totalOps.Load(), loadCalls.Load(), addedCount.Load(),
				evictedCount.Load(), purgedCount.Load(), c.HitRate()*100)
		})
	}

	// Verify no goroutine or heap leaks after all caches are cleared and GC'd.
	deadline := time.Now().Add(2 * time.Second)
	leaked := true
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= baseGoroutines+4 {
			leaked = false
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leaked {
		t.Fatalf("possible goroutine leak after soak: before=%d after=%d", baseGoroutines, runtime.NumGoroutine())
	}

	runtime.GC()
	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	const maxRetainedGrowth = 32 << 20 // 32 MiB generous ceiling for runtime/race-detector overhead
	if memAfter.HeapAlloc > memBefore.HeapAlloc+maxRetainedGrowth {
		t.Fatalf("possible memory leak after soak: HeapAlloc before=%d after=%d (delta=%d bytes)",
			memBefore.HeapAlloc, memAfter.HeapAlloc, memAfter.HeapAlloc-memBefore.HeapAlloc)
	}
	t.Logf("soak resources ok: goroutines %d->%d, HeapAlloc %d->%d bytes",
		baseGoroutines, runtime.NumGoroutine(), memBefore.HeapAlloc, memAfter.HeapAlloc)
}
