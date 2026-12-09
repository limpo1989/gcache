package gcache

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

var benchTypes = []string{TypeS3Fifo, TypeLru, TypeLfu, TypeArc}

func BenchmarkGetHit(b *testing.B) {
	const size = 10000
	ctx := context.Background()

	for _, tp := range benchTypes {
		b.Run(tp, func(b *testing.B) {
			c := New[int, int](size).EvictType(tp).Build()
			for i := 0; i < size; i++ {
				_ = c.Set(i, i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = c.Get(ctx, i%size)
			}
		})
	}
}

func BenchmarkSetInsertEvict(b *testing.B) {
	const size = 10000

	for _, tp := range benchTypes {
		b.Run(tp, func(b *testing.B) {
			c := New[int, int](size).EvictType(tp).Build()
			for i := 0; i < size; i++ {
				_ = c.Set(i, i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = c.Set(i+size, i)
			}
		})
	}
}

func BenchmarkSetUpdateExisting(b *testing.B) {
	const size = 10000

	for _, tp := range benchTypes {
		b.Run(tp, func(b *testing.B) {
			c := New[int, int](size).EvictType(tp).Build()
			for i := 0; i < size; i++ {
				_ = c.Set(i, i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = c.Set(i%size, i)
			}
		})
	}
}

func BenchmarkSetEvictWithExpiration(b *testing.B) {
	const size = 10000

	for _, tp := range benchTypes {
		b.Run(tp, func(b *testing.B) {
			c := New[int, int](size).EvictType(tp).Expiration(time.Minute).Build()
			for i := 0; i < size; i++ {
				_ = c.Set(i, i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = c.Set(i+size, i)
			}
		})
	}
}

func BenchmarkGetHitWithAutoRenewal(b *testing.B) {
	const size = 10000
	ctx := context.Background()

	for _, tp := range benchTypes {
		b.Run(tp, func(b *testing.B) {
			c := New[int, int](size).EvictType(tp).Expiration(time.Minute).AutoRenewal(true).Build()
			for i := 0; i < size; i++ {
				_ = c.Set(i, i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = c.Get(ctx, i%size)
			}
		})
	}
}

func BenchmarkParallelGetHit(b *testing.B) {
	const size = 65536
	ctx := context.Background()

	for _, tp := range benchTypes {
		for _, shards := range []int{1, 32} {
			name := fmt.Sprintf("%s/shards=%d", tp, shards)
			b.Run(name, func(b *testing.B) {
				builder := New[int, int](size).EvictType(tp)
				if shards > 1 {
					builder.Shard(shards)
				}
				c := builder.Build()
				for i := 0; i < size; i++ {
					_ = c.Set(i, i)
				}
				var counter atomic.Uint64
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					k := int(counter.Add(1) * 997)
					for pb.Next() {
						_, _ = c.Get(ctx, k&(size-1))
						k++
					}
				})
			})
		}
	}
}

func BenchmarkParallelMixed90Read10Write(b *testing.B) {
	const size = 65536
	ctx := context.Background()

	for _, tp := range benchTypes {
		for _, shards := range []int{1, 32} {
			name := fmt.Sprintf("%s/shards=%d", tp, shards)
			b.Run(name, func(b *testing.B) {
				builder := New[int, int](size).EvictType(tp)
				if shards > 1 {
					builder.Shard(shards)
				}
				c := builder.Build()
				for i := 0; i < size; i++ {
					_ = c.Set(i, i)
				}
				var counter atomic.Uint64
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					k := int(counter.Add(1) * 997)
					i := 0
					for pb.Next() {
						if i%10 == 0 {
							_ = c.Set(k&(size*2-1), k)
						} else {
							_, _ = c.Get(ctx, k&(size-1))
						}
						k++
						i++
					}
				})
			})
		}
	}
}

func BenchmarkExactClockExpiration(b *testing.B) {
	const size = 10000
	ctx := context.Background()

	b.Run("SetEvictWithExpiration/lru", func(b *testing.B) {
		c := New[int, int](size).LRU().ExactClock().Expiration(time.Minute).Build()
		for i := 0; i < size; i++ {
			_ = c.Set(i, i)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = c.Set(i+size, i)
		}
	})

	b.Run("GetHitWithAutoRenewal/lru", func(b *testing.B) {
		c := New[int, int](size).LRU().ExactClock().Expiration(time.Minute).AutoRenewal(true).Build()
		for i := 0; i < size; i++ {
			_ = c.Set(i, i)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = c.Get(ctx, i%size)
		}
	})
}

func BenchmarkParallelGetHitDisableStats(b *testing.B) {
	const size = 65536
	ctx := context.Background()

	for _, tp := range benchTypes {
		b.Run(tp+"/shards=32", func(b *testing.B) {
			c := New[int, int](size).EvictType(tp).Shard(32).DisableStats().Build()
			for i := 0; i < size; i++ {
				_ = c.Set(i, i)
			}
			var counter atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				k := int(counter.Add(1) * 997)
				for pb.Next() {
					_, _ = c.Get(ctx, k&(size-1))
					k++
				}
			})
		})
	}
}
