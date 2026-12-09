package gcache

import (
	"context"
	"hash/maphash"
	"iter"
	"time"
)

type shardCache[K comparable, V any] struct {
	caches []Cache[K, V]
	seed   maphash.Seed
	mask   uint64
	isPow2 bool
}

func newShardCache[K comparable, V any](caches []Cache[K, V]) Cache[K, V] {
	n := len(caches)
	sc := &shardCache[K, V]{
		caches: caches,
		seed:   maphash.MakeSeed(),
	}
	if n > 0 && (n&(n-1)) == 0 {
		sc.mask = uint64(n - 1)
		sc.isPow2 = true
	}
	return sc
}

func (s *shardCache[K, V]) shardIndex(key K) int {
	hash := maphash.Comparable(s.seed, key)
	if s.isPow2 {
		return int(hash & s.mask)
	}
	return int(hash % uint64(len(s.caches)))
}

func (s *shardCache[K, V]) getCache(key K) Cache[K, V] {
	return s.caches[s.shardIndex(key)]
}

func (s *shardCache[K, V]) Set(key K, value V) error {
	return s.getCache(key).Set(key, value)
}

func (s *shardCache[K, V]) SetWithExpire(key K, value V, expiration time.Duration) error {
	return s.getCache(key).SetWithExpire(key, value, expiration)
}

func (s *shardCache[K, V]) SetIfAbsent(key K, value V) bool {
	return s.getCache(key).SetIfAbsent(key, value)
}

func (s *shardCache[K, V]) SetIfAbsentWithExpire(key K, value V, expiration time.Duration) bool {
	return s.getCache(key).SetIfAbsentWithExpire(key, value, expiration)
}

type batchShard[K comparable, V any] interface {
	getManyInto(keys []K, dst map[K]V)
}

func (s *shardCache[K, V]) SetMany(items map[K]V) {
	if len(items) == 0 {
		return
	}
	if len(items) <= len(s.caches) {
		for k, v := range items {
			_ = s.getCache(k).Set(k, v)
		}
		return
	}
	buckets := make([]map[K]V, len(s.caches))
	for k, v := range items {
		idx := s.shardIndex(k)
		if buckets[idx] == nil {
			buckets[idx] = make(map[K]V)
		}
		buckets[idx][k] = v
	}
	for idx, bucket := range buckets {
		if len(bucket) > 0 {
			s.caches[idx].SetMany(bucket)
		}
	}
}

func (s *shardCache[K, V]) Get(ctx context.Context, key K) (V, error) {
	return s.getCache(key).Get(ctx, key)
}

func (s *shardCache[K, V]) GetIfPresent(ctx context.Context, key K) (V, error) {
	return s.getCache(key).GetIfPresent(ctx, key)
}

func (s *shardCache[K, V]) GetOrLoad(ctx context.Context, key K, loader LoaderFunc[K, V]) (V, error) {
	return s.getCache(key).GetOrLoad(ctx, key, loader)
}

func (s *shardCache[K, V]) GetAndRemove(key K) (V, error) {
	return s.getCache(key).GetAndRemove(key)
}

func (s *shardCache[K, V]) GetMany(keys []K) map[K]V {
	if len(keys) == 0 {
		return make(map[K]V)
	}
	if len(keys) == 1 {
		return s.getCache(keys[0]).GetMany(keys)
	}
	buckets := make([][]K, len(s.caches))
	for _, k := range keys {
		idx := s.shardIndex(k)
		buckets[idx] = append(buckets[idx], k)
	}
	res := make(map[K]V, len(keys))
	for idx, bucket := range buckets {
		if len(bucket) == 0 {
			continue
		}
		if bs, ok := s.caches[idx].(batchShard[K, V]); ok {
			bs.getManyInto(bucket, res)
		} else {
			for k, v := range s.caches[idx].GetMany(bucket) {
				res[k] = v
			}
		}
	}
	return res
}

func (s *shardCache[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		for _, cache := range s.caches {
			for k, v := range cache.All() {
				if !yield(k, v) {
					return
				}
			}
		}
	}
}

func (s *shardCache[K, V]) Touch(ctx context.Context, key K) error {
	return s.getCache(key).Touch(ctx, key)
}

func (s *shardCache[K, V]) Compact() (n int) {
	for _, cache := range s.caches {
		n += cache.Compact()
	}
	return
}

func (s *shardCache[K, V]) Remove(key K) bool {
	return s.getCache(key).Remove(key)
}

func (s *shardCache[K, V]) Clear() {
	for _, cache := range s.caches {
		cache.Clear()
	}
}

func (s *shardCache[K, V]) Keys() []K {
	keys := make([]K, 0, s.Len())
	for _, cache := range s.caches {
		keys = append(keys, cache.Keys()...)
	}
	return keys
}

func (s *shardCache[K, V]) Len() (n int) {
	for _, cache := range s.caches {
		n += cache.Len()
	}
	return
}

func (s *shardCache[K, V]) Has(key K) bool {
	return s.getCache(key).Has(key)
}

func (s *shardCache[K, V]) HitCount() (n uint64) {
	for _, cache := range s.caches {
		n += cache.HitCount()
	}
	return
}

func (s *shardCache[K, V]) MissCount() (n uint64) {
	for _, cache := range s.caches {
		n += cache.MissCount()
	}
	return
}

func (s *shardCache[K, V]) LookupCount() (n uint64) {
	for _, cache := range s.caches {
		n += cache.HitCount() + cache.MissCount()
	}
	return
}

func (s *shardCache[K, V]) HitRate() float64 {
	var hc, mc uint64
	for _, cache := range s.caches {
		hc += cache.HitCount()
		mc += cache.MissCount()
	}
	total := hc + mc
	if total == 0 {
		return 0.0
	}
	return float64(hc) / float64(total)
}
