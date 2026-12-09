package gcache

import (
	"context"
	"errors"
	"iter"
	"runtime"
	"time"

	"github.com/limpo1989/gcache/internal/pqueue"
)

// SimpleCache has no clear priority for evict cache. It depends on key-value map order.
type SimpleCache[K comparable, V any] struct {
	baseCache[K, V]
	mu    paddedRWMutex
	items map[K]*simpleItem[K, V]
}

func newSimpleCache[K comparable, V any](cb *CacheBuilder[K, V], size int) *SimpleCache[K, V] {
	c := &SimpleCache[K, V]{}
	buildCache(&c.baseCache, cb, size)
	c.fetch = c.getValue
	if c.cleaner != nil {
		c.cleanupCallback = attachAutoCleanup(c.cleaner, c)
	}

	c.init()
	return c
}

func (c *SimpleCache[K, V]) lock() {
	if !c.nopLocker {
		c.mu.Lock()
	}
}

func (c *SimpleCache[K, V]) unlock() {
	if !c.nopLocker {
		c.mu.Unlock()
	}
}

func (c *SimpleCache[K, V]) rlock() {
	if !c.nopLocker {
		c.mu.RLock()
	}
}

func (c *SimpleCache[K, V]) runlock() {
	if !c.nopLocker {
		c.mu.RUnlock()
	}
}

func (c *SimpleCache[K, V]) init() {
	if c.size <= 0 {
		c.items = make(map[K]*simpleItem[K, V])
	} else {
		c.items = make(map[K]*simpleItem[K, V], c.size)
	}
}

// Set a new key-value pair
func (c *SimpleCache[K, V]) Set(key K, value V) error {
	return c.SetWithExpire(key, value, c.expiration)
}

// SetWithExpire set a new key-value pair with an expiration time
func (c *SimpleCache[K, V]) SetWithExpire(key K, value V, expiration time.Duration) error {
	c.lock()
	defer c.unlock()
	return c.setWithExpire(key, value, expiration)
}

// SetIfAbsent inserts key-value only if key is absent or expired.
func (c *SimpleCache[K, V]) SetIfAbsent(key K, value V) bool {
	return c.SetIfAbsentWithExpire(key, value, c.expiration)
}

// SetIfAbsentWithExpire inserts key-value with expiration only if key is absent or expired.
func (c *SimpleCache[K, V]) SetIfAbsentWithExpire(key K, value V, expiration time.Duration) bool {
	c.lock()
	defer c.unlock()
	if item, ok := c.items[key]; ok {
		if item.expiration == 0 || item.expiration >= c.nowNano() {
			return false
		}
		c.removeItem(key, item)
	}
	_ = c.setWithExpire(key, value, expiration)
	return true
}

// SetMany inserts or updates all key-value pairs using the cache's default expiration.
func (c *SimpleCache[K, V]) SetMany(items map[K]V) {
	if len(items) == 0 {
		return
	}
	c.lock()
	defer c.unlock()
	for k, v := range items {
		_ = c.setWithExpire(k, v, c.expiration)
	}
}

func (c *SimpleCache[K, V]) setWithExpire(key K, value V, expiration time.Duration) error {
	// Check for existing item
	item, ok := c.items[key]
	if ok {
		item.value = value
		item.expiration = c.calcExpiration(expiration)
		c.updateExpiration(key, &item.elem, item.expiration)
	} else {
		// Verify size not exceeded and reuse evicted item if possible
		var recycled *simpleItem[K, V]
		if (len(c.items) >= c.size) && c.size > 0 {
			recycled = c.evictOne()
		}
		if recycled != nil {
			item = recycled
			item.value = value
			item.expiration = c.calcExpiration(expiration)
		} else {
			item = &simpleItem[K, V]{
				value:      value,
				expiration: c.calcExpiration(expiration),
			}
		}
		c.updateExpiration(key, &item.elem, item.expiration)
		c.items[key] = item
	}

	if c.addedFunc != nil {
		c.addedFunc(key, value)
	}

	return nil
}

// Get a value from cache pool using key if it exists.
// If it does not exists key and has LoaderFunc,
// generate a value using `LoaderFunc` method returns value.
func (c *SimpleCache[K, V]) Get(ctx context.Context, key K) (V, error) {
	v, err := c.getValue(key, false, c.autoRenewal)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		return c.getWithLoader(ctx, key, c.autoRenewal)
	}
	return v, err
}

// GetIfPresent gets a value from cache pool using key if it exists.
// If it does not exists key, returns ErrKeyNotFound.
func (c *SimpleCache[K, V]) GetIfPresent(ctx context.Context, key K) (V, error) {
	return c.getValue(key, false, c.autoRenewal)
}

// GetOrLoad returns the value for key if present; otherwise invokes loader
// (deduplicated via singleflight) to load and cache the value.
func (c *SimpleCache[K, V]) GetOrLoad(ctx context.Context, key K, loader LoaderFunc[K, V]) (V, error) {
	v, err := c.getValue(key, false, c.autoRenewal)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		if loader == nil {
			var zero V
			return zero, ErrKeyNotFound
		}
		return c.loadWith(ctx, key, c.autoRenewal, func(ctx context.Context, k K) (V, time.Duration, error) {
			val, err := loader(ctx, k)
			return val, 0, err
		})
	}
	return v, err
}

// GetAndRemove atomically retrieves and deletes key if present and unexpired.
func (c *SimpleCache[K, V]) GetAndRemove(key K) (V, error) {
	v, ok := c.getAndRemoveLocked(key)
	if ok {
		if !c.disableStats {
			c.stats.incrHitCount()
		}
		return v, nil
	}
	if !c.disableStats {
		c.stats.incrMissCount()
	}
	return v, ErrKeyNotFound
}

func (c *SimpleCache[K, V]) getAndRemoveLocked(key K) (V, bool) {
	c.lock()
	defer c.unlock()
	item, ok := c.items[key]
	if ok {
		if item.expiration == 0 || item.expiration >= c.nowNano() {
			v := item.value
			c.removeItem(key, item)
			return v, true
		}
		c.removeItem(key, item)
	}
	var zero V
	return zero, false
}

// GetMany returns a map of all present, unexpired entries for the given keys.
func (c *SimpleCache[K, V]) GetMany(keys []K) map[K]V {
	res := make(map[K]V, len(keys))
	if len(keys) == 0 {
		return res
	}
	c.getManyInto(keys, res)
	return res
}

func (c *SimpleCache[K, V]) getManyInto(keys []K, res map[K]V) {
	var hits, misses uint64
	if !(c.autoRenewal && c.expiration > 0) {
		hits, misses = c.getManyRLocked(keys, res)
	} else {
		hits, misses = c.getManyLocked(keys, res)
	}
	if !c.disableStats {
		if hits > 0 {
			c.stats.addHitCount(hits)
		}
		if misses > 0 {
			c.stats.addMissCount(misses)
		}
	}
}

func (c *SimpleCache[K, V]) getManyRLocked(keys []K, res map[K]V) (hits, misses uint64) {
	c.rlock()
	defer c.runlock()
	var now int64
	for _, key := range keys {
		item, ok := c.items[key]
		if !ok {
			misses++
			continue
		}
		if item.expiration != 0 {
			if now == 0 {
				now = c.nowNano()
			}
			if item.expiration < now {
				misses++
				continue
			}
		}
		res[key] = item.value
		hits++
	}
	return
}

func (c *SimpleCache[K, V]) getManyLocked(keys []K, res map[K]V) (hits, misses uint64) {
	c.lock()
	defer c.unlock()
	now := c.nowNano()
	for _, key := range keys {
		item, ok := c.items[key]
		if !ok {
			misses++
			continue
		}
		if item.expiration != 0 && item.expiration < now {
			c.removeItem(key, item)
			misses++
			continue
		}
		item.expiration = c.addExpiration(now, c.expiration)
		c.updateExpiration(key, &item.elem, item.expiration)
		res[key] = item.value
		hits++
	}
	return
}

// All returns an iterator over all unexpired key-value pairs in the cache.
func (c *SimpleCache[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		c.rlock()
		defer c.runlock()
		now := c.nowNano()
		for k, item := range c.items {
			if item.expiration == 0 || item.expiration >= now {
				if !yield(k, item.value) {
					return
				}
			}
		}
	}
}

// Touch updates the expiration time of an existing key.
// If the key is not present in the cache and the cache has LoaderFunc,
// invoke the `LoaderFunc` function and inserts the key-value pair in the cache.
// If the key is not present in the cache and the cache does not have a LoaderFunc,
// return ErrKeyNotFound.
func (c *SimpleCache[K, V]) Touch(ctx context.Context, key K) error {
	_, err := c.getValue(key, false, true)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		_, err = c.getWithLoader(ctx, key, true)
	}
	return err
}

// Compact clear expired items
func (c *SimpleCache[K, V]) Compact() (n int) {
	c.lock()
	defer c.unlock()
	now := c.nowNano()
	for !c.expirations.IsEmpty() {
		item := c.expirations.Peek()
		if now <= item.Priority {
			break
		}
		if c.remove(item.Value) != nil {
			n++
		} else {
			c.expirations.Pop()
		}
	}
	return
}

func (c *SimpleCache[K, V]) runAutoCleanup(gen uint64) {
	if !c.cleaner.beginRun(gen) {
		return
	}
	for c.compactBatch(cleanupBatchSize) {
		runtime.Gosched()
	}
}

func (c *SimpleCache[K, V]) compactBatch(limit int) bool {
	c.lock()
	defer c.unlock()
	now := c.nowNano()
	removed := 0
	for removed < limit && !c.expirations.IsEmpty() {
		item := c.expirations.Peek()
		if now <= item.Priority {
			break
		}
		if c.remove(item.Value) != nil {
			removed++
		} else {
			c.expirations.Pop()
		}
	}
	if !c.expirations.IsEmpty() && now > c.expirations.Peek().Priority {
		return true
	}
	var nextExp int64
	if !c.expirations.IsEmpty() {
		nextExp = c.expirations.Peek().Priority
	}
	c.cleaner.finishRun(nextExp, now, c.cleanupInterval, c.cleanupCallback)
	return false
}

func (c *SimpleCache[K, V]) getValue(key K, onLoad, renewal bool) (V, error) {
	if !(renewal && c.expiration > 0) {
		v, state := c.getValueRLocked(key)
		switch state {
		case 1: // hit
			if !onLoad && !c.disableStats {
				c.stats.incrHitCount()
			}
			return v, nil
		case 0: // miss
			if !onLoad && !c.disableStats {
				c.stats.incrMissCount()
			}
			return v, ErrKeyNotFound
		}
		// state == 2: appeared expired under RLock; upgrade to Lock to remove.
	}

	v, ok := c.getValueLocked(key, renewal)
	if ok {
		if !onLoad && !c.disableStats {
			c.stats.incrHitCount()
		}
		return v, nil
	}
	if !onLoad && !c.disableStats {
		c.stats.incrMissCount()
	}
	return v, ErrKeyNotFound
}

func (c *SimpleCache[K, V]) getValueRLocked(key K) (V, uint8) {
	c.rlock()
	defer c.runlock()
	item, ok := c.items[key]
	if !ok {
		var zero V
		return zero, 0
	}
	if item.expiration == 0 || item.expiration >= c.nowNano() {
		return item.value, 1
	}
	var zero V
	return zero, 2
}

func (c *SimpleCache[K, V]) getValueLocked(key K, renewal bool) (V, bool) {
	c.lock()
	defer c.unlock()
	item, ok := c.items[key]
	if ok {
		var now int64
		expired := false
		if item.expiration != 0 {
			now = c.nowNano()
			expired = item.expiration < now
		}
		if !expired {
			v := item.value
			if renewal && c.expiration > 0 {
				if now == 0 {
					now = c.nowNano()
				}
				item.expiration = c.addExpiration(now, c.expiration)
				c.updateExpiration(key, &item.elem, item.expiration)
			}
			return v, true
		}
		c.removeItem(key, item)
	}
	var zero V
	return zero, false
}

func (c *SimpleCache[K, V]) getWithLoader(ctx context.Context, key K, renewal bool) (V, error) {
	if c.loaderExpireFunc == nil {
		var zero V
		return zero, ErrKeyNotFound
	}
	return c.loadWith(ctx, key, renewal, c.loaderExpireFunc)
}

func (c *SimpleCache[K, V]) loadWith(ctx context.Context, key K, renewal bool, loader LoaderExpireFunc[K, V]) (V, error) {
	return c.load(ctx, key, renewal, loader, func(val V, expiration time.Duration) (V, error) {
		c.lock()
		defer c.unlock()
		e := c.setWithExpire(key, val, expiration)
		return val, e
	})
}

func (c *SimpleCache[K, V]) evictOne() *simpleItem[K, V] {
	// First try to evict an already-expired item from the priority queue.
	if !c.expirations.IsEmpty() {
		now := c.nowNano()
		for !c.expirations.IsEmpty() {
			elem := c.expirations.Peek()
			if now <= elem.Priority {
				break
			}
			if item := c.remove(elem.Value); item != nil {
				return item
			}
			c.expirations.Pop()
		}
	}

	// Evict an arbitrary item if no expired item was found.
	for key, item := range c.items {
		return c.removeItem(key, item)
	}
	return nil
}

// Has checks if key exists in cache
func (c *SimpleCache[K, V]) Has(key K) bool {
	c.rlock()
	defer c.runlock()
	item, ok := c.items[key]
	if !ok {
		return false
	}
	return item.expiration == 0 || item.expiration >= c.nowNano()
}

// Remove removes the provided key from the cache.
func (c *SimpleCache[K, V]) Remove(key K) bool {
	c.lock()
	defer c.unlock()

	return c.remove(key) != nil
}

func (c *SimpleCache[K, V]) remove(key K) *simpleItem[K, V] {
	if item, ok := c.items[key]; ok {
		return c.removeItem(key, item)
	}
	return nil
}

func (c *SimpleCache[K, V]) removeItem(key K, item *simpleItem[K, V]) *simpleItem[K, V] {
	delete(c.items, key)
	if item.elem.InQueue() {
		c.expirations.Remove(&item.elem)
	}
	if c.evictedFunc != nil {
		c.evictedFunc(key, item.value)
	}

	var zero V
	var zeroKey K
	item.value = zero
	item.elem.Value = zeroKey
	item.elem.Priority = 0
	return item
}

// Keys returns a slice of the keys in the cache.
func (c *SimpleCache[K, V]) Keys() []K {
	c.rlock()
	defer c.runlock()
	now := c.nowNano()
	keys := make([]K, 0, len(c.items))
	for k, item := range c.items {
		if item.expiration == 0 || item.expiration >= now {
			keys = append(keys, k)
		}
	}
	return keys
}

// Len returns the number of items in the cache.
func (c *SimpleCache[K, V]) Len() int {
	c.rlock()
	defer c.runlock()
	return len(c.items)
}

// Clear removes all key-value pairs from the cache
func (c *SimpleCache[K, V]) Clear() {
	c.lock()
	defer c.unlock()

	var zero V
	var zeroKey K
	for key, item := range c.items {
		if c.purgeVisitorFunc != nil {
			c.purgeVisitorFunc(key, item.value)
		}

		item.value = zero
		item.elem.Value = zeroKey
	}
	c.expirations.Reset()
	if c.cleaner != nil {
		c.cleaner.cancel()
	}

	c.init()
}

type simpleItem[K comparable, V any] struct {
	value      V
	expiration int64
	elem       pqueue.Elem[K]
}
