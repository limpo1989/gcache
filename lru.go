package gcache

import (
	"context"
	"errors"
	"iter"
	"runtime"
	"time"

	"github.com/limpo1989/gcache/internal/pqueue"
)

// LRUCache discards the least recently used items first.
type LRUCache[K comparable, V any] struct {
	baseCache[K, V]
	mu    paddedMutex
	items map[K]*lruItem[K, V]
	head  *lruItem[K, V] // most recently used
	tail  *lruItem[K, V] // least recently used
}

func newLRUCache[K comparable, V any](cb *CacheBuilder[K, V], size int) *LRUCache[K, V] {
	c := &LRUCache[K, V]{}
	buildCache(&c.baseCache, cb, size)
	c.fetch = c.getValue
	if c.cleaner != nil {
		c.cleanupCallback = attachAutoCleanup(c.cleaner, c)
	}

	c.init()
	return c
}

func (c *LRUCache[K, V]) lock() {
	if !c.nopLocker {
		c.mu.Lock()
	}
}

func (c *LRUCache[K, V]) unlock() {
	if !c.nopLocker {
		c.mu.Unlock()
	}
}

func (c *LRUCache[K, V]) init() {
	c.head = nil
	c.tail = nil
	c.items = make(map[K]*lruItem[K, V], c.size)
}

func (c *LRUCache[K, V]) pushFront(item *lruItem[K, V]) {
	item.prev = nil
	item.next = c.head
	if c.head != nil {
		c.head.prev = item
	} else {
		c.tail = item
	}
	c.head = item
}

func (c *LRUCache[K, V]) moveToFront(item *lruItem[K, V]) {
	if c.head == item {
		return
	}
	item.prev.next = item.next
	if item.next != nil {
		item.next.prev = item.prev
	} else {
		c.tail = item.prev
	}
	item.prev = nil
	item.next = c.head
	c.head.prev = item
	c.head = item
}

func (c *LRUCache[K, V]) unlink(item *lruItem[K, V]) {
	if item.prev != nil {
		item.prev.next = item.next
	} else {
		c.head = item.next
	}
	if item.next != nil {
		item.next.prev = item.prev
	} else {
		c.tail = item.prev
	}
	item.prev = nil
	item.next = nil
}

func (c *LRUCache[K, V]) setWithExpire(key K, value V, expiration time.Duration) error {
	// Check for existing item
	if item, ok := c.items[key]; ok {
		c.moveToFront(item)
		item.value = value
		item.expiration = c.calcExpiration(expiration)
		c.updateExpiration(key, &item.elem, item.expiration)
	} else {
		// Verify size not exceeded and reuse evicted node if possible
		var item *lruItem[K, V]
		if len(c.items) >= c.size && c.tail != nil {
			item = c.tail
			c.removeItem(item)
			item.key = key
			item.value = value
			item.expiration = c.calcExpiration(expiration)
		} else {
			item = &lruItem[K, V]{
				key:        key,
				value:      value,
				expiration: c.calcExpiration(expiration),
			}
		}
		c.updateExpiration(key, &item.elem, item.expiration)
		c.pushFront(item)
		c.items[key] = item
	}

	if c.addedFunc != nil {
		c.addedFunc(key, value)
	}

	return nil
}

// Set a new key-value pair
func (c *LRUCache[K, V]) Set(key K, value V) error {
	return c.SetWithExpire(key, value, c.expiration)
}

// SetWithExpire a new key-value pair with an expiration time
func (c *LRUCache[K, V]) SetWithExpire(key K, value V, expiration time.Duration) error {
	c.lock()
	defer c.unlock()
	return c.setWithExpire(key, value, expiration)
}

// SetIfAbsent inserts key-value only if key is absent or expired.
func (c *LRUCache[K, V]) SetIfAbsent(key K, value V) bool {
	return c.SetIfAbsentWithExpire(key, value, c.expiration)
}

// SetIfAbsentWithExpire inserts key-value with expiration only if key is absent or expired.
func (c *LRUCache[K, V]) SetIfAbsentWithExpire(key K, value V, expiration time.Duration) bool {
	c.lock()
	defer c.unlock()
	if item, ok := c.items[key]; ok {
		if item.expiration == 0 || item.expiration >= c.nowNano() {
			return false
		}
		c.removeItem(item)
	}
	_ = c.setWithExpire(key, value, expiration)
	return true
}

// SetMany inserts or updates all key-value pairs using the cache's default expiration.
func (c *LRUCache[K, V]) SetMany(items map[K]V) {
	if len(items) == 0 {
		return
	}
	c.lock()
	defer c.unlock()
	for k, v := range items {
		_ = c.setWithExpire(k, v, c.expiration)
	}
}

// Get a value from cache pool using key if it exists.
// If it does not exists key and has LoaderFunc,
// generate a value using `LoaderFunc` method returns value.
func (c *LRUCache[K, V]) Get(ctx context.Context, key K) (V, error) {
	v, err := c.getValue(key, false, c.autoRenewal)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		return c.getWithLoader(ctx, key, c.autoRenewal)
	}
	return v, err
}

// GetIfPresent gets a value from cache pool using key if it exists.
// If it does not exists key, returns ErrKeyNotFound.
func (c *LRUCache[K, V]) GetIfPresent(ctx context.Context, key K) (V, error) {
	return c.getValue(key, false, c.autoRenewal)
}

// GetOrLoad returns the value for key if present; otherwise invokes loader
// (deduplicated via singleflight) to load and cache the value.
func (c *LRUCache[K, V]) GetOrLoad(ctx context.Context, key K, loader LoaderFunc[K, V]) (V, error) {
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
func (c *LRUCache[K, V]) GetAndRemove(key K) (V, error) {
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

func (c *LRUCache[K, V]) getAndRemoveLocked(key K) (V, bool) {
	c.lock()
	defer c.unlock()
	item, ok := c.items[key]
	if ok {
		if item.expiration == 0 || item.expiration >= c.nowNano() {
			v := item.value
			c.removeItem(item)
			return v, true
		}
		c.removeItem(item)
	}
	var zero V
	return zero, false
}

// GetMany returns a map of all present, unexpired entries for the given keys.
func (c *LRUCache[K, V]) GetMany(keys []K) map[K]V {
	res := make(map[K]V, len(keys))
	if len(keys) == 0 {
		return res
	}
	c.getManyInto(keys, res)
	return res
}

func (c *LRUCache[K, V]) getManyInto(keys []K, res map[K]V) {
	hits, misses := c.getManyLocked(keys, res)
	if !c.disableStats {
		if hits > 0 {
			c.stats.addHitCount(hits)
		}
		if misses > 0 {
			c.stats.addMissCount(misses)
		}
	}
}

func (c *LRUCache[K, V]) getManyLocked(keys []K, res map[K]V) (hits, misses uint64) {
	c.lock()
	defer c.unlock()
	var now int64
	renew := c.autoRenewal && c.expiration > 0
	for _, key := range keys {
		it, ok := c.items[key]
		if !ok {
			misses++
			continue
		}
		if it.expiration != 0 {
			if now == 0 {
				now = c.nowNano()
			}
			if it.expiration < now {
				c.removeItem(it)
				misses++
				continue
			}
		}
		c.moveToFront(it)
		if renew {
			if now == 0 {
				now = c.nowNano()
			}
			it.expiration = c.addExpiration(now, c.expiration)
			c.updateExpiration(key, &it.elem, it.expiration)
		}
		res[key] = it.value
		hits++
	}
	return
}

// All returns an iterator over all unexpired key-value pairs in the cache.
func (c *LRUCache[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		c.lock()
		defer c.unlock()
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
func (c *LRUCache[K, V]) Touch(ctx context.Context, key K) error {
	_, err := c.getValue(key, false, true)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		_, err = c.getWithLoader(ctx, key, true)
	}
	return err
}

// Compact clear expired items
func (c *LRUCache[K, V]) Compact() (n int) {
	c.lock()
	defer c.unlock()
	now := c.nowNano()
	for !c.expirations.IsEmpty() {
		item := c.expirations.Peek()
		if now <= item.Priority {
			break
		}
		if c.remove(item.Value) {
			n++
		} else {
			c.expirations.Pop()
		}
	}
	return
}

func (c *LRUCache[K, V]) runAutoCleanup(gen uint64) {
	if !c.cleaner.beginRun(gen) {
		return
	}
	for c.compactBatch(cleanupBatchSize) {
		runtime.Gosched()
	}
}

func (c *LRUCache[K, V]) compactBatch(limit int) bool {
	c.lock()
	defer c.unlock()
	now := c.nowNano()
	removed := 0
	for removed < limit && !c.expirations.IsEmpty() {
		item := c.expirations.Peek()
		if now <= item.Priority {
			break
		}
		if c.remove(item.Value) {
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

func (c *LRUCache[K, V]) getValue(key K, onLoad, renewal bool) (V, error) {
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

func (c *LRUCache[K, V]) getValueLocked(key K, renewal bool) (V, bool) {
	c.lock()
	defer c.unlock()
	it, ok := c.items[key]
	if ok {
		var now int64
		expired := false
		if it.expiration != 0 {
			now = c.nowNano()
			expired = it.expiration < now
		}
		if !expired {
			c.moveToFront(it)
			v := it.value
			if renewal && c.expiration > 0 {
				if now == 0 {
					now = c.nowNano()
				}
				it.expiration = c.addExpiration(now, c.expiration)
				c.updateExpiration(key, &it.elem, it.expiration)
			}
			return v, true
		}
		c.removeItem(it)
	}
	var zero V
	return zero, false
}

func (c *LRUCache[K, V]) getWithLoader(ctx context.Context, key K, renewal bool) (V, error) {
	if c.loaderExpireFunc == nil {
		var zero V
		return zero, ErrKeyNotFound
	}
	return c.loadWith(ctx, key, renewal, c.loaderExpireFunc)
}

func (c *LRUCache[K, V]) loadWith(ctx context.Context, key K, renewal bool, loader LoaderExpireFunc[K, V]) (V, error) {
	return c.load(ctx, key, renewal, loader, func(val V, expiration time.Duration) (V, error) {
		c.lock()
		defer c.unlock()
		e := c.setWithExpire(key, val, expiration)
		return val, e
	})
}

// Has checks if key exists in cache
func (c *LRUCache[K, V]) Has(key K) bool {
	c.lock()
	defer c.unlock()
	item, ok := c.items[key]
	if !ok {
		return false
	}
	return item.expiration == 0 || item.expiration >= c.nowNano()
}

// Remove removes the provided key from the cache.
func (c *LRUCache[K, V]) Remove(key K) bool {
	c.lock()
	defer c.unlock()

	return c.remove(key)
}

func (c *LRUCache[K, V]) remove(key K) bool {
	if item, ok := c.items[key]; ok {
		c.removeItem(item)
		return true
	}
	return false
}

func (c *LRUCache[K, V]) removeItem(item *lruItem[K, V]) {
	c.unlink(item)
	delete(c.items, item.key)
	if item.elem.InQueue() {
		c.expirations.Remove(&item.elem)
	}
	if c.evictedFunc != nil {
		c.evictedFunc(item.key, item.value)
	}
	var zero V
	var zeroKey K
	item.key = zeroKey
	item.value = zero
	item.elem.Value = zeroKey
	item.elem.Priority = 0
}

// Keys returns a slice of the keys in the cache.
func (c *LRUCache[K, V]) Keys() []K {
	c.lock()
	defer c.unlock()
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
func (c *LRUCache[K, V]) Len() int {
	c.lock()
	defer c.unlock()
	return len(c.items)
}

// Clear removes all key-value pairs from the cache
func (c *LRUCache[K, V]) Clear() {
	c.lock()
	defer c.unlock()

	var zero V
	var zeroKey K
	for key, it := range c.items {
		if c.purgeVisitorFunc != nil {
			c.purgeVisitorFunc(key, it.value)
		}

		it.key = zeroKey
		it.value = zero
		it.elem.Value = zeroKey
		it.prev = nil
		it.next = nil
	}
	c.expirations.Reset()
	if c.cleaner != nil {
		c.cleaner.cancel()
	}

	c.init()
}

type lruItem[K comparable, V any] struct {
	key        K
	value      V
	expiration int64
	elem       pqueue.Elem[K]
	prev       *lruItem[K, V]
	next       *lruItem[K, V]
}
