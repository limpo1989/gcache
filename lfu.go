package gcache

import (
	"container/list"
	"context"
	"errors"
	"iter"
	"math"
	"runtime"
	"time"

	"github.com/limpo1989/gcache/internal/pqueue"
)

// LFUCache discards the least frequently used items first.
type LFUCache[K comparable, V any] struct {
	baseCache[K, V]
	mu       paddedMutex
	items    map[K]*lfuItem[K, V]
	freqList *list.List // list for *freqEntry[K, V]
}

type lfuItem[K comparable, V any] struct {
	key         K
	value       V
	freqElement *list.Element
	expiration  int64
	elem        pqueue.Elem[K]
	prev        *lfuItem[K, V]
	next        *lfuItem[K, V]
}

type freqEntry[K comparable, V any] struct {
	freq  uint
	head  *lfuItem[K, V]
	tail  *lfuItem[K, V]
	count int
}

func (fe *freqEntry[K, V]) pushFront(item *lfuItem[K, V]) {
	item.prev = nil
	item.next = fe.head
	if fe.head != nil {
		fe.head.prev = item
	} else {
		fe.tail = item
	}
	fe.head = item
	fe.count++
}

func (fe *freqEntry[K, V]) remove(item *lfuItem[K, V]) {
	if item.prev != nil {
		item.prev.next = item.next
	} else {
		fe.head = item.next
	}
	if item.next != nil {
		item.next.prev = item.prev
	} else {
		fe.tail = item.prev
	}
	item.prev = nil
	item.next = nil
	fe.count--
}

func newLFUCache[K comparable, V any](cb *CacheBuilder[K, V], size int) *LFUCache[K, V] {
	c := &LFUCache[K, V]{}
	buildCache(&c.baseCache, cb, size)
	c.fetch = c.getValue
	if c.cleaner != nil {
		c.cleanupCallback = attachAutoCleanup(c.cleaner, c)
	}

	c.init()
	return c
}

func (c *LFUCache[K, V]) lock() {
	if !c.nopLocker {
		c.mu.Lock()
	}
}

func (c *LFUCache[K, V]) unlock() {
	if !c.nopLocker {
		c.mu.Unlock()
	}
}

func (c *LFUCache[K, V]) init() {
	c.freqList = list.New()
	c.items = make(map[K]*lfuItem[K, V], c.size)
	c.freqList.PushFront(&freqEntry[K, V]{freq: 0})
}

// Set a new key-value pair
func (c *LFUCache[K, V]) Set(key K, value V) error {
	return c.SetWithExpire(key, value, c.expiration)
}

// SetWithExpire a new key-value pair with an expiration time
func (c *LFUCache[K, V]) SetWithExpire(key K, value V, expiration time.Duration) error {
	c.lock()
	defer c.unlock()
	return c.setWithExpire(key, value, expiration)
}

// SetIfAbsent inserts key-value only if key is absent or expired.
func (c *LFUCache[K, V]) SetIfAbsent(key K, value V) bool {
	return c.SetIfAbsentWithExpire(key, value, c.expiration)
}

// SetIfAbsentWithExpire inserts key-value with expiration only if key is absent or expired.
func (c *LFUCache[K, V]) SetIfAbsentWithExpire(key K, value V, expiration time.Duration) bool {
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
func (c *LFUCache[K, V]) SetMany(items map[K]V) {
	if len(items) == 0 {
		return
	}
	c.lock()
	defer c.unlock()
	for k, v := range items {
		_ = c.setWithExpire(k, v, c.expiration)
	}
}

func (c *LFUCache[K, V]) setWithExpire(key K, value V, expiration time.Duration) error {
	// Check for existing item
	item, ok := c.items[key]
	if ok {
		item.value = value
		item.expiration = c.calcExpiration(expiration)
		c.updateExpiration(key, &item.elem, item.expiration)
	} else {
		// Verify size not exceeded and reuse evicted item if possible
		var recycled *lfuItem[K, V]
		if len(c.items) >= c.size {
			recycled = c.evictOne()
		}
		if recycled != nil {
			item = recycled
			item.key = key
			item.value = value
			item.expiration = c.calcExpiration(expiration)
		} else {
			item = &lfuItem[K, V]{
				key:        key,
				value:      value,
				expiration: c.calcExpiration(expiration),
			}
		}
		c.updateExpiration(key, &item.elem, item.expiration)
		el := c.freqList.Front()
		fe := el.Value.(*freqEntry[K, V])
		fe.pushFront(item)

		item.freqElement = el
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
func (c *LFUCache[K, V]) Get(ctx context.Context, key K) (V, error) {
	v, err := c.getValue(key, false, c.autoRenewal)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		return c.getWithLoader(ctx, key, c.autoRenewal)
	}
	return v, err
}

// GetIfPresent gets a value from cache pool using key if it exists.
// If it does not exists key, returns ErrKeyNotFound.
func (c *LFUCache[K, V]) GetIfPresent(ctx context.Context, key K) (V, error) {
	return c.getValue(key, false, c.autoRenewal)
}

// GetOrLoad returns the value for key if present; otherwise invokes loader
// (deduplicated via singleflight) to load and cache the value.
func (c *LFUCache[K, V]) GetOrLoad(ctx context.Context, key K, loader LoaderFunc[K, V]) (V, error) {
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
func (c *LFUCache[K, V]) GetAndRemove(key K) (V, error) {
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

func (c *LFUCache[K, V]) getAndRemoveLocked(key K) (V, bool) {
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
func (c *LFUCache[K, V]) GetMany(keys []K) map[K]V {
	res := make(map[K]V, len(keys))
	if len(keys) == 0 {
		return res
	}
	c.getManyInto(keys, res)
	return res
}

func (c *LFUCache[K, V]) getManyInto(keys []K, res map[K]V) {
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

func (c *LFUCache[K, V]) getManyLocked(keys []K, res map[K]V) (hits, misses uint64) {
	c.lock()
	defer c.unlock()
	var now int64
	renew := c.autoRenewal && c.expiration > 0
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
				c.removeItem(item)
				misses++
				continue
			}
		}
		c.increment(item)
		if renew {
			if now == 0 {
				now = c.nowNano()
			}
			item.expiration = c.addExpiration(now, c.expiration)
			c.updateExpiration(key, &item.elem, item.expiration)
		}
		res[key] = item.value
		hits++
	}
	return
}

// All returns an iterator over all unexpired key-value pairs in the cache.
func (c *LFUCache[K, V]) All() iter.Seq2[K, V] {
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
func (c *LFUCache[K, V]) Touch(ctx context.Context, key K) error {
	_, err := c.getValue(key, false, true)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		_, err = c.getWithLoader(ctx, key, true)
	}
	return err
}

// Compact clear expired items
func (c *LFUCache[K, V]) Compact() (n int) {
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

func (c *LFUCache[K, V]) runAutoCleanup(gen uint64) {
	if !c.cleaner.beginRun(gen) {
		return
	}
	for c.compactBatch(cleanupBatchSize) {
		runtime.Gosched()
	}
}

func (c *LFUCache[K, V]) compactBatch(limit int) bool {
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

func (c *LFUCache[K, V]) getValue(key K, onLoad, renewal bool) (V, error) {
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

func (c *LFUCache[K, V]) getValueLocked(key K, renewal bool) (V, bool) {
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
			c.increment(item)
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
		c.removeItem(item)
	}
	var zero V
	return zero, false
}

func (c *LFUCache[K, V]) getWithLoader(ctx context.Context, key K, renewal bool) (V, error) {
	if c.loaderExpireFunc == nil {
		var zero V
		return zero, ErrKeyNotFound
	}
	return c.loadWith(ctx, key, renewal, c.loaderExpireFunc)
}

func (c *LFUCache[K, V]) loadWith(ctx context.Context, key K, renewal bool, loader LoaderExpireFunc[K, V]) (V, error) {
	return c.load(ctx, key, renewal, loader, func(val V, expiration time.Duration) (V, error) {
		c.lock()
		defer c.unlock()
		e := c.setWithExpire(key, val, expiration)
		return val, e
	})
}

func (c *LFUCache[K, V]) increment(item *lfuItem[K, V]) {
	currentFreqElement := item.freqElement
	currentFreqEntry := currentFreqElement.Value.(*freqEntry[K, V])
	currentFreqEntry.remove(item)
	if currentFreqEntry.freq == math.MaxUint {
		currentFreqEntry.pushFront(item)
		return
	}
	nextFreq := currentFreqEntry.freq + 1

	// a boolean whether reuse the empty current entry
	removable := isRemovableFreqEntry(currentFreqEntry)

	// insert item into a valid entry
	nextFreqElement := currentFreqElement.Next()
	switch {
	case nextFreqElement == nil || nextFreqElement.Value.(*freqEntry[K, V]).freq > nextFreq:
		if removable {
			currentFreqEntry.freq = nextFreq
			nextFreqElement = currentFreqElement
		} else {
			nextFreqElement = c.freqList.InsertAfter(&freqEntry[K, V]{freq: nextFreq}, currentFreqElement)
		}
	case nextFreqElement.Value.(*freqEntry[K, V]).freq == nextFreq:
		if removable {
			c.freqList.Remove(currentFreqElement)
		}
	default:
		panic("unreachable")
	}
	nextFreqElement.Value.(*freqEntry[K, V]).pushFront(item)
	item.freqElement = nextFreqElement
}

func (c *LFUCache[K, V]) evictOne() *lfuItem[K, V] {
	for entry := c.freqList.Front(); entry != nil; entry = entry.Next() {
		fe := entry.Value.(*freqEntry[K, V])
		if fe.tail != nil {
			item := fe.tail
			c.removeItem(item)
			return item
		}
	}
	return nil
}

// evict removes the least frequent items from the cache.
func (c *LFUCache[K, V]) evict(count int) {
	for entry := c.freqList.Front(); entry != nil && count > 0; {
		nextEntry := entry.Next()
		fe := entry.Value.(*freqEntry[K, V])
		for item := fe.tail; item != nil && count > 0; {
			prevItem := item.prev
			c.removeItem(item)
			count--
			item = prevItem
		}
		entry = nextEntry
	}
}

// Has checks if key exists in cache
func (c *LFUCache[K, V]) Has(key K) bool {
	c.lock()
	defer c.unlock()
	item, ok := c.items[key]
	if !ok {
		return false
	}
	return item.expiration == 0 || item.expiration >= c.nowNano()
}

// Remove removes the provided key from the cache.
func (c *LFUCache[K, V]) Remove(key K) bool {
	c.lock()
	defer c.unlock()

	return c.remove(key)
}

func (c *LFUCache[K, V]) remove(key K) bool {
	if item, ok := c.items[key]; ok {
		c.removeItem(item)
		return true
	}
	return false
}

// removeItem is used to remove a given item from the cache
func (c *LFUCache[K, V]) removeItem(item *lfuItem[K, V]) {
	entry := item.freqElement.Value.(*freqEntry[K, V])
	delete(c.items, item.key)
	entry.remove(item)
	if isRemovableFreqEntry(entry) {
		c.freqList.Remove(item.freqElement)
	}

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
	item.freqElement = nil
	item.elem.Value = zeroKey
	item.elem.Priority = 0
}

// Keys returns a slice of the keys in the cache.
func (c *LFUCache[K, V]) Keys() []K {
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
func (c *LFUCache[K, V]) Len() int {
	c.lock()
	defer c.unlock()
	return len(c.items)
}

// Clear removes all key-value pairs from the cache
func (c *LFUCache[K, V]) Clear() {
	c.lock()
	defer c.unlock()

	var zero V
	var zeroKey K
	for key, item := range c.items {
		if c.purgeVisitorFunc != nil {
			c.purgeVisitorFunc(key, item.value)
		}

		item.key = zeroKey
		item.value = zero
		item.freqElement = nil
		item.elem.Value = zeroKey
		item.prev = nil
		item.next = nil
	}
	c.expirations.Reset()
	if c.cleaner != nil {
		c.cleaner.cancel()
	}

	c.init()
}

func isRemovableFreqEntry[K comparable, V any](entry *freqEntry[K, V]) bool {
	return entry.freq != 0 && entry.count == 0
}
