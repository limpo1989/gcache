package gcache

import (
	"context"
	"errors"
	"hash/maphash"
	"iter"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/limpo1989/gcache/internal/pqueue"
)

const (
	s3QueueNone uint8 = iota
	s3QueueSmall
	s3QueueMain
)

const s3MaxFreq = 3

// S3FIFOCache implements the S3-FIFO (SOSP'23) eviction policy using Small, Main,
// and Ghost FIFO queues with 2-bit per-item frequency counters. Read hits only
// update an atomic counter under RLock without mutating linked lists, providing
// scan resistance and high multi-core read scalability.
type S3FIFOCache[K comparable, V any] struct {
	baseCache[K, V]
	mu       paddedRWMutex
	items    map[K]*s3fifoItem[K, V]
	small    s3fifoList[K, V]
	main     s3fifoList[K, V]
	ghost    s3GhostQueue
	smallCap int
	mainCap  int
	seed     maphash.Seed
}

func newS3FIFOCache[K comparable, V any](cb *CacheBuilder[K, V], size int) *S3FIFOCache[K, V] {
	c := &S3FIFOCache[K, V]{
		seed: maphash.MakeSeed(),
	}
	buildCache(&c.baseCache, cb, size)
	c.fetch = c.getValue

	c.smallCap = max(1, c.size/10)
	c.mainCap = c.size - c.smallCap

	if c.cleaner != nil {
		c.cleanupCallback = attachAutoCleanup(c.cleaner, c)
	}

	c.init()
	return c
}

func (c *S3FIFOCache[K, V]) lock() {
	if !c.nopLocker {
		c.mu.Lock()
	}
}

func (c *S3FIFOCache[K, V]) unlock() {
	if !c.nopLocker {
		c.mu.Unlock()
	}
}

func (c *S3FIFOCache[K, V]) rlock() {
	if !c.nopLocker {
		c.mu.RLock()
	}
}

func (c *S3FIFOCache[K, V]) runlock() {
	if !c.nopLocker {
		c.mu.RUnlock()
	}
}

func (c *S3FIFOCache[K, V]) init() {
	c.items = make(map[K]*s3fifoItem[K, V], c.size)
	c.small = s3fifoList[K, V]{}
	c.main = s3fifoList[K, V]{}
	c.ghost.init(max(1, c.mainCap))
}

func (c *S3FIFOCache[K, V]) hashKey(key K) uint64 {
	return maphash.Comparable(c.seed, key)
}

func (c *S3FIFOCache[K, V]) evictItem(item *s3fifoItem[K, V], pushGhost bool) {
	key := item.key
	delete(c.items, key)
	if pushGhost && c.mainCap > 0 {
		c.ghost.push(c.hashKey(key))
	}
	if item.elem.InQueue() {
		c.expirations.Remove(&item.elem)
	}
	if c.evictedFunc != nil {
		c.evictedFunc(key, item.value)
	}

	var zero V
	var zeroKey K
	item.key = zeroKey
	item.value = zero
	item.elem.Value = zeroKey
	item.elem.Priority = 0
	item.freq.Store(0)
	item.queueKind = s3QueueNone
}

func (c *S3FIFOCache[K, V]) unlinkAndEvict(item *s3fifoItem[K, V], pushGhost bool) {
	if item.queueKind == s3QueueSmall {
		c.small.remove(item)
	} else if item.queueKind == s3QueueMain {
		c.main.remove(item)
	}
	c.evictItem(item, pushGhost)
}

func (c *S3FIFOCache[K, V]) evictOne() *s3fifoItem[K, V] {
	// Single-slot cache has no Main queue; evict directly from Small.
	if c.mainCap == 0 {
		if t := c.small.removeTail(); t != nil {
			c.evictItem(t, false)
			return t
		}
		return nil
	}

	if c.small.len >= c.smallCap {
		for c.small.len > 0 {
			t := c.small.removeTail()
			if t.freq.Load() > 0 {
				t.freq.Store(0)
				t.queueKind = s3QueueMain
				c.main.pushFront(t)
				if c.main.len > c.mainCap {
					return c.evictMain()
				}
			} else {
				c.evictItem(t, true)
				return t
			}
		}
	}
	return c.evictMain()
}

func (c *S3FIFOCache[K, V]) evictMain() *s3fifoItem[K, V] {
	for c.main.len > 0 {
		t := c.main.removeTail()
		if f := t.freq.Load(); f > 0 {
			t.freq.Store(f - 1)
			c.main.pushFront(t)
		} else {
			c.evictItem(t, false)
			return t
		}
	}
	return nil
}

// Set inserts or updates a key-value pair using the cache's default expiration.
func (c *S3FIFOCache[K, V]) Set(key K, value V) error {
	return c.SetWithExpire(key, value, c.expiration)
}

// SetWithExpire inserts or updates a key-value pair with an expiration time.
func (c *S3FIFOCache[K, V]) SetWithExpire(key K, value V, expiration time.Duration) error {
	c.lock()
	defer c.unlock()
	return c.setWithExpire(key, value, expiration)
}

// SetIfAbsent inserts key-value only if key is absent or expired.
func (c *S3FIFOCache[K, V]) SetIfAbsent(key K, value V) bool {
	return c.SetIfAbsentWithExpire(key, value, c.expiration)
}

// SetIfAbsentWithExpire inserts key-value with expiration only if key is absent or expired.
func (c *S3FIFOCache[K, V]) SetIfAbsentWithExpire(key K, value V, expiration time.Duration) bool {
	c.lock()
	defer c.unlock()
	if item, ok := c.items[key]; ok {
		if item.expiration == 0 || item.expiration >= c.nowNano() {
			return false
		}
		c.unlinkAndEvict(item, false)
	}
	_ = c.setWithExpire(key, value, expiration)
	return true
}

// SetMany inserts or updates all key-value pairs using the cache's default expiration.
func (c *S3FIFOCache[K, V]) SetMany(items map[K]V) {
	if len(items) == 0 {
		return
	}
	c.lock()
	defer c.unlock()
	for k, v := range items {
		_ = c.setWithExpire(k, v, c.expiration)
	}
}

func (c *S3FIFOCache[K, V]) setWithExpire(key K, value V, expiration time.Duration) error {
	if item, ok := c.items[key]; ok {
		item.value = value
		item.expiration = c.calcExpiration(expiration)
		if f := item.freq.Load(); f < s3MaxFreq {
			item.freq.Store(f + 1)
		}
		c.updateExpiration(key, &item.elem, item.expiration)
		if c.addedFunc != nil {
			c.addedFunc(key, value)
		}
		return nil
	}

	var recycled *s3fifoItem[K, V]
	if len(c.items) >= c.size {
		recycled = c.evictOne()
	}

	var item *s3fifoItem[K, V]
	if recycled != nil {
		item = recycled
		item.key = key
		item.value = value
		item.expiration = c.calcExpiration(expiration)
	} else {
		item = &s3fifoItem[K, V]{
			key:        key,
			value:      value,
			expiration: c.calcExpiration(expiration),
		}
	}

	if c.mainCap > 0 && c.ghost.remove(c.hashKey(key)) {
		item.queueKind = s3QueueMain
		c.main.pushFront(item)
	} else {
		item.queueKind = s3QueueSmall
		c.small.pushFront(item)
	}

	c.updateExpiration(key, &item.elem, item.expiration)
	c.items[key] = item

	if c.addedFunc != nil {
		c.addedFunc(key, value)
	}
	return nil
}

// Get returns the value for the specified key if present and unexpired.
func (c *S3FIFOCache[K, V]) Get(ctx context.Context, key K) (V, error) {
	v, err := c.getValue(key, false, c.autoRenewal)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		return c.getWithLoader(ctx, key, c.autoRenewal)
	}
	return v, err
}

// GetIfPresent returns the value for the specified key if present and unexpired.
func (c *S3FIFOCache[K, V]) GetIfPresent(ctx context.Context, key K) (V, error) {
	return c.getValue(key, false, c.autoRenewal)
}

// GetOrLoad returns the value for key if present; otherwise invokes loader
// (deduplicated via singleflight) to load and cache the value.
func (c *S3FIFOCache[K, V]) GetOrLoad(ctx context.Context, key K, loader LoaderFunc[K, V]) (V, error) {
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
func (c *S3FIFOCache[K, V]) GetAndRemove(key K) (V, error) {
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

func (c *S3FIFOCache[K, V]) getAndRemoveLocked(key K) (V, bool) {
	c.lock()
	defer c.unlock()
	item, ok := c.items[key]
	if ok {
		if item.expiration == 0 || item.expiration >= c.nowNano() {
			v := item.value
			c.unlinkAndEvict(item, false)
			return v, true
		}
		c.unlinkAndEvict(item, false)
	}
	var zero V
	return zero, false
}

// GetMany returns a map of all present, unexpired entries for the given keys.
func (c *S3FIFOCache[K, V]) GetMany(keys []K) map[K]V {
	res := make(map[K]V, len(keys))
	if len(keys) == 0 {
		return res
	}
	c.getManyInto(keys, res)
	return res
}

func (c *S3FIFOCache[K, V]) getManyInto(keys []K, res map[K]V) {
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

func (c *S3FIFOCache[K, V]) getManyRLocked(keys []K, res map[K]V) (hits, misses uint64) {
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
		item.incrFreq()
		res[key] = item.value
		hits++
	}
	return
}

func (c *S3FIFOCache[K, V]) getManyLocked(keys []K, res map[K]V) (hits, misses uint64) {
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
			c.unlinkAndEvict(item, false)
			misses++
			continue
		}
		item.incrFreq()
		item.expiration = c.addExpiration(now, c.expiration)
		c.updateExpiration(key, &item.elem, item.expiration)
		res[key] = item.value
		hits++
	}
	return
}

// All returns an iterator over all unexpired key-value pairs in the cache.
func (c *S3FIFOCache[K, V]) All() iter.Seq2[K, V] {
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
func (c *S3FIFOCache[K, V]) Touch(ctx context.Context, key K) error {
	_, err := c.getValue(key, false, true)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		_, err = c.getWithLoader(ctx, key, true)
	}
	return err
}

// Compact removes all currently expired entries and returns the number removed.
func (c *S3FIFOCache[K, V]) Compact() (n int) {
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

func (c *S3FIFOCache[K, V]) runAutoCleanup(gen uint64) {
	if !c.cleaner.beginRun(gen) {
		return
	}
	for c.compactBatch(cleanupBatchSize) {
		runtime.Gosched()
	}
}

func (c *S3FIFOCache[K, V]) compactBatch(limit int) bool {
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

func (c *S3FIFOCache[K, V]) getValue(key K, onLoad, renewal bool) (V, error) {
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

func (c *S3FIFOCache[K, V]) getValueRLocked(key K) (V, uint8) {
	c.rlock()
	defer c.runlock()
	item, ok := c.items[key]
	if !ok {
		var zero V
		return zero, 0
	}
	if item.expiration == 0 || item.expiration >= c.nowNano() {
		item.incrFreq()
		return item.value, 1
	}
	var zero V
	return zero, 2
}

func (c *S3FIFOCache[K, V]) getValueLocked(key K, renewal bool) (V, bool) {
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
			item.incrFreq()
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
		c.unlinkAndEvict(item, false)
	}
	var zero V
	return zero, false
}

func (c *S3FIFOCache[K, V]) getWithLoader(ctx context.Context, key K, renewal bool) (V, error) {
	if c.loaderExpireFunc == nil {
		var zero V
		return zero, ErrKeyNotFound
	}
	return c.loadWith(ctx, key, renewal, c.loaderExpireFunc)
}

func (c *S3FIFOCache[K, V]) loadWith(ctx context.Context, key K, renewal bool, loader LoaderExpireFunc[K, V]) (V, error) {
	return c.load(ctx, key, renewal, loader, func(val V, expiration time.Duration) (V, error) {
		c.lock()
		defer c.unlock()
		e := c.setWithExpire(key, val, expiration)
		return val, e
	})
}

// Has returns true if the key exists in the cache and has not expired.
func (c *S3FIFOCache[K, V]) Has(key K) bool {
	c.rlock()
	defer c.runlock()
	item, ok := c.items[key]
	if !ok {
		return false
	}
	return item.expiration == 0 || item.expiration >= c.nowNano()
}

// Remove removes the provided key from the cache.
func (c *S3FIFOCache[K, V]) Remove(key K) bool {
	c.lock()
	defer c.unlock()
	return c.remove(key)
}

func (c *S3FIFOCache[K, V]) remove(key K) bool {
	item, ok := c.items[key]
	if !ok {
		return false
	}
	c.unlinkAndEvict(item, false)
	return true
}

// Keys returns a slice of all unexpired keys in the cache.
func (c *S3FIFOCache[K, V]) Keys() []K {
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

// Len returns the number of items currently stored in the cache.
func (c *S3FIFOCache[K, V]) Len() int {
	c.rlock()
	defer c.runlock()
	return len(c.items)
}

// Clear removes all key-value pairs from the cache.
func (c *S3FIFOCache[K, V]) Clear() {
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
		item.elem.Value = zeroKey
		item.elem.Priority = 0
		item.prev = nil
		item.next = nil
		item.freq.Store(0)
		item.queueKind = s3QueueNone
	}
	c.expirations.Reset()
	if c.cleaner != nil {
		c.cleaner.cancel()
	}

	c.init()
}

type s3fifoItem[K comparable, V any] struct {
	key        K
	value      V
	expiration int64
	elem       pqueue.Elem[K]
	prev       *s3fifoItem[K, V]
	next       *s3fifoItem[K, V]
	freq       atomic.Uint32
	queueKind  uint8
}

// incrFreq atomically increments freq up to s3MaxFreq (3). Once saturated at 3,
// it performs only a shared atomic load with zero cache-line writes.
func (it *s3fifoItem[K, V]) incrFreq() {
	if f := it.freq.Load(); f < s3MaxFreq {
		it.freq.CompareAndSwap(f, f+1)
	}
}

type s3fifoList[K comparable, V any] struct {
	head *s3fifoItem[K, V]
	tail *s3fifoItem[K, V]
	len  int
}

func (l *s3fifoList[K, V]) pushFront(item *s3fifoItem[K, V]) {
	item.prev = nil
	item.next = l.head
	if l.head != nil {
		l.head.prev = item
	} else {
		l.tail = item
	}
	l.head = item
	l.len++
}

func (l *s3fifoList[K, V]) remove(item *s3fifoItem[K, V]) {
	if item.prev != nil {
		item.prev.next = item.next
	} else {
		l.head = item.next
	}
	if item.next != nil {
		item.next.prev = item.prev
	} else {
		l.tail = item.prev
	}
	item.prev = nil
	item.next = nil
	l.len--
}

func (l *s3fifoList[K, V]) removeTail() *s3fifoItem[K, V] {
	if l.tail == nil {
		return nil
	}
	item := l.tail
	l.remove(item)
	return item
}

// s3GhostQueue is a zero-allocation ring buffer + index map storing 64-bit key
// fingerprints (no Go pointers, invisible to GC scanning).
type s3GhostQueue struct {
	ring []uint64
	head int
	len  int
	set  map[uint64]int
}

func (g *s3GhostQueue) init(capacity int) {
	if capacity < 1 {
		capacity = 1
	}
	g.ring = make([]uint64, capacity)
	g.head = 0
	g.len = 0
	g.set = make(map[uint64]int, capacity)
}

func (g *s3GhostQueue) push(h uint64) {
	if _, ok := g.set[h]; ok {
		return
	}
	capN := len(g.ring)
	var pos int
	if g.len == capN {
		pos = g.head
		old := g.ring[pos]
		if idx, ok := g.set[old]; ok && idx == pos {
			delete(g.set, old)
		}
		g.head++
		if g.head == capN {
			g.head = 0
		}
	} else {
		pos = g.head + g.len
		if pos >= capN {
			pos -= capN
		}
		g.len++
	}
	g.ring[pos] = h
	g.set[h] = pos
}

func (g *s3GhostQueue) remove(h uint64) bool {
	if _, ok := g.set[h]; ok {
		delete(g.set, h)
		return true
	}
	return false
}
