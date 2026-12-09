package gcache

import (
	"context"
	"errors"
	"iter"
	"runtime"
	"time"

	"github.com/limpo1989/gcache/internal/pqueue"
)

const (
	arcListNone uint8 = iota
	arcListT1
	arcListT2
)

// ARC implements an Adaptive Replacement Cache balancing recency (LRU) and frequency (LFU).
type ARC[K comparable, V any] struct {
	baseCache[K, V]
	mu    paddedMutex
	items map[K]*arcItem[K, V]

	part int
	t1   arcItemList[K, V]
	t2   arcItemList[K, V]
	b1   arcGhostList[K]
	b2   arcGhostList[K]
}

func newARC[K comparable, V any](cb *CacheBuilder[K, V], size int) *ARC[K, V] {
	c := &ARC[K, V]{}
	buildCache(&c.baseCache, cb, size)
	c.fetch = c.getValue
	if c.cleaner != nil {
		c.cleanupCallback = attachAutoCleanup(c.cleaner, c)
	}

	c.init()
	return c
}

func (c *ARC[K, V]) lock() {
	if !c.nopLocker {
		c.mu.Lock()
	}
}

func (c *ARC[K, V]) unlock() {
	if !c.nopLocker {
		c.mu.Unlock()
	}
}

func (c *ARC[K, V]) init() {
	c.items = make(map[K]*arcItem[K, V], c.size)
	c.part = 0
	c.t1 = arcItemList[K, V]{}
	c.t2 = arcItemList[K, V]{}
	c.b1.init()
	c.b2.init()
}

func (c *ARC[K, V]) evictItem(item *arcItem[K, V], pushGhost *arcGhostList[K]) {
	key := item.key
	delete(c.items, key)
	if pushGhost != nil {
		pushGhost.PushFront(key)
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
	item.listKind = arcListNone
}

func (c *ARC[K, V]) unlinkAndEvict(item *arcItem[K, V], withGhost bool) {
	if item.listKind == arcListT1 {
		c.t1.remove(item)
		if withGhost {
			c.evictItem(item, &c.b1)
		} else {
			c.evictItem(item, nil)
		}
	} else {
		c.t2.remove(item)
		if withGhost {
			c.evictItem(item, &c.b2)
		} else {
			c.evictItem(item, nil)
		}
	}
}

func (c *ARC[K, V]) replace(key K) *arcItem[K, V] {
	if !c.isCacheFull() {
		return nil
	}
	var old *arcItem[K, V]
	var ghost *arcGhostList[K]
	if c.t1.Len() > 0 && ((c.b2.Has(key) && c.t1.Len() == c.part) || (c.t1.Len() > c.part)) {
		old = c.t1.removeTail()
		ghost = &c.b1
	} else if c.t2.Len() > 0 {
		old = c.t2.removeTail()
		ghost = &c.b2
	} else {
		old = c.t1.removeTail()
		ghost = &c.b1
	}
	if old != nil {
		c.evictItem(old, ghost)
	}
	return old
}

// Set inserts or updates a key-value pair using the cache's default expiration.
func (c *ARC[K, V]) Set(key K, value V) error {
	return c.SetWithExpire(key, value, c.expiration)
}

// SetWithExpire inserts or updates a key-value pair with an expiration time.
func (c *ARC[K, V]) SetWithExpire(key K, value V, expiration time.Duration) error {
	c.lock()
	defer c.unlock()
	return c.setWithExpire(key, value, expiration)
}

// SetIfAbsent inserts key-value only if key is absent or expired.
func (c *ARC[K, V]) SetIfAbsent(key K, value V) bool {
	return c.SetIfAbsentWithExpire(key, value, c.expiration)
}

// SetIfAbsentWithExpire inserts key-value with expiration only if key is absent or expired.
func (c *ARC[K, V]) SetIfAbsentWithExpire(key K, value V, expiration time.Duration) bool {
	c.lock()
	defer c.unlock()
	if item, ok := c.items[key]; ok {
		if item.expiration == 0 || item.expiration >= c.nowNano() {
			return false
		}
		// Do not push expired replacement into ghost lists so the new entry
		// is inserted fresh into t1 rather than falsely promoted to t2.
		c.unlinkAndEvict(item, false)
	}
	_ = c.setWithExpire(key, value, expiration)
	return true
}

// SetMany inserts or updates all key-value pairs using the cache's default expiration.
func (c *ARC[K, V]) SetMany(items map[K]V) {
	if len(items) == 0 {
		return
	}
	c.lock()
	defer c.unlock()
	for k, v := range items {
		_ = c.setWithExpire(k, v, c.expiration)
	}
}

func (c *ARC[K, V]) setWithExpire(key K, value V, expiration time.Duration) error {
	if item, ok := c.items[key]; ok {
		if item.listKind == arcListT1 {
			c.t1.remove(item)
			c.t2.pushFront(item)
			item.listKind = arcListT2
		} else {
			c.t2.moveToFront(item)
		}
		item.value = value
		item.expiration = c.calcExpiration(expiration)
		c.updateExpiration(key, &item.elem, item.expiration)
		if c.addedFunc != nil {
			c.addedFunc(key, value)
		}
		return nil
	}

	var recycled *arcItem[K, V]
	targetList := arcListT1

	if elt := c.b1.Lookup(key); elt != nil {
		c.setPart(min(c.size, c.part+max(c.b2.Len()/c.b1.Len(), 1)))
		recycled = c.replace(key)
		c.b1.Remove(key, elt)
		targetList = arcListT2
	} else if elt := c.b2.Lookup(key); elt != nil {
		c.setPart(max(0, c.part-max(c.b1.Len()/c.b2.Len(), 1)))
		recycled = c.replace(key)
		c.b2.Remove(key, elt)
		targetList = arcListT2
	} else if c.t1.Len()+c.b1.Len() >= c.size {
		if c.t1.Len() < c.size {
			for c.t1.Len()+c.b1.Len() >= c.size && c.b1.Len() > 0 {
				c.b1.RemoveTail()
			}
			recycled = c.replace(key)
		} else {
			if pop := c.t1.removeTail(); pop != nil {
				c.evictItem(pop, nil)
				recycled = pop
			}
			for c.t1.Len()+c.b1.Len() >= c.size && c.b1.Len() > 0 {
				c.b1.RemoveTail()
			}
		}
	} else {
		total := c.t1.Len() + c.b1.Len() + c.t2.Len() + c.b2.Len()
		if total >= c.size {
			for total >= (2 * c.size) {
				if c.b2.Len() > 0 {
					c.b2.RemoveTail()
				} else if c.b1.Len() > 0 {
					c.b1.RemoveTail()
				} else {
					break
				}
				total--
			}
			recycled = c.replace(key)
		}
	}

	var item *arcItem[K, V]
	if recycled != nil {
		item = recycled
		item.key = key
		item.value = value
		item.expiration = c.calcExpiration(expiration)
	} else {
		item = &arcItem[K, V]{
			key:        key,
			value:      value,
			expiration: c.calcExpiration(expiration),
		}
	}
	item.listKind = targetList
	c.updateExpiration(key, &item.elem, item.expiration)
	c.items[key] = item
	if targetList == arcListT2 {
		c.t2.pushFront(item)
	} else {
		c.t1.pushFront(item)
	}

	if c.addedFunc != nil {
		c.addedFunc(key, value)
	}
	return nil
}

// Get a value from cache pool using key if it exists. If not exists and it has LoaderFunc, it will generate the value using you have specified LoaderFunc method returns value.
func (c *ARC[K, V]) Get(ctx context.Context, key K) (V, error) {
	v, err := c.getValue(key, false, c.autoRenewal)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		return c.getWithLoader(ctx, key, c.autoRenewal)
	}
	return v, err
}

// GetIfPresent gets a value from cache pool using key if it exists.
// If it does not exists key, returns ErrKeyNotFound.
func (c *ARC[K, V]) GetIfPresent(ctx context.Context, key K) (V, error) {
	return c.getValue(key, false, c.autoRenewal)
}

// GetOrLoad returns the value for key if present; otherwise invokes loader
// (deduplicated via singleflight) to load and cache the value.
func (c *ARC[K, V]) GetOrLoad(ctx context.Context, key K, loader LoaderFunc[K, V]) (V, error) {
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
func (c *ARC[K, V]) GetAndRemove(key K) (V, error) {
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

func (c *ARC[K, V]) getAndRemoveLocked(key K) (V, bool) {
	c.lock()
	defer c.unlock()
	item, ok := c.items[key]
	if ok {
		if item.expiration == 0 || item.expiration >= c.nowNano() {
			v := item.value
			c.unlinkAndEvict(item, true)
			return v, true
		}
		c.unlinkAndEvict(item, true)
	}
	var zero V
	return zero, false
}

// GetMany returns a map of all present, unexpired entries for the given keys.
func (c *ARC[K, V]) GetMany(keys []K) map[K]V {
	res := make(map[K]V, len(keys))
	if len(keys) == 0 {
		return res
	}
	c.getManyInto(keys, res)
	return res
}

func (c *ARC[K, V]) getManyInto(keys []K, res map[K]V) {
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

func (c *ARC[K, V]) getManyLocked(keys []K, res map[K]V) (hits, misses uint64) {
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
				c.unlinkAndEvict(item, true)
				misses++
				continue
			}
		}
		if item.listKind == arcListT1 {
			c.t1.remove(item)
			c.t2.pushFront(item)
			item.listKind = arcListT2
		} else {
			c.t2.moveToFront(item)
		}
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
func (c *ARC[K, V]) All() iter.Seq2[K, V] {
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
func (c *ARC[K, V]) Touch(ctx context.Context, key K) error {
	_, err := c.getValue(key, false, true)
	if err != nil && errors.Is(err, ErrKeyNotFound) {
		_, err = c.getWithLoader(ctx, key, true)
	}
	return err
}

// Compact clear expired items
func (c *ARC[K, V]) Compact() (n int) {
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

func (c *ARC[K, V]) runAutoCleanup(gen uint64) {
	if !c.cleaner.beginRun(gen) {
		return
	}
	for c.compactBatch(cleanupBatchSize) {
		runtime.Gosched()
	}
}

func (c *ARC[K, V]) compactBatch(limit int) bool {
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

func (c *ARC[K, V]) getValue(key K, onLoad, renewal bool) (V, error) {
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

func (c *ARC[K, V]) getValueLocked(key K, renewal bool) (V, bool) {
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
			if item.listKind == arcListT1 {
				c.t1.remove(item)
				c.t2.pushFront(item)
				item.listKind = arcListT2
			} else {
				c.t2.moveToFront(item)
			}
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

		c.unlinkAndEvict(item, true)
	}

	var zero V
	return zero, false
}

func (c *ARC[K, V]) getWithLoader(ctx context.Context, key K, renewal bool) (V, error) {
	if c.loaderExpireFunc == nil {
		var zero V
		return zero, ErrKeyNotFound
	}
	return c.loadWith(ctx, key, renewal, c.loaderExpireFunc)
}

func (c *ARC[K, V]) loadWith(ctx context.Context, key K, renewal bool, loader LoaderExpireFunc[K, V]) (V, error) {
	return c.load(ctx, key, renewal, loader, func(val V, expiration time.Duration) (V, error) {
		c.lock()
		defer c.unlock()
		e := c.setWithExpire(key, val, expiration)
		return val, e
	})
}

// Has checks if key exists in cache
func (c *ARC[K, V]) Has(key K) bool {
	c.lock()
	defer c.unlock()
	item, ok := c.items[key]
	if !ok {
		return false
	}
	return item.expiration == 0 || item.expiration >= c.nowNano()
}

// Remove removes the provided key from the cache.
func (c *ARC[K, V]) Remove(key K) bool {
	c.lock()
	defer c.unlock()

	return c.remove(key)
}

func (c *ARC[K, V]) remove(key K) bool {
	item, ok := c.items[key]
	if !ok {
		return false
	}
	c.unlinkAndEvict(item, true)
	return true
}

// Keys returns a slice of the keys in the cache.
func (c *ARC[K, V]) Keys() []K {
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
func (c *ARC[K, V]) Len() int {
	c.lock()
	defer c.unlock()
	return len(c.items)
}

// Clear removes all key-value pairs from the cache
func (c *ARC[K, V]) Clear() {
	c.lock()
	defer c.unlock()

	var zero V
	var zeroKey K
	for _, item := range c.items {
		if c.purgeVisitorFunc != nil {
			c.purgeVisitorFunc(item.key, item.value)
		}
		item.key = zeroKey
		item.value = zero
		item.elem.Value = zeroKey
		item.prev = nil
		item.next = nil
		item.listKind = arcListNone
	}
	c.expirations.Reset()
	if c.cleaner != nil {
		c.cleaner.cancel()
	}

	c.init()
}

func (c *ARC[K, V]) setPart(p int) {
	if c.isCacheFull() {
		c.part = p
	}
}

func (c *ARC[K, V]) isCacheFull() bool {
	return (c.t1.Len() + c.t2.Len()) == c.size
}

type arcItem[K comparable, V any] struct {
	key        K
	value      V
	expiration int64
	elem       pqueue.Elem[K]
	prev       *arcItem[K, V]
	next       *arcItem[K, V]
	listKind   uint8
}

type arcItemList[K comparable, V any] struct {
	head *arcItem[K, V]
	tail *arcItem[K, V]
	len  int
}

func (l *arcItemList[K, V]) Len() int {
	return l.len
}

func (l *arcItemList[K, V]) pushFront(item *arcItem[K, V]) {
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

func (l *arcItemList[K, V]) moveToFront(item *arcItem[K, V]) {
	if l.head == item {
		return
	}
	item.prev.next = item.next
	if item.next != nil {
		item.next.prev = item.prev
	} else {
		l.tail = item.prev
	}
	item.prev = nil
	item.next = l.head
	l.head.prev = item
	l.head = item
}

func (l *arcItemList[K, V]) remove(item *arcItem[K, V]) {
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

func (l *arcItemList[K, V]) removeTail() *arcItem[K, V] {
	if l.tail == nil {
		return nil
	}
	item := l.tail
	l.remove(item)
	return item
}

type arcGhostNode[K comparable] struct {
	key  K
	prev *arcGhostNode[K]
	next *arcGhostNode[K]
}

type arcGhostList[K comparable] struct {
	head *arcGhostNode[K]
	tail *arcGhostNode[K]
	keys map[K]*arcGhostNode[K]
}

func (al *arcGhostList[K]) init() {
	al.head = nil
	al.tail = nil
	al.keys = make(map[K]*arcGhostNode[K])
}

func (al *arcGhostList[K]) Has(key K) bool {
	_, ok := al.keys[key]
	return ok
}

func (al *arcGhostList[K]) Lookup(key K) *arcGhostNode[K] {
	return al.keys[key]
}

func (al *arcGhostList[K]) PushFront(key K) {
	if node, ok := al.keys[key]; ok {
		al.moveToFront(node)
		return
	}
	node := &arcGhostNode[K]{key: key, next: al.head}
	if al.head != nil {
		al.head.prev = node
	} else {
		al.tail = node
	}
	al.head = node
	al.keys[key] = node
}

func (al *arcGhostList[K]) moveToFront(node *arcGhostNode[K]) {
	if al.head == node {
		return
	}
	node.prev.next = node.next
	if node.next != nil {
		node.next.prev = node.prev
	} else {
		al.tail = node.prev
	}
	node.prev = nil
	node.next = al.head
	al.head.prev = node
	al.head = node
}

func (al *arcGhostList[K]) Remove(key K, node *arcGhostNode[K]) {
	delete(al.keys, key)
	if node.prev != nil {
		node.prev.next = node.next
	} else {
		al.head = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	} else {
		al.tail = node.prev
	}
	node.prev = nil
	node.next = nil
	var zeroKey K
	node.key = zeroKey
}

func (al *arcGhostList[K]) RemoveTail() K {
	node := al.tail
	key := node.key
	al.Remove(key, node)
	return key
}

func (al *arcGhostList[K]) Len() int {
	return len(al.keys)
}
