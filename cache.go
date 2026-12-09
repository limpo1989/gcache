// Package gcache provides a generic, goroutine-safe in-memory cache supporting
// Simple, LRU, LFU, and ARC eviction policies, TTL expiration with optional jitter
// and on-demand background cleanup, singleflight loading, and lock-striped sharding.
package gcache

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/limpo1989/gcache/internal/pqueue"
	"github.com/samber/go-singleflightx"
)

// Supported cache eviction policy identifiers for CacheBuilder.EvictType.
const (
	TypeSimple = "simple"
	TypeLru    = "lru"
	TypeLfu    = "lfu"
	TypeArc    = "arc"
)

// ErrKeyNotFound is returned when a requested key is not present in the cache or has expired.
var ErrKeyNotFound = errors.New("key not found")

// Cache defines the generic key-value cache interface.
type Cache[K comparable, V any] interface {
	// Set inserts or updates the specified key-value pair using the cache's default expiration.
	// Built-in implementations always return a nil error.
	Set(key K, value V) error
	// SetWithExpire inserts or updates the specified key-value pair with an explicit expiration.
	// An expiration <= 0 disables expiration for this entry.
	// Built-in implementations always return a nil error.
	SetWithExpire(key K, value V, expiration time.Duration) error
	// SetIfAbsent inserts the key-value pair only if key is absent or expired.
	// Returns true if the entry was inserted.
	SetIfAbsent(key K, value V) bool
	// SetIfAbsentWithExpire inserts the key-value pair with expiration only if key is absent or expired.
	// An expiration <= 0 disables expiration for this entry.
	// Returns true if the entry was inserted.
	SetIfAbsentWithExpire(key K, value V, expiration time.Duration) bool
	// SetMany inserts or updates all key-value pairs using the cache's default expiration.
	SetMany(items map[K]V)
	// Get returns the value for the specified key if present and unexpired.
	// If absent and LoaderFunc/LoaderExpireFunc is configured, invokes the loader
	// (deduplicated via singleflight) and caches the result; otherwise returns ErrKeyNotFound.
	Get(ctx context.Context, key K) (V, error)
	// GetIfPresent returns the value for the specified key if present and unexpired,
	// or ErrKeyNotFound otherwise. Built-in implementations ignore ctx.
	GetIfPresent(ctx context.Context, key K) (V, error)
	// GetOrLoad returns the value for key if present and unexpired; otherwise invokes loader
	// (deduplicated via singleflight) and caches the result with the default expiration.
	// Returns ErrKeyNotFound if loader is nil and key is absent.
	GetOrLoad(ctx context.Context, key K, loader LoaderFunc[K, V]) (V, error)
	// GetAndRemove atomically retrieves and deletes key if present and unexpired.
	// Returns ErrKeyNotFound if key is absent or expired.
	GetAndRemove(key K) (V, error)
	// GetMany returns a map of all present, unexpired entries for the given keys.
	// Missing or expired keys are omitted from the returned map.
	GetMany(keys []K) map[K]V
	// All returns an iterator over all unexpired key-value pairs in the cache.
	// It does not update eviction recency or frequency.
	// Callers must NOT invoke any methods (reads or writes) on the same cache during
	// iteration, as doing so can deadlock. If used with iter.Pull2, callers must
	// always call stop to release internal locks.
	All() iter.Seq2[K, V]
	// Touch updates the expiration time of an existing key.
	// If absent and LoaderFunc/LoaderExpireFunc is configured, invokes the loader
	// and inserts the key-value pair; otherwise returns ErrKeyNotFound.
	Touch(ctx context.Context, key K) error
	// Remove removes the specified key from the cache if present.
	// Returns true if the key existed in the cache.
	Remove(key K) bool
	// Clear removes all key-value pairs from the cache, invoking PurgeVisitorFunc if configured.
	Clear()
	// Keys returns a slice containing all unexpired keys currently in the cache.
	Keys() []K
	// Len returns the number of entries currently stored in the cache
	// (may include lazily-expired entries not yet evicted or compacted).
	Len() int
	// Has returns true if the key exists in the cache and has not expired.
	Has(key K) bool
	// Compact removes all currently expired entries and returns the number removed.
	Compact() int
	// HitCount returns the total number of cache hits.
	HitCount() uint64
	// MissCount returns the total number of cache misses.
	MissCount() uint64
	// LookupCount returns the total number of cache lookups (hits + misses).
	LookupCount() uint64
	// HitRate returns the ratio of cache hits to total lookups in [0.0, 1.0].
	HitRate() float64
}

type baseCache[K comparable, V any] struct {
	clock            Clock
	nowNano          func() int64
	size             int
	loaderExpireFunc LoaderExpireFunc[K, V]
	evictedFunc      EvictedFunc[K, V]
	purgeVisitorFunc PurgeVisitorFunc[K, V]
	addedFunc        AddedFunc[K, V]
	expiration       time.Duration
	expirationJitter float64
	cleanupInterval  time.Duration
	autoRenewal      bool
	nopLocker        bool
	disableStats     bool
	cleaner          *cleanupState
	cleanupCallback  func(gen uint64)
	loadGroup        singleflightx.Group[K, V]
	fetch            func(key K, onLoad, renewal bool) (V, error)
	expirations      *pqueue.PriorityQueue[K]
	*stats
}

// Callback function types used by CacheBuilder.
//
// LoaderFunc and LoaderExpireFunc run outside the cache lock via singleflight;
// when invoked with a cancelable context, the loader receives context.WithoutCancel(ctx)
// so cancelling one caller does not abort shared loads for other waiters. Loaders should
// enforce their own internal timeouts if needed.
//
// EvictedFunc, PurgeVisitorFunc, and AddedFunc run synchronously while holding the
// cache lock; callers must not invoke methods on the same cache inside these callbacks.
type (
	LoaderFunc[K comparable, V any]       func(context.Context, K) (V, error)
	LoaderExpireFunc[K comparable, V any] func(context.Context, K) (V, time.Duration, error)
	EvictedFunc[K comparable, V any]      func(K, V)
	PurgeVisitorFunc[K comparable, V any] func(K, V)
	AddedFunc[K comparable, V any]        func(K, V)
)

// CacheBuilder configures and constructs a Cache instance.
type CacheBuilder[K comparable, V any] struct {
	clock            Clock
	tp               string
	size             int
	loaderExpireFunc LoaderExpireFunc[K, V]
	evictedFunc      EvictedFunc[K, V]
	purgeVisitorFunc PurgeVisitorFunc[K, V]
	addedFunc        AddedFunc[K, V]
	expiration       time.Duration
	expirationJitter float64
	cleanupInterval  time.Duration
	autoRenewal      bool
	shards           int
	nopLocker        bool
	disableStats     bool
}

// New returns a new CacheBuilder with the given maximum entry capacity.
// For Simple caches, size 0 creates an unbounded cache; for LRU, LFU, and ARC, size must be > 0.
// By default, caches use a shared 10ms coarse-grained clock (started lazily on first TTL read);
// call ExactClock() to use time.Now() directly without any background goroutine.
func New[K comparable, V any](size int) *CacheBuilder[K, V] {
	return &CacheBuilder[K, V]{
		clock: defaultCoarseClock{},
		tp:    TypeSimple,
		size:  size,
	}
}

// Clock sets a custom Clock for expiration checks. Panics if clock is nil.
func (cb *CacheBuilder[K, V]) Clock(clock Clock) *CacheBuilder[K, V] {
	if clock == nil {
		panic("gcache: Clock cannot be nil")
	}
	cb.clock = clock
	return cb
}

// ExactClock configures the cache to use exact time.Now() timestamps instead of
// the default coarse-grained (10ms) clock, avoiding any background clock goroutine.
func (cb *CacheBuilder[K, V]) ExactClock() *CacheBuilder[K, V] {
	cb.clock = NewRealClock()
	return cb
}

// LoaderFunc sets a loader function invoked on cache misses in Get/Touch.
func (cb *CacheBuilder[K, V]) LoaderFunc(loaderFunc LoaderFunc[K, V]) *CacheBuilder[K, V] {
	cb.loaderExpireFunc = func(ctx context.Context, k K) (V, time.Duration, error) {
		v, err := loaderFunc(ctx, k)
		return v, 0, err
	}
	return cb
}

// LoaderExpireFunc sets a loader function that also returns a per-entry TTL.
// If 0 is returned as time.Duration, the cache's default expiration is used.
func (cb *CacheBuilder[K, V]) LoaderExpireFunc(loaderExpireFunc LoaderExpireFunc[K, V]) *CacheBuilder[K, V] {
	cb.loaderExpireFunc = loaderExpireFunc
	return cb
}

// EvictType selects the eviction policy by name (TypeSimple, TypeLru, TypeLfu, TypeArc).
func (cb *CacheBuilder[K, V]) EvictType(tp string) *CacheBuilder[K, V] {
	cb.tp = tp
	return cb
}

// Simple selects the Simple eviction policy.
func (cb *CacheBuilder[K, V]) Simple() *CacheBuilder[K, V] {
	return cb.EvictType(TypeSimple)
}

// LRU selects the Least Recently Used eviction policy.
func (cb *CacheBuilder[K, V]) LRU() *CacheBuilder[K, V] {
	return cb.EvictType(TypeLru)
}

// LFU selects the Least Frequently Used eviction policy.
func (cb *CacheBuilder[K, V]) LFU() *CacheBuilder[K, V] {
	return cb.EvictType(TypeLfu)
}

// ARC selects the Adaptive Replacement Cache eviction policy.
func (cb *CacheBuilder[K, V]) ARC() *CacheBuilder[K, V] {
	return cb.EvictType(TypeArc)
}

// EvictedFunc registers a callback invoked synchronously under the cache lock
// whenever an entry is evicted, expired, or removed. Must not re-enter the cache.
func (cb *CacheBuilder[K, V]) EvictedFunc(evictedFunc EvictedFunc[K, V]) *CacheBuilder[K, V] {
	cb.evictedFunc = evictedFunc
	return cb
}

// PurgeVisitorFunc registers a callback invoked synchronously under the cache lock
// for each entry removed by Clear(). Must not re-enter the cache.
func (cb *CacheBuilder[K, V]) PurgeVisitorFunc(purgeVisitorFunc PurgeVisitorFunc[K, V]) *CacheBuilder[K, V] {
	cb.purgeVisitorFunc = purgeVisitorFunc
	return cb
}

// AddedFunc registers a callback invoked synchronously under the cache lock
// whenever an entry is added or updated. Must not re-enter the cache.
func (cb *CacheBuilder[K, V]) AddedFunc(addedFunc AddedFunc[K, V]) *CacheBuilder[K, V] {
	cb.addedFunc = addedFunc
	return cb
}

// Expiration sets the default TTL for entries inserted without an explicit expiration.
// Non-positive durations disable default expiration.
func (cb *CacheBuilder[K, V]) Expiration(expiration time.Duration) *CacheBuilder[K, V] {
	if expiration < 0 {
		expiration = 0
	}
	cb.expiration = expiration
	return cb
}

// ExpirationJitter adds a uniform random jitter in [-ratio, +ratio] to each non-zero
// expiration duration to prevent simultaneous expiration stampedes.
// ratio must be in [0, 1); values <= 0 disable jitter and NaN or values >= 1 panic.
func (cb *CacheBuilder[K, V]) ExpirationJitter(ratio float64) *CacheBuilder[K, V] {
	if math.IsNaN(ratio) || ratio >= 1 {
		panic("gcache: ExpirationJitter ratio must be < 1")
	}
	if ratio < 0 {
		ratio = 0
	}
	cb.expirationJitter = ratio
	return cb
}

// AutoRenewal enables sliding expiration: hits on Get/GetIfPresent/GetMany renew the
// entry's TTL using the cache's default Expiration.
func (cb *CacheBuilder[K, V]) AutoRenewal(autoRenewal bool) *CacheBuilder[K, V] {
	cb.autoRenewal = autoRenewal
	return cb
}

// AutoCleanup enables on-demand background cleanup of expired items using a one-shot
// runtime timer scheduled from the expiration heap's earliest deadline. No resident
// goroutine is kept alive; a temporary worker runs in batches when items expire and
// exits immediately once done. minInterval coalesces nearby expirations (defaults to
// 100ms if <= 0). Disabled by default; incompatible with NopLocker().
func (cb *CacheBuilder[K, V]) AutoCleanup(minInterval time.Duration) *CacheBuilder[K, V] {
	if minInterval <= 0 {
		minInterval = 100 * time.Millisecond
	}
	cb.cleanupInterval = minInterval
	return cb
}

// NopLocker disables internal locking for strictly single-goroutine usage.
// Incompatible with Shard(n > 1) and AutoCleanup().
func (cb *CacheBuilder[K, V]) NopLocker() *CacheBuilder[K, V] {
	cb.nopLocker = true
	return cb
}

// DisableStats disables atomic hit/miss statistics tracking for maximum read throughput.
func (cb *CacheBuilder[K, V]) DisableStats() *CacheBuilder[K, V] {
	cb.disableStats = true
	return cb
}

// Shard splits the cache across shards independent lock-striped buckets (power-of-2
// counts use fast bitmask routing). Per-shard capacity is rounded up to (size-1)/shards + 1.
// Incompatible with NopLocker().
func (cb *CacheBuilder[K, V]) Shard(shards int) *CacheBuilder[K, V] {
	cb.shards = shards
	return cb
}

// Build validates the builder configuration and constructs a new Cache instance.
func (cb *CacheBuilder[K, V]) Build() Cache[K, V] {
	if cb.size < 0 {
		panic("gcache: Cache size < 0")
	}
	if cb.size == 0 && cb.tp != TypeSimple {
		panic("gcache: Cache size <= 0")
	}
	if cb.nopLocker && cb.cleanupInterval > 0 {
		panic("gcache: NopLocker cannot be used with AutoCleanup")
	}
	if cb.nopLocker && cb.shards > 1 {
		panic("gcache: NopLocker cannot be used with Shard")
	}

	if cb.shards <= 1 {
		return cb.build(cb.size)
	}

	shardSize := 0
	if cb.size > 0 {
		shardSize = (cb.size-1)/cb.shards + 1
	}

	caches := make([]Cache[K, V], cb.shards)
	for i := 0; i < cb.shards; i++ {
		caches[i] = cb.build(shardSize)
	}
	return newShardCache[K, V](caches)
}

func (cb *CacheBuilder[K, V]) build(size int) Cache[K, V] {
	switch cb.tp {
	case TypeSimple:
		return newSimpleCache[K, V](cb, size)
	case TypeLru:
		return newLRUCache[K, V](cb, size)
	case TypeLfu:
		return newLFUCache[K, V](cb, size)
	case TypeArc:
		return newARC[K, V](cb, size)
	default:
		panic("gcache: Unknown type " + cb.tp)
	}
}

func buildCache[K comparable, V any](c *baseCache[K, V], cb *CacheBuilder[K, V], size int) {
	c.clock = cb.clock
	switch clk := cb.clock.(type) {
	case defaultCoarseClock:
		c.nowNano = sharedCoarseNowNano
	case nanoClock:
		c.nowNano = clk.NowNano
	default:
		custom := clk
		c.nowNano = func() int64 { return custom.Now().UnixNano() }
	}
	c.size = size
	c.nopLocker = cb.nopLocker
	c.disableStats = cb.disableStats
	c.loaderExpireFunc = cb.loaderExpireFunc
	c.expiration = cb.expiration
	c.expirationJitter = cb.expirationJitter
	c.cleanupInterval = cb.cleanupInterval
	c.autoRenewal = cb.autoRenewal
	c.addedFunc = cb.addedFunc
	c.evictedFunc = cb.evictedFunc
	c.purgeVisitorFunc = cb.purgeVisitorFunc
	c.stats = &stats{}
	if c.cleanupInterval > 0 {
		c.cleaner = &cleanupState{}
	}
	if c.expiration > 0 {
		c.expirations = pqueue.NewPriorityQueue[K](max(8, c.size))
	} else {
		c.expirations = pqueue.NewPriorityQueue[K](max(8, c.size/10))
	}
}

func (c *baseCache[K, V]) jitteredDuration(d time.Duration) int64 {
	ns := int64(d)
	if c.expirationJitter <= 0 || ns <= 0 {
		return ns
	}
	maxDelta := int64(float64(ns) * c.expirationJitter)
	if maxDelta <= 0 {
		return ns
	}
	// Cap maxDelta so 2*maxDelta+1 cannot overflow signed int64.
	const maxSafeDelta = math.MaxInt64/2 - 1
	if maxDelta > maxSafeDelta {
		maxDelta = maxSafeDelta
	}
	offset := rand.Int64N(2*maxDelta+1) - maxDelta
	if offset > 0 && ns > math.MaxInt64-offset {
		return math.MaxInt64
	}
	res := ns + offset
	if res <= 0 {
		return 1
	}
	return res
}

func (c *baseCache[K, V]) addExpiration(now int64, d time.Duration) int64 {
	dur := c.jitteredDuration(d)
	if dur > math.MaxInt64-now {
		return math.MaxInt64
	}
	return now + dur
}

func (c *baseCache[K, V]) calcExpiration(expiration time.Duration) int64 {
	if expiration <= 0 {
		return 0
	}
	return c.addExpiration(c.nowNano(), expiration)
}

func (c *baseCache[K, V]) updateExpiration(key K, elem *pqueue.Elem[K], exp int64) {
	if elem.InQueue() {
		if exp == 0 {
			c.expirations.Remove(elem)
			var zeroKey K
			elem.Value = zeroKey
			elem.Priority = 0
		} else {
			c.expirations.Update(elem, exp)
		}
	} else if exp != 0 {
		elem.Value = key
		elem.Priority = exp
		c.expirations.Push(elem)
	}
	if c.cleaner != nil && !c.expirations.IsEmpty() {
		earliest := c.expirations.Peek().Priority
		sched := c.cleaner.scheduledAt.Load()
		if sched == 0 || (sched > 0 && earliest+int64(c.cleanupInterval) < sched) {
			c.cleaner.schedule(earliest, c.nowNano(), c.cleanupInterval, c.cleanupCallback)
		}
	}
}

func (c *baseCache[K, V]) execLoad(
	ctx context.Context,
	key K,
	renewal bool,
	loader LoaderExpireFunc[K, V],
	cb func(V, time.Duration) (V, error),
) (v V, e error) {
	defer func() {
		if r := recover(); r != nil {
			var zero V
			v = zero
			e = fmt.Errorf("loader panics: %v", r)
		}
	}()

	if value, err := c.fetch(key, true, renewal); err == nil {
		return value, nil
	}

	value, expire, err := loader(ctx, key)
	if err != nil {
		var zero V
		return zero, err
	}
	if expire == 0 {
		expire = c.expiration
	}

	return cb(value, expire)
}

// load a new value using by specified key, respecting caller ctx cancellation.
func (c *baseCache[K, V]) load(
	ctx context.Context,
	key K,
	renewal bool,
	loader LoaderExpireFunc[K, V],
	cb func(V, time.Duration) (V, error),
) (V, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		var zero V
		return zero, err
	}

	// Under NopLocker (single-goroutine mode), never spawn a DoChan background writer.
	if c.nopLocker {
		return c.execLoad(ctx, key, renewal, loader, cb)
	}

	if ctx.Done() == nil {
		v, err, _ := c.loadGroup.Do(key, func() (V, error) {
			return c.execLoad(ctx, key, renewal, loader, cb)
		})
		return v, err
	}

	loadCtx := context.WithoutCancel(ctx)
	ch := c.loadGroup.DoChan(key, func() (V, error) {
		return c.execLoad(loadCtx, key, renewal, loader, cb)
	})

	select {
	case <-ctx.Done():
		var zero V
		return zero, ctx.Err()
	case res := <-ch:
		return res.Value.Value, res.Err
	}
}

// paddedMutex isolates sync.Mutex on its own cache line to prevent false sharing across shards.
type paddedMutex struct {
	_ [64]byte
	sync.Mutex
	_ [64]byte
}

// paddedRWMutex isolates sync.RWMutex on its own cache line to prevent false sharing across shards.
type paddedRWMutex struct {
	_ [64]byte
	sync.RWMutex
	_ [64]byte
}
