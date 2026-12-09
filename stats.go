package gcache

import (
	"sync/atomic"
)

// stats tracks hit/miss counters, padded to avoid false sharing across shards on 64B/128B cache lines.
type stats struct {
	_         [64]byte
	hitCount  uint64
	missCount uint64
	_         [64]byte
}

func (st *stats) incrHitCount() uint64 {
	return atomic.AddUint64(&st.hitCount, 1)
}

func (st *stats) addHitCount(n uint64) uint64 {
	return atomic.AddUint64(&st.hitCount, n)
}

func (st *stats) incrMissCount() uint64 {
	return atomic.AddUint64(&st.missCount, 1)
}

func (st *stats) addMissCount(n uint64) uint64 {
	return atomic.AddUint64(&st.missCount, n)
}

// HitCount returns the total number of cache hits.
func (st *stats) HitCount() uint64 {
	return atomic.LoadUint64(&st.hitCount)
}

// MissCount returns the total number of cache misses.
func (st *stats) MissCount() uint64 {
	return atomic.LoadUint64(&st.missCount)
}

// LookupCount returns the total number of cache lookups (hits + misses).
func (st *stats) LookupCount() uint64 {
	return st.HitCount() + st.MissCount()
}

// HitRate returns the ratio of cache hits to total lookups in [0.0, 1.0].
func (st *stats) HitRate() float64 {
	hc, mc := st.HitCount(), st.MissCount()
	total := hc + mc
	if total == 0 {
		return 0.0
	}
	return float64(hc) / float64(total)
}
