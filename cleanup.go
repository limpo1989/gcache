package gcache

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"weak"
)

const cleanupBatchSize = 64

// cleanupState coordinates on-demand one-shot timer scheduling for expired item
// cleanup. It holds NO strong reference to the owning cache so GC can collect
// unreachable caches immediately via weak.Pointer + runtime.AddCleanup.
type cleanupState struct {
	// scheduledAt tracks the active cleanup state:
	//   0  => no timer scheduled and no worker running
	//  -1  => a temporary cleanup worker is currently running
	//  >0  => one-shot timer scheduled for this UnixNano timestamp
	scheduledAt atomic.Int64

	mu      sync.Mutex
	timer   *time.Timer
	gen     uint64
	running bool
	stopped bool
}

func attachAutoCleanup[T any, PT interface {
	*T
	runAutoCleanup(gen uint64)
}](st *cleanupState, cache PT) func(gen uint64) {
	wp := weak.Make(cache)
	runtime.AddCleanup(cache, (*cleanupState).stop, st)
	return func(gen uint64) {
		if c := wp.Value(); c != nil {
			PT(c).runAutoCleanup(gen)
		}
	}
}

func (st *cleanupState) schedule(earliest, now int64, minInterval time.Duration, cb func(uint64)) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.stopped || st.running {
		return
	}
	st.scheduleLocked(earliest, now, minInterval, cb)
}

func (st *cleanupState) scheduleLocked(earliest, now int64, minInterval time.Duration, cb func(uint64)) {
	delay := time.Duration(earliest - now)
	if delay < minInterval {
		delay = minInterval
	}
	target := now + int64(delay)
	if cur := st.scheduledAt.Load(); cur > 0 && target >= cur {
		return
	}

	st.gen++
	gen := st.gen
	if st.timer != nil {
		st.timer.Stop()
	}
	st.scheduledAt.Store(target)
	st.timer = time.AfterFunc(delay, func() {
		cb(gen)
	})
}

func (st *cleanupState) beginRun(gen uint64) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.stopped || st.running || st.gen != gen {
		return false
	}
	st.running = true
	st.timer = nil
	st.scheduledAt.Store(-1)
	return true
}

// finishRun must be called while holding the cache lock so inspecting the
// expiration heap and re-arming the timer is atomic with respect to Set/Clear.
func (st *cleanupState) finishRun(nextExp, now int64, minInterval time.Duration, cb func(uint64)) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.running = false
	st.scheduledAt.Store(0)
	if st.stopped || nextExp == 0 {
		return
	}
	st.scheduleLocked(nextExp, now, minInterval, cb)
}

func (st *cleanupState) cancel() {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.gen++
	if st.timer != nil {
		st.timer.Stop()
		st.timer = nil
	}
	if !st.running {
		st.scheduledAt.Store(0)
	}
}

func (st *cleanupState) stop() {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.stopped = true
	st.gen++
	if st.timer != nil {
		st.timer.Stop()
		st.timer = nil
	}
	st.scheduledAt.Store(0)
}
