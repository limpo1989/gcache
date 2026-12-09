package gcache

import (
	"sync"
	"sync/atomic"
	"time"
)

// Clock provides the current time for cache expiration checks.
// Custom implementations must return post-1970 timestamps and may optionally
// implement NowNano() int64 (Unix nanoseconds) to avoid time.Time conversions.
type Clock interface {
	Now() time.Time
}

type nanoClock interface {
	NowNano() int64
}

// RealClock is a Clock backed directly by time.Now().
type RealClock struct{}

// NewRealClock returns a Clock that reads exact wall-clock timestamps via time.Now().
func NewRealClock() Clock {
	return RealClock{}
}

// Now returns the current time via time.Now().
func (rc RealClock) Now() time.Time {
	return time.Now()
}

// NowNano returns the current Unix timestamp in nanoseconds.
func (rc RealClock) NowNano() int64 {
	return time.Now().UnixNano()
}

// defaultCoarseClock uses a single process-wide lazy-started 10ms ticker so caches
// get fast atomic timestamps by default without leaking goroutines per cache instance.
// The ticker goroutine is only started on the first timestamp read (non-expiring caches
// never spawn it).
type defaultCoarseClock struct{}

var (
	sharedCoarseOnce sync.Once
	sharedCoarseNow  atomic.Int64
)

func initSharedCoarseClock() {
	sharedCoarseOnce.Do(func() {
		sharedCoarseNow.Store(time.Now().UnixNano())
		go func() {
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for t := range ticker.C {
				sharedCoarseNow.Store(t.UnixNano())
			}
		}()
	})
}

func sharedCoarseNowNano() int64 {
	if ts := sharedCoarseNow.Load(); ts != 0 {
		return ts
	}
	initSharedCoarseClock()
	return sharedCoarseNow.Load()
}

// Now returns the current coarse-grained timestamp.
func (defaultCoarseClock) Now() time.Time {
	return time.Unix(0, sharedCoarseNowNano())
}

// NowNano returns the current coarse-grained Unix timestamp in nanoseconds.
func (defaultCoarseClock) NowNano() int64 {
	return sharedCoarseNowNano()
}

// CoarseClock is a Clock implementation backed by a background ticker that updates
// an atomic timestamp at a configurable interval. It avoids per-operation time.Now()
// overhead at the cost of reduced expiration precision.
// Call Stop() when the clock is no longer needed to release the background goroutine.
type CoarseClock struct {
	now  atomic.Int64
	done chan struct{}
	once sync.Once
}

// NewCoarseClock creates a CoarseClock updated at interval (defaults to 1ms if <= 0).
// Call Stop when the clock is no longer needed.
func NewCoarseClock(interval time.Duration) *CoarseClock {
	if interval <= 0 {
		interval = time.Millisecond
	}
	cc := &CoarseClock{
		done: make(chan struct{}),
	}
	cc.now.Store(time.Now().UnixNano())
	go cc.run(interval)
	return cc
}

func (cc *CoarseClock) run(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case t := <-ticker.C:
			cc.now.Store(t.UnixNano())
		case <-cc.done:
			return
		}
	}
}

// Now returns the last sampled timestamp.
func (cc *CoarseClock) Now() time.Time {
	return time.Unix(0, cc.now.Load())
}

// NowNano returns the last sampled Unix timestamp in nanoseconds.
func (cc *CoarseClock) NowNano() int64 {
	return cc.now.Load()
}

// Stop stops the background ticker goroutine. It is safe to call multiple times.
func (cc *CoarseClock) Stop() {
	cc.once.Do(func() {
		close(cc.done)
	})
}

// FakeClock is a manually controlled Clock intended for deterministic tests.
type FakeClock interface {
	Clock

	// Advance moves the fake clock forward by d.
	Advance(d time.Duration)
}

// NewFakeClock returns a FakeClock initialized to a fixed non-zero timestamp.
func NewFakeClock() FakeClock {
	return &fakeclock{
		// Taken from github.com/jonboulle/clockwork: use a fixture that does not fulfill Time.IsZero()
		now: time.Date(1984, time.April, 4, 0, 0, 0, 0, time.UTC),
	}
}

type fakeclock struct {
	now time.Time

	mutex sync.RWMutex
}

func (fc *fakeclock) Now() time.Time {
	fc.mutex.RLock()
	defer fc.mutex.RUnlock()
	return fc.now
}

func (fc *fakeclock) NowNano() int64 {
	fc.mutex.RLock()
	defer fc.mutex.RUnlock()
	return fc.now.UnixNano()
}

func (fc *fakeclock) Advance(d time.Duration) {
	fc.mutex.Lock()
	defer fc.mutex.Unlock()
	fc.now = fc.now.Add(d)
}
