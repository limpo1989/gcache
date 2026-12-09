package gcache

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

// assertCacheInvariants performs deep white-box structural verification on a
// single-shard cache instance to catch any list, map, heap, or accounting corruption.
func assertCacheInvariants[K comparable, V any](t testing.TB, c Cache[K, V]) {
	t.Helper()

	switch cache := c.(type) {
	case *shardCache[K, V]:
		for _, shard := range cache.caches {
			assertCacheInvariants(t, shard)
		}
		return

	case *LRUCache[K, V]:
		cache.lock()
		defer cache.unlock()
		if len(cache.items) > cache.size {
			t.Fatalf("LRU len(items)=%d > size=%d", len(cache.items), cache.size)
		}
		// Walk head -> tail
		seen := make(map[*lruItem[K, V]]bool, len(cache.items))
		var prev *lruItem[K, V]
		for cur := cache.head; cur != nil; cur = cur.next {
			if cur.prev != prev {
				t.Fatalf("LRU broken prev link at key %v", cur.key)
			}
			if seen[cur] {
				t.Fatalf("LRU cycle detected at key %v", cur.key)
			}
			seen[cur] = true
			if mapped, ok := cache.items[cur.key]; !ok || mapped != cur {
				t.Fatalf("LRU list node key %v missing or mismatched in items map", cur.key)
			}
			prev = cur
		}
		if prev != cache.tail {
			t.Fatalf("LRU tail pointer mismatch")
		}
		if len(seen) != len(cache.items) {
			t.Fatalf("LRU list len=%d != map len=%d", len(seen), len(cache.items))
		}
		expCount := 0
		for k, it := range cache.items {
			if it.key != k {
				t.Fatalf("LRU item.key %v != map key %v", it.key, k)
			}
			if it.expiration != 0 {
				if !it.elem.InQueue() || it.elem.Value != k || it.elem.Priority != it.expiration {
					t.Fatalf("LRU expiring item %v inconsistent with pqueue elem", k)
				}
				expCount++
			} else if it.elem.InQueue() {
				t.Fatalf("LRU non-expiring item %v still in pqueue", k)
			}
		}
		if cache.expirations.Len() != expCount {
			t.Fatalf("LRU pqueue len=%d != expiring items=%d", cache.expirations.Len(), expCount)
		}

	case *LFUCache[K, V]:
		cache.lock()
		defer cache.unlock()
		if len(cache.items) > cache.size {
			t.Fatalf("LFU len(items)=%d > size=%d", len(cache.items), cache.size)
		}
		if cache.freqList.Len() == 0 {
			t.Fatalf("LFU freqList is empty")
		}
		total := 0
		var lastFreq uint
		first := true
		for el := cache.freqList.Front(); el != nil; el = el.Next() {
			fe := el.Value.(*freqEntry[K, V])
			if first {
				if fe.freq != 0 {
					t.Fatalf("LFU first freqEntry has freq=%d, want 0", fe.freq)
				}
				first = false
			} else {
				if fe.freq <= lastFreq {
					t.Fatalf("LFU freqList not strictly increasing: %d <= %d", fe.freq, lastFreq)
				}
				if fe.count == 0 {
					t.Fatalf("LFU empty removable freqEntry freq=%d left in freqList", fe.freq)
				}
			}
			lastFreq = fe.freq
			bucketCount := 0
			var prev *lfuItem[K, V]
			for cur := fe.head; cur != nil; cur = cur.next {
				if cur.prev != prev {
					t.Fatalf("LFU broken prev link in bucket freq=%d", fe.freq)
				}
				if cur.freqElement != el {
					t.Fatalf("LFU item %v freqElement mismatch", cur.key)
				}
				if mapped, ok := cache.items[cur.key]; !ok || mapped != cur {
					t.Fatalf("LFU bucket item %v missing/mismatched in map", cur.key)
				}
				bucketCount++
				prev = cur
			}
			if prev != fe.tail {
				t.Fatalf("LFU bucket freq=%d tail mismatch", fe.freq)
			}
			if bucketCount != fe.count {
				t.Fatalf("LFU bucket freq=%d walked=%d != count=%d", fe.freq, bucketCount, fe.count)
			}
			total += bucketCount
		}
		if total != len(cache.items) {
			t.Fatalf("LFU total items across buckets=%d != map len=%d", total, len(cache.items))
		}
		expCount := 0
		for k, it := range cache.items {
			if it.key != k {
				t.Fatalf("LFU item.key %v != map key %v", it.key, k)
			}
			if it.expiration != 0 {
				if !it.elem.InQueue() || it.elem.Value != k || it.elem.Priority != it.expiration {
					t.Fatalf("LFU expiring item %v inconsistent with pqueue elem", k)
				}
				expCount++
			} else if it.elem.InQueue() {
				t.Fatalf("LFU non-expiring item %v still in pqueue", k)
			}
		}
		if cache.expirations.Len() != expCount {
			t.Fatalf("LFU pqueue len=%d != expiring items=%d", cache.expirations.Len(), expCount)
		}

	case *ARC[K, V]:
		cache.lock()
		defer cache.unlock()
		if len(cache.items) > cache.size {
			t.Fatalf("ARC len(items)=%d > size=%d", len(cache.items), cache.size)
		}
		if cache.t1.Len()+cache.t2.Len() != len(cache.items) {
			t.Fatalf("ARC t1(%d)+t2(%d) != len(items)(%d)", cache.t1.Len(), cache.t2.Len(), len(cache.items))
		}
		if cache.part < 0 || cache.part > cache.size {
			t.Fatalf("ARC part=%d out of [0, %d]", cache.part, cache.size)
		}
		if cache.t1.Len()+cache.b1.Len() > cache.size {
			t.Fatalf("ARC |T1|(%d)+|B1|(%d) > size(%d)", cache.t1.Len(), cache.b1.Len(), cache.size)
		}
		if total := cache.t1.Len() + cache.t2.Len() + cache.b1.Len() + cache.b2.Len(); total > 2*cache.size {
			t.Fatalf("ARC total=%d > 2*size(%d)", total, 2*cache.size)
		}
		walkARCList := func(name string, l *arcItemList[K, V], kind uint8) {
			n := 0
			var prev *arcItem[K, V]
			for cur := l.head; cur != nil; cur = cur.next {
				if cur.prev != prev {
					t.Fatalf("ARC %s broken prev link", name)
				}
				if cur.listKind != kind {
					t.Fatalf("ARC %s node %v has wrong listKind=%d", name, cur.key, cur.listKind)
				}
				if mapped, ok := cache.items[cur.key]; !ok || mapped != cur {
					t.Fatalf("ARC %s node %v missing/mismatched in items map", name, cur.key)
				}
				n++
				prev = cur
			}
			if prev != l.tail || n != l.len {
				t.Fatalf("ARC %s tail/len mismatch: walked=%d len=%d", name, n, l.len)
			}
		}
		walkARCList("t1", &cache.t1, arcListT1)
		walkARCList("t2", &cache.t2, arcListT2)

		walkGhost := func(name string, g *arcGhostList[K]) {
			n := 0
			var prev *arcGhostNode[K]
			for cur := g.head; cur != nil; cur = cur.next {
				if cur.prev != prev {
					t.Fatalf("ARC %s broken prev link", name)
				}
				if mapped, ok := g.keys[cur.key]; !ok || mapped != cur {
					t.Fatalf("ARC %s node missing/mismatched in keys map", name)
				}
				n++
				prev = cur
			}
			if prev != g.tail || n != len(g.keys) {
				t.Fatalf("ARC %s tail/len mismatch: walked=%d map=%d", name, n, len(g.keys))
			}
		}
		walkGhost("b1", &cache.b1)
		walkGhost("b2", &cache.b2)

		expCount := 0
		for k, it := range cache.items {
			if it.key != k {
				t.Fatalf("ARC item.key %v != map key %v", it.key, k)
			}
			if it.expiration != 0 {
				if !it.elem.InQueue() || it.elem.Value != k || it.elem.Priority != it.expiration {
					t.Fatalf("ARC expiring item %v inconsistent with pqueue elem", k)
				}
				expCount++
			} else if it.elem.InQueue() {
				t.Fatalf("ARC non-expiring item %v still in pqueue", k)
			}
		}
		if cache.expirations.Len() != expCount {
			t.Fatalf("ARC pqueue len=%d != expiring items=%d", cache.expirations.Len(), expCount)
		}

	case *S3FIFOCache[K, V]:
		cache.lock()
		defer cache.unlock()
		if len(cache.items) > cache.size {
			t.Fatalf("S3FIFO len(items)=%d > size=%d", len(cache.items), cache.size)
		}
		if cache.small.len+cache.main.len != len(cache.items) {
			t.Fatalf("S3FIFO small(%d)+main(%d) != len(items)(%d)", cache.small.len, cache.main.len, len(cache.items))
		}
		walkS3 := func(name string, l *s3fifoList[K, V], kind uint8) {
			n := 0
			var prev *s3fifoItem[K, V]
			for cur := l.head; cur != nil; cur = cur.next {
				if cur.prev != prev {
					t.Fatalf("S3FIFO %s broken prev link", name)
				}
				if cur.queueKind != kind {
					t.Fatalf("S3FIFO %s node %v wrong queueKind=%d", name, cur.key, cur.queueKind)
				}
				if cur.freq.Load() > s3MaxFreq {
					t.Fatalf("S3FIFO %s node %v freq=%d > max=%d", name, cur.key, cur.freq.Load(), s3MaxFreq)
				}
				if mapped, ok := cache.items[cur.key]; !ok || mapped != cur {
					t.Fatalf("S3FIFO %s node %v missing/mismatched in items map", name, cur.key)
				}
				n++
				prev = cur
			}
			if prev != l.tail || n != l.len {
				t.Fatalf("S3FIFO %s tail/len mismatch: walked=%d len=%d", name, n, l.len)
			}
		}
		walkS3("small", &cache.small, s3QueueSmall)
		walkS3("main", &cache.main, s3QueueMain)

		if cache.ghost.len > len(cache.ghost.ring) {
			t.Fatalf("S3FIFO ghost len=%d > ring cap=%d", cache.ghost.len, len(cache.ghost.ring))
		}
		for h, idx := range cache.ghost.set {
			if idx < 0 || idx >= len(cache.ghost.ring) || cache.ghost.ring[idx] != h {
				t.Fatalf("S3FIFO ghost set entry h=%d -> idx=%d inconsistent with ring", h, idx)
			}
		}
		expCount := 0
		for k, it := range cache.items {
			if it.key != k {
				t.Fatalf("S3FIFO item.key %v != map key %v", it.key, k)
			}
			if it.expiration != 0 {
				if !it.elem.InQueue() || it.elem.Value != k || it.elem.Priority != it.expiration {
					t.Fatalf("S3FIFO expiring item %v inconsistent with pqueue elem", k)
				}
				expCount++
			} else if it.elem.InQueue() {
				t.Fatalf("S3FIFO non-expiring item %v still in pqueue", k)
			}
		}
		if cache.expirations.Len() != expCount {
			t.Fatalf("S3FIFO pqueue len=%d != expiring items=%d", cache.expirations.Len(), expCount)
		}
	}
}

func FuzzCacheStateMachine(f *testing.F) {
	// Seed diverse configurations & operation sequences.
	f.Add(uint8(0), uint8(1), uint8(0), []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15})
	f.Add(uint8(1), uint8(4), uint8(3), []byte{0, 0, 1, 0, 2, 1, 5, 0, 8, 1, 11, 2, 13, 0, 14, 1})
	f.Add(uint8(2), uint8(5), uint8(7), []byte{1, 0, 2, 1, 3, 2, 4, 3, 5, 4, 6, 5, 9, 0, 12, 1})
	f.Add(uint8(3), uint8(8), uint8(15), []byte{0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 1, 10, 2, 15, 3})

	policies := []string{TypeS3Fifo, TypeLru, TypeLfu, TypeArc}
	errLoad := errors.New("fuzz load err")

	f.Fuzz(func(t *testing.T, policyIdx uint8, rawSize uint8, flags uint8, ops []byte) {
		tp := policies[int(policyIdx)%len(policies)]
		size := int(rawSize%20) + 1 // [1, 20]
		autoRenew := (flags & 1) != 0
		useJitter := (flags & 2) != 0
		useDefaultExp := (flags & 4) != 0
		disableStats := (flags & 8) != 0

		clk := NewFakeClock()
		b := New[int, int](size).
			EvictType(tp).
			Clock(clk).
			AutoRenewal(autoRenew).
			LoaderExpireFunc(func(ctx context.Context, k int) (int, time.Duration, error) {
				switch k % 5 {
				case 3:
					return 0, 0, errLoad
				case 4:
					panic("fuzz loader panic")
				default:
					return k*100 + 1, time.Duration((k%4)*5) * time.Second, nil
				}
			})
		if useDefaultExp {
			b.Expiration(10 * time.Second)
		}
		if useJitter {
			b.ExpirationJitter(0.25)
		}
		if disableStats {
			b.DisableStats()
		}
		c := b.Build()
		ctx := context.Background()

		const keySpace = 24
		for i := 0; i+1 < len(ops); i += 2 {
			op := ops[i] % 16
			arg := int(ops[i+1])
			key := arg % keySpace

			switch op {
			case 0: // Set
				_ = c.Set(key, arg)
			case 1: // SetWithExpire (0, negative, short, long, or MaxInt64)
				var d time.Duration
				switch (arg / keySpace) % 5 {
				case 0:
					d = 0
				case 1:
					d = -time.Second
				case 2:
					d = time.Duration((arg%7)+1) * time.Second
				case 3:
					d = 30 * time.Second
				case 4:
					d = math.MaxInt64
				}
				_ = c.SetWithExpire(key, arg, d)
			case 2: // SetIfAbsent
				c.SetIfAbsent(key, arg)
			case 3: // SetIfAbsentWithExpire
				c.SetIfAbsentWithExpire(key, arg, time.Duration(arg%10)*time.Second)
			case 4: // Get (may invoke loader)
				_, _ = c.Get(ctx, key)
			case 5: // GetIfPresent
				_, _ = c.GetIfPresent(ctx, key)
			case 6: // GetOrLoad
				_, _ = c.GetOrLoad(ctx, key, func(ctx context.Context, k int) (int, error) {
					if arg%4 == 0 {
						return 0, errLoad
					}
					return k * 7, nil
				})
			case 7: // GetAndRemove
				_, _ = c.GetAndRemove(key)
			case 8: // GetMany (with duplicate key)
				_ = c.GetMany([]int{key, (key + 1) % keySpace, key})
			case 9: // SetMany
				c.SetMany(map[int]int{key: arg, (key + 3) % keySpace: arg + 1})
			case 10: // Touch
				_ = c.Touch(ctx, key)
			case 11: // Remove
				c.Remove(key)
			case 12: // Compact
				c.Compact()
			case 13: // Advance clock
				clk.Advance(time.Duration((arg%8)+1) * time.Second)
			case 14: // All + Keys + Has consistency check
				allMap := make(map[int]int)
				for k, v := range c.All() {
					allMap[k] = v
				}
				keys := c.Keys()
				if len(keys) != len(allMap) {
					t.Fatalf("%s: Keys() len=%d != All() len=%d", tp, len(keys), len(allMap))
				}
				for _, k := range keys {
					if _, ok := allMap[k]; !ok {
						t.Fatalf("%s: key %d in Keys() missing from All()", tp, k)
					}
					if !c.Has(k) {
						t.Fatalf("%s: key %d in Keys() reported false by Has()", tp, k)
					}
				}
			case 15: // Clear
				c.Clear()
			}

			assertCacheInvariants(t, c)
		}
	})
}
