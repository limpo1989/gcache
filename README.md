# GCache

[![GoDoc](https://godoc.org/github.com/limpo1989/gcache?status.svg)](https://pkg.go.dev/github.com/limpo1989/gcache?tab=doc)

Cache library for golang. It supports expirable Cache, LFU, LRU and ARC.

## Features

* Supports expirable Cache, LFU, LRU and ARC.
* Auto-renewal cache items. (Optional)
* Goroutine safe.
* Supports event handlers which evict, purge, and add entry. (Optional)
* Automatically load cache if it doesn't exists. (Optional)
* Supports context.
* Supports shared cache.
* Supports generic interface.
* Supports managed by the Arena allocator. (Optional)

## Install

```
$ go get github.com/limpo1989/gcache
```

## Example

```go
package main

import (
	"context"
	"fmt"

	"github.com/limpo1989/gcache"
)

func main() {
	gc := gcache.New[string, string](20).
		LRU().
		LoaderFunc(func(ctx context.Context, key string) (*string, error) {
			value := "ok"
			return &value, nil
		}).
		Build()
	value, err := gc.Get(context.Background(), "key")
	if err != nil {
		panic(err)
	}
	fmt.Println("Get:", *value)
}
```

## Arena

When caching millions of entries, Go GC pause times can become a bottleneck. The arena allocator stores cache values outside the Go heap, significantly reducing GC pressure. This is especially useful for read-heavy workloads with large caches.

### How it works

- `.Arena(opts ...arena.Option)` enables the arena allocator.
- `.ArenaLoaderFunc(fn)` sets a loader that receives the `*arena.Arena` so you can allocate values directly into arena memory via `arena.New[T]()` and `allocator.String()`.
- When arena is enabled, you **must** use `GetFn` / `GetIfPresentFn` instead of `Get` / `GetIfPresent`. The callback runs under lock to prevent use-after-free.
- Values set via `Set` / `SetWithExpire` are automatically deep-copied into arena memory.

### Safety check

By default, gcache audits arena-allocated values to ensure they don't hold pointers back to the Go heap (which would be unsafe). If your value type contains heap pointers that are safe in practice (e.g. `time.Time`'s `*time.Location` singleton), use `.SkipAudit()` to disable the check.

### Example: heap cache vs arena cache

```go
package main

import (
	"context"
	"fmt"
	"runtime"
	"time"

	"github.com/limpo1989/arena"
	"github.com/limpo1989/gcache"
)

type Player struct {
	ID    int
	Name  string
	Level int
	TS    int64 // unix nano timestamp (avoids time.Time's *time.Location heap pointer)
}

func main() {
	size := 10_000_000
	ctx := context.Background()

	// --- Arena cache ---
	cache := gcache.New[int, Player](size).
		ArenaLoaderFunc(func(ctx context.Context, a *arena.Arena, key int) (*Player, error) {
			p := arena.New[Player](a)
			p.ID = key
			p.Name = a.String("player")
			p.Level = key
			p.TS = time.Now().UnixNano()
			return p, nil
		}).
		Arena(arena.WithChunkSize(1024 * 1024)).
		Simple().
		Build()

	// Use GetFn (not Get) when arena is enabled
	for i := 0; i < size; i++ {
		cache.GetFn(ctx, i, func(p *Player, err error) {
			if err != nil {
				panic(err)
			}
			// use p while under lock — do NOT retain the pointer
		})
	}

	// GC is fast because values live in arena, not on Go heap
	start := time.Now()
	runtime.GC()
	fmt.Printf("Arena cache GC: %v, items: %d\n", time.Since(start), cache.Len())
}
```

### Key points

| Aspect | Heap (default) | Arena |
|---|---|---|
| Read API | `Get` / `GetIfPresent` | `GetFn` / `GetIfPresentFn` (callback under lock) |
| Value allocation | Go heap | `arena.New[T]()` in `ArenaLoaderFunc` |
| String fields | Ordinary strings | `allocator.String()` to deep-copy into arena |
| GC impact | All values scanned | Values outside heap, GC is fast |
| Pointer safety | N/A | Audited by default; `.SkipAudit()` to opt out |

## Acknowledgement
This project initial code based from [gcache](https://github.com/bluele/gcache) written by [bluele](https://github.com/bluele)