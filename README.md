# GCache

[![CI](https://github.com/limpo1989/gcache/actions/workflows/ci.yml/badge.svg)](https://github.com/limpo1989/gcache/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/limpo1989/gcache.svg)](https://pkg.go.dev/github.com/limpo1989/gcache)

Generic in-memory cache library for Go 1.24+. Supports S3-FIFO (default), LRU, LFU, and ARC eviction policies.

## Features

* Supports expirable S3-FIFO (SOSP'23, default), LRU, LFU, and ARC caches.
* Auto-renewal cache items, TTL expiration jitter, and optional on-demand `AutoCleanup` (zero per-cache resident goroutines).
* Goroutine safe with lock-striped sharding (`Shard`).
* Fast shared 10ms coarse-grained clock by default (started lazily on first TTL read), with optional `ExactClock()`.
* Supports event handlers which evict, purge, and add entries. (Optional)
* Automatically loads cache misses with context-aware singleflight (`LoaderFunc`, `GetOrLoad`).
* Supports atomic `SetIfAbsent`, `GetAndRemove`, batch `GetMany`/`SetMany`, and `iter.Seq2` iteration via `All()`.
* Supports generic interface with zero-allocation steady-state hot paths.

## Requirements

Go 1.24 or later.

## Install

```bash
go get github.com/limpo1989/gcache
```

## Example

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/limpo1989/gcache"
)

func main() {
	gc := gcache.New[string, string](1000).
		Expiration(5 * time.Minute).
		ExpirationJitter(0.1).
		AutoCleanup(time.Second).
		LoaderFunc(func(ctx context.Context, key string) (string, error) {
			return "ok", nil
		}).
		Build()

	value, err := gc.Get(context.Background(), "key")
	if err != nil {
		panic(err)
	}
	fmt.Println("Get:", value)

	for k, v := range gc.All() {
		fmt.Println("Entry:", k, v)
	}
}
```

## Acknowledgement

This project was initially based on [gcache](https://github.com/bluele/gcache) written by [bluele](https://github.com/bluele).
