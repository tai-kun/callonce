---
name: callonce
description: "Use when deduplicating concurrent per-key calls and caching successful results in Go with github.com/tai-kun/callonce. Covers Group, New, WithCache, CacheMap, Do/Forget/Has/Delete, waiter reference-counted cancellation, stale generation prevention, reentrancy detection, panic recovery, and error handling."
---

# callonce

## Overview

`github.com/tai-kun/callonce` is a zero-dependency Go package (`go 1.27.5`) that deduplicates concurrent calls by key and caches successful results in a `CacheMap[K, V]`.

The zero value of `Group[K comparable, V any]` is ready for use with an in-memory map cache, and all internal operations—including calls to a custom `CacheMap`—are protected by a mutex.

## Installation

```sh
go get github.com/tai-kun/callonce
```

## Basic Usage

### Zero-Value `Group` and Cached `Do`

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/tai-kun/callonce"
)

func main() {
	var g callonce.Group[string, string]

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	v1, err := g.Do(ctx, "config", func(ctx context.Context) (string, error) {
		return "loaded", nil
	})
	if err != nil {
		panic(err)
	}

	// Cache hit: fn is not executed again.
	v2, err := g.Do(ctx, "config", func(ctx context.Context) (string, error) {
		return "reloaded", nil
	})
	if err != nil {
		panic(err)
	}

	fmt.Println(v1, v2, g.Has("config"))
	// Output: loaded loaded true
}
```

### Resetting a Key with `Forget` and `Delete`

```go
var g callonce.Group[string, int]
ctx := context.Background()

v1, _ := g.Do(ctx, "counter", func(context.Context) (int, error) {
	return 1, nil
})

g.Forget("counter") // Deletes cache entry and detaches any in-flight call.

v2, _ := g.Do(ctx, "counter", func(context.Context) (int, error) {
	return 2, nil
})
// v1 == 1, v2 == 2
```

Use `Delete(key)` when you only want to remove a finalized cached value without detaching an in-flight execution.

## Differences from `singleflight`

| Behavior | `golang.org/x/sync/singleflight` | `callonce` |
| --- | --- | --- |
| Result caching | None | Caches successful results via `CacheMap[K, V]` |
| Waiter cancellation | Caller-side only by default | Waiter reference-counted; cancels shared `fnCtx` and detaches only when `waiters == 0` |
| Stale completions | No generation guard | Checks `flights[key] == f` before caching or deleting |
| Reentrancy | Can deadlock | Detects same `Group` + same key via `ctx` and returns `ErrReentrantCall` |
| Panic handling | Re-panics on waiters | Recovers into `*PanicError` (wrapping `ErrPanicked`) so no waiter hangs |
| Type safety | `any` | Generics `Group[K comparable, V any]` |

## API Reference

- `type CacheMap[K comparable, V any] interface`
  - `Get(key K) (V, bool)`
  - `Set(key K, value V)`
  - `Delete(key K)`
- `type Option[K comparable, V any] func(*Group[K, V])`
- `func WithCache[K comparable, V any](cache CacheMap[K, V]) Option[K, V]` — sets a custom `CacheMap`; a `nil` cache is ignored.
- `func New[K comparable, V any](opts ...Option[K, V]) *Group[K, V]` — constructs a `Group` with `opts`; `nil` options are ignored.
- `type Group[K comparable, V any] struct` — zero value is ready for use.
  - `func (g *Group[K, V]) Do(ctx context.Context, key K, fn func(ctx context.Context) (V, error)) (V, error)`
  - `func (g *Group[K, V]) Forget(key K)`
  - `func (g *Group[K, V]) Has(key K) bool`
  - `func (g *Group[K, V]) Delete(key K)`

### Execution Order inside `Do`

1. If `ctx == nil`, it is treated as `context.Background()`.
2. If `ctx.Err() != nil`, returns `(zero, ctx.Err())` immediately—even if the key is already cached.
3. If `ctx` carries an active execution for the same `Group` and `key`, returns `(zero, ErrReentrantCall)`.
4. If `cache.Get(key)` hits, returns `(v, nil)`.
5. If a flight is already in progress for `key`, increments `waiters` and waits for either `flight.done` or `ctx.Done()`.
6. Otherwise, starts a new flight goroutine with a detached, cancelable context (`context.WithCancelCause(context.WithoutCancel(ctx))`) tagged with `(g, key)` for reentrancy detection.

## Waiter Reference-Counted Cancellation

When multiple callers wait on the same in-flight `key`, canceling one caller's `ctx` only wakes that caller with `(zero, ctx.Err())` and decrements `waiters`. The shared execution continues as long as at least one waiter remains.

Only when `waiters` reaches `0` does `callonce`:

1. Remove `key` from `flights` (only if it still points to that flight generation).
2. Cancel the shared `fnCtx` using `context.Cause(ctx)` from the last departing waiter.

Because the flight is detached immediately when `waiters == 0`, a subsequent `Do` call can start a new execution without waiting for the canceled goroutine to return.

## CacheMap Integration

Pass a custom `CacheMap[K, V]` (for example, an LRU or TTL-backed store) via `New(WithCache(cache))`:

```go
g := callonce.New(callonce.WithCache(myCache))
```

`Group` serializes all `Get`, `Set`, and `Delete` calls on `CacheMap` with its internal `sync.Mutex`. Implementations do not need their own mutex for safety with `Group`, though they should remain fast and non-blocking because the lock is held during cache calls.

## Stale Generation Prevention

`Forget(key)` or full waiter cancellation detaches the running flight from `flights[key]`. When a detached flight eventually finishes (with a value, error, or panic), it checks `g.flights[key] == f` under lock:

- If it no longer matches the current flight, it neither calls `cache.Set` nor deletes the newer generation from `flights`.
- Existing waiters attached to the detached flight still receive its `(val, err)` result when `done` closes.

## Reentrancy Detection

The `ctx` passed to `fn(ctx)` carries a linked list of active `(group, key)` pairs. Calling `g.Do(ctx, key, ...)` recursively with that `ctx` (or a context derived from it) immediately returns `(zero, ErrReentrantCall)` instead of deadlocking.

- Nested calls for a **different key** on the same `Group` are allowed.
- Nested calls for the **same key** on a **different `Group`** are allowed.

## Panic Safety

If `fn` panics, the flight goroutine recovers it in `defer`, resets `val` to the zero value of `V`, wraps the panic value and `debug.Stack()` in `*PanicError`, skips caching, removes the flight if it is still the current generation, and closes `done`. Every waiter receives `(zero, *PanicError)` without hanging.

```go
var pe *callonce.PanicError
if errors.Is(err, callonce.ErrPanicked) && errors.As(err, &pe) {
	fmt.Println("panic:", pe.Value)
	fmt.Println(string(pe.Stack))
}
```

## Errors

- `ErrReentrantCall`: Sentinel error (`"callonce: reentrant call for the same group and key"`) returned when `Do` re-enters the same `Group` and `key` via `ctx`.
- `ErrPanicked`: Sentinel error (`"callonce: function panicked"`) returned by `PanicError.Unwrap()`.
- `PanicError`:
  - `Value any` — value passed to `panic`.
  - `Stack []byte` — stack trace captured via `debug.Stack()`.
  - `Error() string` — returns `"callonce: function panicked: <Value>"`.
  - `Unwrap() error` — returns `ErrPanicked` (compatible with `errors.Is` and `errors.As`).

## Best Practices and Common Pitfalls

### 1. Pass the callback's `ctx` to nested calls

Always forward the `ctx` argument provided to `fn(ctx)` rather than capturing an outer `context.Background()`. Forwarding `ctx` both respects last-waiter cancellation and enables reentrancy detection.

### 2. Expect pre-canceled `ctx` to fail even on cache hits

`Do` checks `ctx.Err()` before checking `CacheMap`. A caller passing an already-canceled or expired context always receives `(zero, ctx.Err())`.

### 3. Choose `Forget` vs. `Delete` intentionally

- Use `Forget(key)` to invalidate a key completely: clears the cache and detaches any in-flight call so new callers start fresh without stale overwrites.
- Use `Delete(key)` to evict only a finalized cached entry while keeping any in-flight execution attached.

### 4. Do not expect errors or panics to be cached

Returned errors and recovered panics are never written to `CacheMap`. The next `Do` call retries `fn`.

### 5. Avoid calling `Group` methods from inside a `CacheMap` implementation

`Group` holds its internal `sync.Mutex` while invoking `CacheMap.Get`, `Set`, and `Delete`. Calling back into the same `Group` from those methods will deadlock.
