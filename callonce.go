// Package callonce provides single-flight execution deduplication with value
// caching, waiter reference-counted cancellation, generation tracking, panic
// recovery, and reentrancy detection.
package callonce

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
)

// ErrReentrantCall is returned when Do is called recursively on the same Group
// and key using a context derived from the active execution.
var ErrReentrantCall = errors.New("callonce: reentrant call for the same group and key")

// ErrPanicked is the sentinel error wrapped by PanicError when fn panics.
var ErrPanicked = errors.New("callonce: function panicked")

// PanicError represents a panic recovered during execution of fn.
type PanicError struct {
	Value any
	Stack []byte
}

// Error returns a formatted description of the recovered panic.
func (e *PanicError) Error() string {
	return fmt.Sprintf("%s: %v", ErrPanicked.Error(), e.Value)
}

// Unwrap returns ErrPanicked so callers can match with errors.Is.
func (e *PanicError) Unwrap() error {
	return ErrPanicked
}

// CacheMap stores finalized values for a Group.
//
// Group protects all calls to CacheMap with its internal mutex, so
// implementations do not need to be safe for concurrent use by themselves.
type CacheMap[K comparable, V any] interface {
	Get(key K) (V, bool)
	Set(key K, value V)
	Delete(key K)
}

type defaultCache[K comparable, V any] struct {
	data map[K]V
}

func newDefaultCache[K comparable, V any]() *defaultCache[K, V] {
	return &defaultCache[K, V]{data: make(map[K]V)}
}

func (c *defaultCache[K, V]) Get(key K) (V, bool) {
	v, ok := c.data[key]
	return v, ok
}

func (c *defaultCache[K, V]) Set(key K, value V) {
	c.data[key] = value
}

func (c *defaultCache[K, V]) Delete(key K) {
	delete(c.data, key)
}

// Option configures a Group created by New.
type Option[K comparable, V any] func(*Group[K, V])

// WithCache configures a Group to use cache for storing finalized values.
// A nil cache is ignored.
func WithCache[K comparable, V any](cache CacheMap[K, V]) Option[K, V] {
	return func(g *Group[K, V]) {
		if cache != nil {
			g.cache = cache
		}
	}
}

// New creates a new Group configured with opts.
func New[K comparable, V any](opts ...Option[K, V]) *Group[K, V] {
	g := &Group[K, V]{}
	for _, opt := range opts {
		if opt != nil {
			opt(g)
		}
	}
	return g
}

type activeCallKey struct{}

type activeCallNode struct {
	group  any
	key    any
	parent *activeCallNode
}

func hasActiveCall(ctx context.Context, group, key any) bool {
	node, _ := ctx.Value(activeCallKey{}).(*activeCallNode)
	for node != nil {
		if node.group == group && node.key == key {
			return true
		}
		node = node.parent
	}
	return false
}

func withActiveCall(ctx context.Context, group, key any) context.Context {
	parent, _ := ctx.Value(activeCallKey{}).(*activeCallNode)
	return context.WithValue(ctx, activeCallKey{}, &activeCallNode{
		group:  group,
		key:    key,
		parent: parent,
	})
}

type flight[V any] struct {
	done    chan struct{}
	cancel  context.CancelCauseFunc
	err     error
	val     V
	waiters int
}

// Group deduplicates concurrent calls by key and caches successful results.
//
// The zero value of Group is ready for use with an in-memory map cache.
type Group[K comparable, V any] struct {
	cache   CacheMap[K, V]
	flights map[K]*flight[V]
	mu      sync.Mutex
}

func (g *Group[K, V]) ensureInitLocked() {
	if g.cache == nil {
		g.cache = newDefaultCache[K, V]()
	}
	if g.flights == nil {
		g.flights = make(map[K]*flight[V])
	}
}

// Do returns the cached value for key if present. Otherwise it executes fn at
// most once for concurrent callers sharing key, waiting until fn finishes or
// ctx is canceled.
//
// Errors and panics are not cached; subsequent calls retry fn. When all
// waiters for an in-flight call have been canceled, the shared execution
// context is canceled and the flight is detached so new calls can start
// immediately.
func (g *Group[K, V]) Do(ctx context.Context, key K, fn func(ctx context.Context) (V, error)) (V, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		var zero V
		return zero, err
	}
	if hasActiveCall(ctx, g, key) {
		var zero V
		return zero, ErrReentrantCall
	}

	g.mu.Lock()
	g.ensureInitLocked()

	if v, ok := g.cache.Get(key); ok {
		g.mu.Unlock()
		return v, nil
	}

	f, ok := g.flights[key]
	if ok {
		f.waiters++
		g.mu.Unlock()
	} else {
		fnCtx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
		fnCtx = withActiveCall(fnCtx, g, key)
		f = &flight[V]{
			done:    make(chan struct{}),
			waiters: 1,
			cancel:  cancel,
		}
		g.flights[key] = f
		g.mu.Unlock()
		go g.runFlight(fnCtx, key, f, fn)
	}

	select {
	case <-f.done:
		return f.val, f.err
	case <-ctx.Done():
		g.leaveFlight(key, f, context.Cause(ctx))
		var zero V
		return zero, ctx.Err()
	}
}

func (g *Group[K, V]) runFlight(fnCtx context.Context, key K, f *flight[V], fn func(ctx context.Context) (V, error)) {
	defer func() {
		f.cancel(nil)
		if r := recover(); r != nil {
			var zero V
			f.val = zero
			f.err = &PanicError{
				Value: r,
				Stack: debug.Stack(),
			}
		}
		g.mu.Lock()
		// Only the current generation may commit to the cache or clear flights[key].
		if g.flights[key] == f {
			if f.err == nil {
				g.cache.Set(key, f.val)
			}
			delete(g.flights, key)
		}
		g.mu.Unlock()
		close(f.done)
	}()

	f.val, f.err = fn(fnCtx)
}

func (g *Group[K, V]) leaveFlight(key K, f *flight[V], cause error) {
	var cancel context.CancelCauseFunc
	g.mu.Lock()
	f.waiters--
	if f.waiters == 0 {
		if g.flights[key] == f {
			delete(g.flights, key)
		}
		cancel = f.cancel
	}
	g.mu.Unlock()
	if cancel != nil {
		cancel(cause)
	}
}

// Forget removes any cached value for key and detaches any in-flight call so
// subsequent Do calls start a new execution. Existing waiters still receive
// the detached flight's result, which is not written to the cache.
func (g *Group[K, V]) Forget(key K) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ensureInitLocked()
	g.cache.Delete(key)
	delete(g.flights, key)
}

// Has reports whether a finalized value is cached for key.
func (g *Group[K, V]) Has(key K) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ensureInitLocked()
	_, ok := g.cache.Get(key)
	return ok
}

// Delete removes any finalized cached value for key without detaching an
// in-flight execution.
func (g *Group[K, V]) Delete(key K) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ensureInitLocked()
	g.cache.Delete(key)
}
