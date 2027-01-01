package callonce_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/callonce"
)

type unsafeMapCache[K comparable, V any] struct {
	data map[K]V
}

func newUnsafeMapCache[K comparable, V any]() *unsafeMapCache[K, V] {
	return &unsafeMapCache[K, V]{data: make(map[K]V)}
}

func (c *unsafeMapCache[K, V]) Get(key K) (V, bool) {
	v, ok := c.data[key]
	return v, ok
}

func (c *unsafeMapCache[K, V]) Set(key K, value V) {
	c.data[key] = value
}

func (c *unsafeMapCache[K, V]) Delete(key K) {
	delete(c.data, key)
}

func waitFor(t *testing.T, ch <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", label)
	}
}

func TestGroupZeroValueCachesResult(t *testing.T) {
	// Arrange
	var g callonce.Group[string, string]
	var calls atomic.Int32
	ctx := context.Background()

	// Act
	v1, err1 := g.Do(ctx, "k", func(context.Context) (string, error) {
		calls.Add(1)
		return "ok", nil
	})
	v2, err2 := g.Do(ctx, "k", func(context.Context) (string, error) {
		calls.Add(1)
		return "unexpected", nil
	})

	// Assert
	if err1 != nil || err2 != nil {
		t.Fatalf("unexpected errors: err1=%v err2=%v", err1, err2)
	}
	if v1 != "ok" || v2 != "ok" {
		t.Fatalf("unexpected values: v1=%q v2=%q", v1, v2)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected fn to run once, got %d", got)
	}
	if !g.Has("k") {
		t.Fatalf("expected key k to be cached")
	}
}

func TestGroupCachesZeroValueResult(t *testing.T) {
	// Arrange
	var g callonce.Group[string, int]
	var calls atomic.Int32
	ctx := context.Background()

	// Act
	v1, err1 := g.Do(ctx, "zero", func(context.Context) (int, error) {
		calls.Add(1)
		return 0, nil
	})
	v2, err2 := g.Do(ctx, "zero", func(context.Context) (int, error) {
		calls.Add(1)
		return 99, nil
	})

	// Assert
	if err1 != nil || err2 != nil {
		t.Fatalf("unexpected errors: err1=%v err2=%v", err1, err2)
	}
	if v1 != 0 || v2 != 0 {
		t.Fatalf("expected cached zero value, got v1=%d v2=%d", v1, v2)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected fn to run once, got %d", got)
	}
	if !g.Has("zero") {
		t.Fatalf("expected zero value entry to report Has=true")
	}
}

func TestGroupParallelDistinctKeysRunIndependently(t *testing.T) {
	// Arrange
	var g callonce.Group[string, string]
	enteredA := make(chan struct{})
	enteredB := make(chan struct{})
	release := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)

	var (
		resA string
		resB string
		errA error
		errB error
	)

	// Act
	go func() {
		defer wg.Done()
		resA, errA = g.Do(context.Background(), "a", func(context.Context) (string, error) {
			close(enteredA)
			<-release
			return "val-a", nil
		})
	}()
	go func() {
		defer wg.Done()
		resB, errB = g.Do(context.Background(), "b", func(context.Context) (string, error) {
			close(enteredB)
			<-release
			return "val-b", nil
		})
	}()

	waitFor(t, enteredA, "key a entered")
	waitFor(t, enteredB, "key b entered")
	close(release)
	wg.Wait()

	// Assert
	if errA != nil || errB != nil {
		t.Fatalf("unexpected errors: errA=%v errB=%v", errA, errB)
	}
	if resA != "val-a" || resB != "val-b" {
		t.Fatalf("unexpected results: resA=%q resB=%q", resA, resB)
	}
}

func TestGroupHighConcurrencyDeduplicatesExecution(t *testing.T) {
	// Arrange
	const callers = 64
	var g callonce.Group[string, int]
	var calls atomic.Int32
	start := make(chan struct{})
	entered := make(chan struct{}, 1)
	release := make(chan struct{})

	results := make([]int, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)

	// Act
	for i := range callers {
		go func(idx int) {
			defer wg.Done()
			<-start
			v, err := g.Do(context.Background(), "shared", func(context.Context) (int, error) {
				calls.Add(1)
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
				return 42, nil
			})
			results[idx] = v
			errs[idx] = err
		}(i)
	}

	close(start)
	waitFor(t, entered, "singleflight fn entered")
	close(release)
	wg.Wait()

	// Assert
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected fn to run exactly once, got %d", got)
	}
	for i := range callers {
		if errs[i] != nil {
			t.Fatalf("caller %d got unexpected error: %v", i, errs[i])
		}
		if results[i] != 42 {
			t.Fatalf("caller %d got %d, want 42", i, results[i])
		}
	}
}

func TestGroupNilContextIsHandledSafely(t *testing.T) {
	// Arrange
	var g callonce.Group[string, string]
	var nilCtx context.Context

	// Act
	val, err := g.Do(nilCtx, "nil-ctx", func(ctx context.Context) (string, error) {
		if ctx == nil {
			return "", errors.New("received nil ctx inside fn")
		}
		return "safe", nil
	})

	// Assert
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if val != "safe" {
		t.Fatalf("got %q, want %q", val, "safe")
	}
}

func TestGroupPreCanceledContextReturnsErrorEvenWhenCached(t *testing.T) {
	// Arrange
	var g callonce.Group[string, string]
	var calls atomic.Int32
	if _, err := g.Do(context.Background(), "cached", func(context.Context) (string, error) {
		calls.Add(1)
		return "value", nil
	}); err != nil {
		t.Fatalf("setup Do failed: %v", err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	// Act
	val, err := g.Do(canceledCtx, "cached", func(context.Context) (string, error) {
		calls.Add(1)
		return "should-not-run", nil
	})

	// Assert
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got err=%v, want context.Canceled", err)
	}
	if val != "" {
		t.Fatalf("got val=%q, want empty string", val)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected fn not to run again, calls=%d", got)
	}
}

func TestGroupCustomUnsafeCacheMapIsRaceFree(t *testing.T) {
	// Arrange
	const workers = 32
	const keys = 8
	cache := newUnsafeMapCache[int, int]()
	g := callonce.New(callonce.WithCache[int, int](cache))
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	errCh := make(chan error, workers*keys)

	// Act
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			<-start
			for k := range keys {
				v, err := g.Do(context.Background(), k, func(context.Context) (int, error) {
					return k * 10, nil
				})
				if err != nil {
					errCh <- err
					return
				}
				if v != k*10 {
					errCh <- errors.New("unexpected cached value")
					return
				}
				_ = g.Has(k)
				if workerID%4 == 0 {
					g.Delete(k)
				}
				if workerID%5 == 0 {
					g.Forget(k)
				}
			}
		}(w)
	}

	close(start)
	wg.Wait()
	close(errCh)

	// Assert
	for err := range errCh {
		t.Fatalf("concurrent custom cache operation failed: %v", err)
	}
}

func TestGroupNilOptionsAndNilCacheIgnored(t *testing.T) {
	// Arrange
	g := callonce.New[string, string](nil, callonce.WithCache[string, string](nil))

	// Act
	val, err := g.Do(context.Background(), "k", func(context.Context) (string, error) {
		return "ok", nil
	})

	// Assert
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if val != "ok" || !g.Has("k") {
		t.Fatalf("expected default cache to work, val=%q has=%v", val, g.Has("k"))
	}
}

func TestGroupHasAndDelete(t *testing.T) {
	// Arrange
	var g callonce.Group[string, int]
	var calls atomic.Int32
	if g.Has("k") {
		t.Fatalf("expected Has(k)=false before Do")
	}

	// Act
	v1, err1 := g.Do(context.Background(), "k", func(context.Context) (int, error) {
		return int(calls.Add(1)), nil
	})
	hasBeforeDelete := g.Has("k")
	g.Delete("k")
	hasAfterDelete := g.Has("k")
	v2, err2 := g.Do(context.Background(), "k", func(context.Context) (int, error) {
		return int(calls.Add(1)), nil
	})

	// Assert
	if err1 != nil || err2 != nil {
		t.Fatalf("unexpected errors: err1=%v err2=%v", err1, err2)
	}
	if !hasBeforeDelete || hasAfterDelete {
		t.Fatalf("unexpected Has transition: before=%v after=%v", hasBeforeDelete, hasAfterDelete)
	}
	if v1 != 1 || v2 != 2 {
		t.Fatalf("expected rerun after Delete, got v1=%d v2=%d", v1, v2)
	}
}

func TestGroupForgetDetachesInFlightWithoutBreakingWaiter(t *testing.T) {
	// Arrange
	var g callonce.Group[string, string]
	oldEntered := make(chan struct{})
	oldRelease := make(chan struct{})
	newEntered := make(chan struct{})
	newRelease := make(chan struct{})

	type result struct {
		err error
		val string
	}
	oldResCh := make(chan result, 1)
	newResCh := make(chan result, 1)

	// Act
	go func() {
		v, err := g.Do(context.Background(), "k", func(context.Context) (string, error) {
			close(oldEntered)
			<-oldRelease
			return "old", nil
		})
		oldResCh <- result{val: v, err: err}
	}()
	waitFor(t, oldEntered, "old flight entered")

	g.Forget("k")

	go func() {
		v, err := g.Do(context.Background(), "k", func(context.Context) (string, error) {
			close(newEntered)
			<-newRelease
			return "new", nil
		})
		newResCh <- result{val: v, err: err}
	}()
	waitFor(t, newEntered, "new flight entered")

	close(oldRelease)
	oldRes := <-oldResCh

	hasAfterOldComplete := g.Has("k")
	close(newRelease)
	newRes := <-newResCh

	cachedVal, cachedErr := g.Do(context.Background(), "k", func(context.Context) (string, error) {
		return "unexpected", nil
	})

	// Assert
	if oldRes.err != nil || oldRes.val != "old" {
		t.Fatalf("old waiter broken: %+v", oldRes)
	}
	if hasAfterOldComplete {
		t.Fatalf("old detached flight must not write to cache")
	}
	if newRes.err != nil || newRes.val != "new" {
		t.Fatalf("new waiter failed: %+v", newRes)
	}
	if cachedErr != nil || cachedVal != "new" {
		t.Fatalf("cache should hold new value, got val=%q err=%v", cachedVal, cachedErr)
	}
}
