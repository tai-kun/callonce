package callonce_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/callonce"
)

func waitForCancel(t *testing.T, ch <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", label)
	}
}

type hookCache[K comparable, V any] struct {
	data  map[K]V
	onGet func(key K)
}

func newHookCache[K comparable, V any](onGet func(key K)) *hookCache[K, V] {
	return &hookCache[K, V]{
		data:  make(map[K]V),
		onGet: onGet,
	}
}

func (c *hookCache[K, V]) Get(key K) (V, bool) {
	if c.onGet != nil {
		c.onGet(key)
	}
	v, ok := c.data[key]
	return v, ok
}

func (c *hookCache[K, V]) Set(key K, value V) {
	c.data[key] = value
}

func (c *hookCache[K, V]) Delete(key K) {
	delete(c.data, key)
}

func TestGroupWaiterRefCountCancellation(t *testing.T) {
	// Arrange
	getRef := make(chan struct{}, 8)
	cache := newHookCache[string, string](func(key string) {
		if key == "ref" {
			getRef <- struct{}{}
		}
	})
	g := callonce.New(callonce.WithCache[string, string](cache))

	entered := make(chan struct{})
	fnCanceled := make(chan struct{})
	release := make(chan struct{})
	var sharedCause atomic.Value
	var genCalls atomic.Int32

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	ctx3, cancel3 := context.WithCancelCause(context.Background())
	defer cancel1()
	defer cancel2()
	defer cancel3(nil)

	lastCause := errors.New("last waiter canceled")

	type outcome struct {
		err error
		val string
	}
	res1 := make(chan outcome, 1)
	res2 := make(chan outcome, 1)
	res3 := make(chan outcome, 1)

	runWaiter := func(ctx context.Context, out chan<- outcome) {
		v, err := g.Do(ctx, "ref", func(fnCtx context.Context) (string, error) {
			genCalls.Add(1)
			close(entered)
			select {
			case <-fnCtx.Done():
				sharedCause.Store(context.Cause(fnCtx))
				close(fnCanceled)
				<-release
				return "", fnCtx.Err()
			case <-release:
				return "completed", nil
			}
		})
		out <- outcome{val: v, err: err}
	}

	// Act
	go runWaiter(ctx1, res1)
	waitForCancel(t, getRef, "waiter 1 cache.Get")
	waitForCancel(t, entered, "first waiter entered fn")

	// cache.Get runs under g.mu just before waiters++; calling g.Has afterward
	// acquires g.mu and guarantees the waiter has finished incrementing waiters.
	go runWaiter(ctx2, res2)
	waitForCancel(t, getRef, "waiter 2 cache.Get")
	_ = g.Has("sync-barrier")

	go runWaiter(ctx3, res3)
	waitForCancel(t, getRef, "waiter 3 cache.Get")
	_ = g.Has("sync-barrier")

	cancel1()
	out1 := <-res1
	if !errors.Is(out1.err, context.Canceled) {
		t.Fatalf("waiter 1 got err=%v, want context.Canceled", out1.err)
	}
	select {
	case <-fnCanceled:
		t.Fatalf("fn context must not be canceled when only 1st waiter cancels")
	default:
	}

	cancel2()
	out2 := <-res2
	if !errors.Is(out2.err, context.Canceled) {
		t.Fatalf("waiter 2 got err=%v, want context.Canceled", out2.err)
	}
	select {
	case <-fnCanceled:
		t.Fatalf("fn context must not be canceled when 2nd waiter cancels")
	default:
	}

	cancel3(lastCause)
	out3 := <-res3
	waitForCancel(t, fnCanceled, "shared fn context canceled after last waiter left")

	newVal, newErr := g.Do(context.Background(), "ref", func(context.Context) (string, error) {
		return "new-gen", nil
	})
	close(release)

	// Assert
	if !errors.Is(out3.err, context.Canceled) {
		t.Fatalf("waiter 3 got err=%v, want context.Canceled", out3.err)
	}
	if got, _ := sharedCause.Load().(error); !errors.Is(got, lastCause) {
		t.Fatalf("expected shared ctx cause %v, got %v", lastCause, got)
	}
	if newErr != nil || newVal != "new-gen" {
		t.Fatalf("expected new generation to start immediately, got val=%q err=%v", newVal, newErr)
	}
	if got := genCalls.Load(); got != 1 {
		t.Fatalf("expected old generation fn to have executed once, got %d", got)
	}
}

func TestGroupStaleGenerationDoesNotOverwriteNewCache(t *testing.T) {
	cases := []struct {
		finishOld func() (string, error)
		name      string
	}{
		{
			name: "old_success",
			finishOld: func() (string, error) {
				return "stale-value", nil
			},
		},
		{
			name: "old_error",
			finishOld: func() (string, error) {
				return "", errors.New("stale-error")
			},
		},
		{
			name: "old_panic",
			finishOld: func() (string, error) {
				panic("stale-panic")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Arrange
			var g callonce.Group[string, string]
			oldEntered := make(chan struct{})
			oldRelease := make(chan struct{})
			oldDone := make(chan struct{})

			ctx, cancel := context.WithCancel(context.Background())

			// Act
			go func() {
				defer close(oldDone)
				_, _ = g.Do(ctx, "k", func(fnCtx context.Context) (string, error) {
					close(oldEntered)
					<-fnCtx.Done()
					<-oldRelease
					return tc.finishOld()
				})
			}()

			waitForCancel(t, oldEntered, "old generation entered")
			cancel()
			<-oldDone

			newVal, newErr := g.Do(context.Background(), "k", func(context.Context) (string, error) {
				return "fresh-value", nil
			})
			if newErr != nil || newVal != "fresh-value" {
				t.Fatalf("new generation failed: val=%q err=%v", newVal, newErr)
			}

			close(oldRelease)
			if _, probeErr := g.Do(context.Background(), "probe", func(context.Context) (string, error) {
				return "probe", nil
			}); probeErr != nil {
				t.Fatalf("probe Do failed: %v", probeErr)
			}

			got, err := g.Do(context.Background(), "k", func(context.Context) (string, error) {
				return "should-not-rerun", nil
			})

			// Assert
			if err != nil {
				t.Fatalf("unexpected error reading cache: %v", err)
			}
			if got != "fresh-value" {
				t.Fatalf("stale generation overwrote cache: got %q, want %q", got, "fresh-value")
			}
		})
	}
}

func TestGroupStaleGenerationAfterForgetDoesNotOverwriteNewCache(t *testing.T) {
	// Arrange
	var g callonce.Group[string, string]
	oldEntered := make(chan struct{})
	oldRelease := make(chan struct{})
	oldFinished := make(chan struct{})

	// Act
	go func() {
		defer close(oldFinished)
		_, _ = g.Do(context.Background(), "k", func(context.Context) (string, error) {
			close(oldEntered)
			<-oldRelease
			return "stale-after-forget", nil
		})
	}()
	waitForCancel(t, oldEntered, "old generation entered")

	g.Forget("k")

	newVal, newErr := g.Do(context.Background(), "k", func(context.Context) (string, error) {
		return "new-after-forget", nil
	})
	if newErr != nil || newVal != "new-after-forget" {
		t.Fatalf("new generation failed: val=%q err=%v", newVal, newErr)
	}

	close(oldRelease)
	waitForCancel(t, oldFinished, "old generation finished")

	cached, err := g.Do(context.Background(), "k", func(context.Context) (string, error) {
		return "unexpected-rerun", nil
	})

	// Assert
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cached != "new-after-forget" {
		t.Fatalf("stale generation overwrote cache after Forget: got %q, want %q", cached, "new-after-forget")
	}
}

func TestGroupStaleGenerationDoesNotClearNewInFlight(t *testing.T) {
	// Arrange
	var g callonce.Group[string, string]
	oldEntered := make(chan struct{})
	oldRelease := make(chan struct{})
	newEntered := make(chan struct{})
	newRelease := make(chan struct{})
	oldDone := make(chan struct{})
	newDone := make(chan struct{})
	var newCalls atomic.Int32

	// Act
	go func() {
		defer close(oldDone)
		_, _ = g.Do(context.Background(), "k", func(context.Context) (string, error) {
			close(oldEntered)
			<-oldRelease
			return "stale-val", nil
		})
	}()
	waitForCancel(t, oldEntered, "old flight entered")

	g.Forget("k")

	go func() {
		defer close(newDone)
		v, err := g.Do(context.Background(), "k", func(context.Context) (string, error) {
			newCalls.Add(1)
			close(newEntered)
			<-newRelease
			return "new-val", nil
		})
		if err != nil || v != "new-val" {
			t.Errorf("new flight returned val=%q err=%v", v, err)
		}
	}()
	waitForCancel(t, newEntered, "new flight entered")

	close(oldRelease)
	waitForCancel(t, oldDone, "old flight done")

	joinedCh := make(chan string, 1)
	go func() {
		v, err := g.Do(context.Background(), "k", func(context.Context) (string, error) {
			newCalls.Add(1)
			return "duplicate-val", nil
		})
		if err != nil {
			t.Errorf("joined waiter got err=%v", err)
		}
		joinedCh <- v
	}()

	close(newRelease)
	waitForCancel(t, newDone, "new flight done")
	joinedVal := <-joinedCh

	// Assert
	if got := newCalls.Load(); got != 1 {
		t.Fatalf("stale completion cleared in-flight state; newCalls=%d, want 1", got)
	}
	if joinedVal != "new-val" {
		t.Fatalf("joined waiter got %q, want %q", joinedVal, "new-val")
	}
}
