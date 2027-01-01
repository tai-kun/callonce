package callonce_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tai-kun/callonce"
)

func waitForDone(t *testing.T, ch <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", label)
	}
}

func TestGroupErrorPropagatesToAllWaitersAndAllowsRetry(t *testing.T) {
	// Arrange
	const waiters = 5
	var g callonce.Group[string, string]
	expectedErr := errors.New("boom")
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	errs := make([]error, waiters)
	var wg sync.WaitGroup
	wg.Add(waiters)

	// Act
	for i := range waiters {
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = g.Do(context.Background(), "err-key", func(context.Context) (string, error) {
				if calls.Add(1) == 1 {
					close(entered)
					<-release
				}
				return "", expectedErr
			})
		}(i)
	}

	waitForDone(t, entered, "error flight entered")
	close(release)
	wg.Wait()

	hasAfterErr := g.Has("err-key")
	retryVal, retryErr := g.Do(context.Background(), "err-key", func(context.Context) (string, error) {
		return "recovered", nil
	})

	// Assert
	for i, err := range errs {
		if !errors.Is(err, expectedErr) {
			t.Fatalf("waiter %d got err=%v, want %v", i, err, expectedErr)
		}
	}
	if hasAfterErr {
		t.Fatalf("error result must not be cached")
	}
	if retryErr != nil || retryVal != "recovered" {
		t.Fatalf("retry failed: val=%q err=%v", retryVal, retryErr)
	}
}

func TestGroupReentrantCallReturnsErrReentrantCall(t *testing.T) {
	// Arrange
	var g callonce.Group[string, string]
	var innerErr error

	// Act
	val, err := g.Do(context.Background(), "same", func(ctx context.Context) (string, error) {
		_, innerErr = g.Do(ctx, "same", func(context.Context) (string, error) {
			return "never", nil
		})
		return "outer-ok", nil
	})

	// Assert
	if err != nil {
		t.Fatalf("outer call failed: %v", err)
	}
	if val != "outer-ok" {
		t.Fatalf("got val=%q, want outer-ok", val)
	}
	if !errors.Is(innerErr, callonce.ErrReentrantCall) {
		t.Fatalf("got innerErr=%v, want ErrReentrantCall", innerErr)
	}
}

func TestGroupReentrantCallWithDerivedContext(t *testing.T) {
	// Arrange
	var g callonce.Group[string, string]
	var innerErr error
	type ctxKey struct{}

	// Act
	_, err := g.Do(context.Background(), "same", func(ctx context.Context) (string, error) {
		derived := context.WithValue(ctx, ctxKey{}, "nested")
		_, innerErr = g.Do(derived, "same", func(context.Context) (string, error) {
			return "never", nil
		})
		return "outer", nil
	})

	// Assert
	if err != nil {
		t.Fatalf("outer call failed: %v", err)
	}
	if !errors.Is(innerErr, callonce.ErrReentrantCall) {
		t.Fatalf("got innerErr=%v, want ErrReentrantCall", innerErr)
	}
}

func TestGroupIndirectReentrancyReturnsErrReentrantCall(t *testing.T) {
	// Arrange
	var g callonce.Group[string, string]
	var backErr error

	// Act
	val, err := g.Do(context.Background(), "a", func(ctxA context.Context) (string, error) {
		return g.Do(ctxA, "b", func(ctxB context.Context) (string, error) {
			_, backErr = g.Do(ctxB, "a", func(context.Context) (string, error) {
				return "never", nil
			})
			return "from-b", nil
		})
	})

	// Assert
	if err != nil {
		t.Fatalf("outer call failed: %v", err)
	}
	if val != "from-b" {
		t.Fatalf("got val=%q, want from-b", val)
	}
	if !errors.Is(backErr, callonce.ErrReentrantCall) {
		t.Fatalf("got backErr=%v, want ErrReentrantCall", backErr)
	}
}

func TestGroupNestedDifferentKeyAndDifferentGroupSucceed(t *testing.T) {
	// Arrange
	var g1 callonce.Group[string, string]
	var g2 callonce.Group[string, string]

	// Act
	sameGroupVal, sameGroupErr := g1.Do(context.Background(), "k1", func(ctx context.Context) (string, error) {
		inner, err := g1.Do(ctx, "k2", func(context.Context) (string, error) {
			return "inner-k2", nil
		})
		if err != nil {
			return "", err
		}
		return "k1+" + inner, nil
	})

	diffGroupVal, diffGroupErr := g1.Do(context.Background(), "shared", func(ctx context.Context) (string, error) {
		inner, err := g2.Do(ctx, "shared", func(context.Context) (string, error) {
			return "g2-shared", nil
		})
		if err != nil {
			return "", err
		}
		return "g1+" + inner, nil
	})

	// Assert
	if sameGroupErr != nil || sameGroupVal != "k1+inner-k2" {
		t.Fatalf("same-group diff-key failed: val=%q err=%v", sameGroupVal, sameGroupErr)
	}
	if diffGroupErr != nil || diffGroupVal != "g1+g2-shared" {
		t.Fatalf("diff-group same-key failed: val=%q err=%v", diffGroupVal, diffGroupErr)
	}
}

func TestGroupPanicRecoveredForAllWaitersAndAllowsRetry(t *testing.T) {
	// Arrange
	const waiters = 4
	var g callonce.Group[string, string]
	panicVal := "something exploded"
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	errs := make([]error, waiters)
	var wg sync.WaitGroup
	wg.Add(waiters)

	// Act
	for i := range waiters {
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = g.Do(context.Background(), "panic-key", func(context.Context) (string, error) {
				if calls.Add(1) == 1 {
					close(entered)
					<-release
				}
				panic(panicVal)
			})
		}(i)
	}

	waitForDone(t, entered, "panic flight entered")
	close(release)
	wg.Wait()

	hasAfterPanic := g.Has("panic-key")
	retryVal, retryErr := g.Do(context.Background(), "panic-key", func(context.Context) (string, error) {
		return "retry-ok", nil
	})

	// Assert
	for i, err := range errs {
		if !errors.Is(err, callonce.ErrPanicked) {
			t.Fatalf("waiter %d got err=%v, want ErrPanicked", i, err)
		}
		var pe *callonce.PanicError
		if !errors.As(err, &pe) {
			t.Fatalf("waiter %d err is not *PanicError: %T", i, err)
		}
		if pe.Value != panicVal {
			t.Fatalf("waiter %d got panic value=%v, want %v", i, pe.Value, panicVal)
		}
		if len(pe.Stack) == 0 {
			t.Fatalf("waiter %d got empty panic stack", i)
		}
		if !strings.Contains(pe.Error(), panicVal) {
			t.Fatalf("waiter %d Error()=%q missing panic value %q", i, pe.Error(), panicVal)
		}
	}
	if hasAfterPanic {
		t.Fatalf("panic result must not be cached")
	}
	if retryErr != nil || retryVal != "retry-ok" {
		t.Fatalf("retry after panic failed: val=%q err=%v", retryVal, retryErr)
	}
}

func TestGroupNoGoroutineLeak(t *testing.T) {
	// Arrange
	runtime.GC()
	baseline := runtime.NumGoroutine()
	var g callonce.Group[int, int]

	// Act
	for i := range 50 {
		if _, err := g.Do(context.Background(), i, func(context.Context) (int, error) {
			return i, nil
		}); err != nil {
			t.Fatalf("Do(%d) failed: %v", i, err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		entered := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = g.Do(ctx, i+1000, func(fnCtx context.Context) (int, error) {
				close(entered)
				<-fnCtx.Done()
				return 0, fnCtx.Err()
			})
		}()
		waitForDone(t, entered, "cancel test goroutine entered")
		cancel()
		waitForDone(t, done, "cancel test goroutine done")
	}

	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
		runtime.Gosched()
	}

	// Assert
	if got := runtime.NumGoroutine(); got > baseline {
		t.Fatalf("possible goroutine leak: baseline=%d current=%d", baseline, got)
	}
}
