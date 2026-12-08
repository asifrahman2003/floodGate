// File: internal/limiter/cleanup_test.go
// Author: Asifur Rahman
// Purpose: Tests that eviction never changes a decision, that it bounds memory, and that limiters work on every store.

package limiter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asifrahman2003/floodGate/internal/clock"
	"github.com/asifrahman2003/floodGate/internal/store"
)

var storeKinds = []store.Kind{store.Global, store.Sharded, store.SyncMap}

// cleanable is what these tests need from both limiters.
type cleanable interface {
	Limiter
	Cleaner
	Len() int
}

func newLimiters(t *testing.T, kind store.Kind, clk clock.Clock) map[string]cleanable {
	t.Helper()
	opts := store.Options{Kind: kind}
	tb, err := NewTokenBucket(TokenBucketConfig{Rate: 5, Period: time.Minute, Burst: 3, Store: opts}, clk)
	if err != nil {
		t.Fatal(err)
	}
	sw, err := NewSlidingWindow(SlidingWindowConfig{Limit: 3, Window: time.Minute, Store: opts}, clk)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]cleanable{"token-bucket": tb, "sliding-window": sw}
}

func TestCleanupNeverChangesADecision(t *testing.T) {
	// Two limiters see the same traffic; one runs Cleanup after every step,
	// the other never does. If eviction ever dropped state that still
	// mattered, their decisions would differ.
	for _, kind := range storeKinds {
		clk := clock.NewFake(epoch)
		cleaned, kept := newLimiters(t, kind, clk), newLimiters(t, kind, clk)

		for name := range cleaned {
			t.Run(fmt.Sprintf("%s/%s", kind, name), func(t *testing.T) {
				clk.Set(epoch)
				steps := []time.Duration{0, 0, 0, 0, 5 * time.Second, 30 * time.Second,
					35 * time.Second, 59 * time.Second, time.Minute, 61 * time.Second,
					2 * time.Minute, 3 * time.Minute, 0, 0, 0, 0, 10 * time.Minute}
				evicted := 0
				for i, step := range steps {
					clk.Advance(step)
					evicted += cleaned[name].Cleanup()
					for k := range 3 {
						key := fmt.Sprintf("ip-%d", (i+k)%5)
						a, b := allow(t, cleaned[name], key), allow(t, kept[name], key)
						if a != b {
							t.Fatalf("step %d, %s: with cleanup %+v, without %+v", i, key, a, b)
						}
					}
				}
				if evicted == 0 {
					t.Fatal("cleanup never evicted anything, so this test proved nothing")
				}
			})
		}
	}
}

func TestCleanupBoundsMemory(t *testing.T) {
	for _, kind := range storeKinds {
		clk := clock.NewFake(epoch)
		for name, l := range newLimiters(t, kind, clk) {
			t.Run(fmt.Sprintf("%s/%s", kind, name), func(t *testing.T) {
				for i := range 10_000 {
					allow(t, l, fmt.Sprintf("one-off-%d", i))
				}
				if n := l.Len(); n != 10_000 {
					t.Fatalf("Len() = %d, want 10000", n)
				}
				if removed := l.Cleanup(); removed != 0 {
					t.Fatalf("Cleanup removed %d keys that were just used", removed)
				}
				clk.Advance(time.Hour)
				allow(t, l, "still-here")
				if removed := l.Cleanup(); removed != 10_000 {
					t.Fatalf("Cleanup removed %d, want 10000", removed)
				}
				if n := l.Len(); n != 1 {
					t.Fatalf("Len() = %d after cleanup, want 1", n)
				}
			})
		}
	}
}

func TestEvictionWaitsExactlyLongEnough(t *testing.T) {
	// Token bucket 5/min, burst 3: an empty bucket is full again after 36s.
	// Sliding window: two whole windows, 120s after the last use.
	clk := clock.NewFake(epoch)
	ls := newLimiters(t, store.Sharded, clk)
	ttl := map[string]time.Duration{"token-bucket": 36 * time.Second, "sliding-window": 2 * time.Minute}

	for name, l := range ls {
		clk.Set(epoch)
		allow(t, l, "k")
		clk.Advance(ttl[name])
		if removed := l.Cleanup(); removed != 0 {
			t.Errorf("%s: evicted at exactly its idle limit", name)
		}
		clk.Advance(time.Nanosecond)
		if removed := l.Cleanup(); removed != 1 {
			t.Errorf("%s: not evicted 1ns past its idle limit", name)
		}
	}
}

func TestRunCleanupEvictsInBackground(t *testing.T) {
	clk := clock.NewFake(epoch)
	tb, err := NewTokenBucket(TokenBucketConfig{Rate: 1, Period: time.Second, Burst: 1}, clk)
	if err != nil {
		t.Fatal(err)
	}
	allow(t, tb, "k")
	clk.Advance(time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		RunCleanup(ctx, tb, time.Millisecond)
		close(done)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for tb.Len() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("background cleanup did not evict the idle key")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RunCleanup did not return after its context was cancelled")
	}
}

func TestConcurrentOneKeyOnEveryStore(t *testing.T) {
	// The exact-count test from M1, repeated on each store kind.
	for _, kind := range storeKinds {
		opts := store.Options{Kind: kind}
		tb, err := NewTokenBucket(TokenBucketConfig{Rate: 1, Period: time.Hour, Burst: 100, Store: opts}, clock.NewFake(epoch))
		if err != nil {
			t.Fatal(err)
		}
		sw, err := NewSlidingWindow(SlidingWindowConfig{Limit: 100, Window: time.Hour, Store: opts}, clock.NewFake(epoch))
		if err != nil {
			t.Fatal(err)
		}
		for name, l := range map[string]Limiter{"token-bucket": tb, "sliding-window": sw} {
			var allowed atomic.Int64
			var wg sync.WaitGroup
			start := make(chan struct{})
			for range 1000 {
				wg.Go(func() {
					<-start
					if allowAsync(t, l, "hot") {
						allowed.Add(1)
					}
				})
			}
			close(start)
			wg.Wait()
			if got := allowed.Load(); got != 100 {
				t.Errorf("%s on %s: allowed %d, want exactly 100", name, kind, got)
			}
		}
	}
}

func TestBadStoreOptionsAreConfigErrors(t *testing.T) {
	bad := store.Options{Kind: "nope"}
	if _, err := NewTokenBucket(TokenBucketConfig{Rate: 1, Period: time.Second, Burst: 1, Store: bad}, clock.Real{}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("token bucket with an unknown store kind: error = %v, want ErrInvalidConfig", err)
	}
	if _, err := NewSlidingWindow(SlidingWindowConfig{Limit: 1, Window: time.Second, Store: bad}, clock.Real{}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("sliding window with an unknown store kind: error = %v, want ErrInvalidConfig", err)
	}
}
