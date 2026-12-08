// File: internal/limiter/sliding_window_test.go
// Author: Asifur Rahman
// Purpose: Tests for the sliding-window counter: per-window limits, the worst-case span, timing and concurrency.

package limiter

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asifrahman2003/floodGate/internal/clock"
)

func newWindow(t testing.TB, cfg SlidingWindowConfig) (*SlidingWindow, *clock.Fake) {
	t.Helper()
	// epoch (2026-01-01 UTC) sits on a minute boundary, so test time 0 is
	// the start of a fixed window for every window length used here.
	clk := clock.NewFake(epoch)
	sw, err := NewSlidingWindow(cfg, clk)
	if err != nil {
		t.Fatalf("NewSlidingWindow(%+v): %v", cfg, err)
	}
	return sw, clk
}

func TestSlidingWindowTiming(t *testing.T) {
	sw, clk := newWindow(t, SlidingWindowConfig{Limit: 3, Window: time.Minute})

	steps := []struct {
		name    string
		advance time.Duration
		want    Decision
	}{
		{"first request", 0,
			Decision{Allowed: true, Limit: 3, Remaining: 2, ResetAfter: 2 * time.Minute}},
		{"second request", 0,
			Decision{Allowed: true, Limit: 3, Remaining: 1, ResetAfter: 2 * time.Minute}},
		{"third request uses the last slot", 0,
			Decision{Allowed: true, Limit: 3, Remaining: 0, ResetAfter: 2 * time.Minute}},
		// The window is full. In the next window those 3 requests count at
		// weight (60s-e)/60s, and one more fits once 3*(60s-e) <= 2*60s,
		// that is at e = 20s. From here that is 60s + 20s away.
		{"fourth request is refused", 0,
			Decision{Allowed: false, Limit: 3, Remaining: 0, ResetAfter: 2 * time.Minute, RetryAfter: 80 * time.Second}},
		{"one nanosecond early is still refused", 80*time.Second - time.Nanosecond,
			Decision{Allowed: false, Limit: 3, Remaining: 0, ResetAfter: 40*time.Second + time.Nanosecond, RetryAfter: time.Nanosecond}},
		{"exactly at RetryAfter it is allowed", time.Nanosecond,
			Decision{Allowed: true, Limit: 3, Remaining: 0, ResetAfter: 100 * time.Second}},
		{"two idle windows later, everything is forgotten", 3 * time.Minute,
			Decision{Allowed: true, Limit: 3, Remaining: 2, ResetAfter: 100 * time.Second}},
	}
	for _, s := range steps {
		clk.Advance(s.advance)
		if got := allow(t, sw, "ip-1"); got != s.want {
			t.Fatalf("%s:\n got  %+v\n want %+v", s.name, got, s.want)
		}
	}
}

func TestSlidingWindowWorstCaseSpan(t *testing.T) {
	// The known weakness, pinned down exactly. Limit 10 per minute.
	// 10 requests land in the last nanosecond of window A. In window B the
	// limiter assumes those 10 were spread over A, so it forgets them
	// gradually: request c (from 0) is allowed once e >= (c+1)*6s. That
	// lets 9 more through by e = 54s, so 19 requests pass in a span of
	// 54s plus 1ns, almost twice the limit. The 10th would need e = 60s,
	// which is already window C.
	const limit = 10
	sw, clk := newWindow(t, SlidingWindowConfig{Limit: limit, Window: time.Minute})

	clk.Advance(time.Minute - time.Nanosecond)
	inA := 0
	for range 2 * limit {
		if allow(t, sw, "k").Allowed {
			inA++
		}
	}
	clk.Advance(time.Nanosecond)

	var inB []time.Duration
	for e := time.Duration(0); e < time.Minute; e += time.Millisecond {
		if allow(t, sw, "k").Allowed {
			inB = append(inB, e)
		}
		clk.Advance(time.Millisecond)
	}

	if inA != limit {
		t.Fatalf("window A allowed %d, want %d", inA, limit)
	}
	if len(inB) != limit-1 {
		t.Fatalf("window B allowed %d, want %d", len(inB), limit-1)
	}
	for c, e := range inB {
		if want := time.Duration(c+1) * 6 * time.Second; e != want {
			t.Fatalf("request %d in window B allowed at %v, want %v", c, e, want)
		}
	}
}

func TestSlidingWindowBoundsUnderRandomTraffic(t *testing.T) {
	// Two guarantees, checked against random bursty traffic:
	//  1. each fixed window allows at most Limit;
	//  2. any span shorter than Window allows at most 2*Limit - 1.
	// Along the way, Remaining and RetryAfter must tell the truth.
	cfg := SlidingWindowConfig{Limit: 8, Window: time.Second}
	w := int64(cfg.Window)
	rng := rand.New(rand.NewPCG(3, 4))

	for trial := range 20 {
		sw, clk := newWindow(t, cfg)
		var times []int64
		var now int64

		for range 5000 {
			if rng.IntN(3) == 0 {
				step := rng.Int64N(int64(400 * time.Millisecond))
				clk.Advance(time.Duration(step))
				now += step
			}
			d := allow(t, sw, "k")
			if d.Allowed {
				times = append(times, now)
			}
			if !d.Allowed && rng.IntN(10) == 0 {
				// Waiting exactly RetryAfter must be enough.
				clk.Advance(d.RetryAfter)
				now += int64(d.RetryAfter)
				if !allow(t, sw, "k").Allowed {
					t.Fatalf("trial %d: refused after waiting RetryAfter %v", trial, d.RetryAfter)
				}
				times = append(times, now)
			}
		}

		perWindow := map[int64]int{}
		for _, ts := range times {
			perWindow[ts/w]++
		}
		for idx, n := range perWindow {
			if n > cfg.Limit {
				t.Fatalf("trial %d: fixed window %d allowed %d, limit %d", trial, idx, n, cfg.Limit)
			}
		}

		j := 0
		for i := range times {
			for j < len(times) && times[j]-times[i] < w {
				j++
			}
			if n := j - i; n > 2*cfg.Limit-1 {
				t.Fatalf("trial %d: %d allowed in one window-length span, bound is %d", trial, n, 2*cfg.Limit-1)
			}
		}
	}
}

func TestSlidingWindowRemainingIsHonest(t *testing.T) {
	// At any instant, exactly Remaining more requests should pass.
	sw, clk := newWindow(t, SlidingWindowConfig{Limit: 5, Window: 10 * time.Second})
	rng := rand.New(rand.NewPCG(5, 6))

	for i := range 200 {
		clk.Advance(time.Duration(rng.Int64N(int64(4 * time.Second))))
		key := fmt.Sprintf("k%d", i%3)
		d := allow(t, sw, key)
		if !d.Allowed {
			continue
		}
		for r := range d.Remaining {
			if !allow(t, sw, key).Allowed {
				t.Fatalf("round %d: Remaining said %d, but request %d was refused", i, d.Remaining, r+1)
			}
		}
		if allow(t, sw, key).Allowed {
			t.Fatalf("round %d: allowed more than Remaining (%d)", i, d.Remaining)
		}
	}
}

func TestSlidingWindowConcurrentOneKey(t *testing.T) {
	const goroutines = 1000
	cfg := SlidingWindowConfig{Limit: 100, Window: time.Hour}
	sw, _ := newWindow(t, cfg)

	var allowed atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range goroutines {
		wg.Go(func() {
			<-start
			if allowAsync(t, sw, "hot") {
				allowed.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()

	if got := allowed.Load(); got != int64(cfg.Limit) {
		t.Fatalf("allowed %d of %d requests, want exactly %d", got, goroutines, cfg.Limit)
	}
}

func TestSlidingWindowConcurrentManyKeys(t *testing.T) {
	const keys, perKey = 50, 40
	cfg := SlidingWindowConfig{Limit: 7, Window: time.Hour}
	sw, _ := newWindow(t, cfg)

	counts := make([]atomic.Int64, keys)
	var wg sync.WaitGroup
	for k := range keys {
		for range perKey {
			wg.Go(func() {
				if allowAsync(t, sw, fmt.Sprintf("ip-%d", k)) {
					counts[k].Add(1)
				}
			})
		}
	}
	wg.Wait()

	for k := range keys {
		if got := counts[k].Load(); got != int64(cfg.Limit) {
			t.Fatalf("key %d: allowed %d, want %d", k, got, cfg.Limit)
		}
	}
}

func TestSlidingWindowClockGoingBackwards(t *testing.T) {
	sw, clk := newWindow(t, SlidingWindowConfig{Limit: 2, Window: time.Minute})

	clk.Advance(90 * time.Second) // 30s into window 1
	allow(t, sw, "k")
	allow(t, sw, "k")

	clk.Advance(-time.Minute) // back into window 0
	if d := allow(t, sw, "k"); d.Allowed {
		t.Fatalf("allowed after the clock went back a window: %+v", d)
	}
	clk.Advance(time.Minute) // where it was
	if d := allow(t, sw, "k"); d.Allowed {
		t.Fatalf("allowed when the clock returned: %+v", d)
	}
	clk.Advance(2 * time.Minute) // well clear of both windows
	if d := allow(t, sw, "k"); !d.Allowed {
		t.Fatalf("refused long after the limit cleared: %+v", d)
	}
}

func TestSlidingWindowLargeClockJumpBack(t *testing.T) {
	// Fill the limit with the previous window still weighing in, then send
	// the clock back a century. Without clamping elapsed, prev*(Window-elapsed)
	// overflows int64, wraps negative and lets requests through.
	sw, clk := newWindow(t, SlidingWindowConfig{Limit: 3, Window: time.Minute})

	for range 3 {
		allow(t, sw, "k")
	}
	clk.Advance(100 * time.Second) // 40s into the next window: prev 3 counts 1 slot
	allow(t, sw, "k")
	allow(t, sw, "k")

	clk.Advance(-100 * 365 * 24 * time.Hour)
	d := allow(t, sw, "k")
	if d.Allowed {
		t.Fatalf("allowed after a century-long jump back: %+v", d)
	}
	if d.RetryAfter <= 0 || d.RetryAfter > 2*time.Minute {
		t.Fatalf("RetryAfter %v after a jump back, want within (0, 2m]", d.RetryAfter)
	}
}

func TestSlidingWindowKeysAreIndependent(t *testing.T) {
	sw, _ := newWindow(t, SlidingWindowConfig{Limit: 1, Window: time.Minute})

	if !allow(t, sw, "a").Allowed {
		t.Fatal("first request for a was refused")
	}
	if allow(t, sw, "a").Allowed {
		t.Fatal("second request for a was allowed")
	}
	if !allow(t, sw, "b").Allowed {
		t.Fatal("b was refused because a was over its limit")
	}
}

func TestSlidingWindowRejectsBadConfig(t *testing.T) {
	bad := []SlidingWindowConfig{
		{Limit: 0, Window: time.Second},
		{Limit: -1, Window: time.Second},
		{Limit: 1, Window: 0},
		{Limit: 1, Window: -time.Second},
		// (2*Limit+1)*Window does not fit in an int64.
		{Limit: math.MaxInt32 * 64, Window: 24 * time.Hour},
	}
	for _, cfg := range bad {
		_, err := NewSlidingWindow(cfg, clock.Real{})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("NewSlidingWindow(%+v) error = %v, want ErrInvalidConfig", cfg, err)
		}
	}
}

func TestFloorDiv(t *testing.T) {
	cases := []struct{ a, b, want int64 }{
		{7, 2, 3}, {6, 2, 3}, {0, 5, 0},
		{-1, 60, -1}, {-60, 60, -1}, {-61, 60, -2},
		{7, -2, -4},
	}
	for _, c := range cases {
		if got := floorDiv(c.a, c.b); got != c.want {
			t.Errorf("floorDiv(%d, %d) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
}

func BenchmarkSlidingWindowOneKey(b *testing.B) {
	sw, err := NewSlidingWindow(SlidingWindowConfig{Limit: 1_000_000, Window: time.Second}, clock.Real{})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = sw.Allow(ctx, "hot")
		}
	})
}
