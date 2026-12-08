// File: internal/limiter/token_bucket_test.go
// Author: Asifur Rahman
// Purpose: Tests for the token bucket: refill timing, burst limits, concurrency and bad configs.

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

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func newBucket(t testing.TB, cfg TokenBucketConfig) (*TokenBucket, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(epoch)
	tb, err := NewTokenBucket(cfg, clk)
	if err != nil {
		t.Fatalf("NewTokenBucket(%+v): %v", cfg, err)
	}
	return tb, clk
}

// allowAsync is allow for use inside goroutines, where t.Fatal is not allowed.
func allowAsync(t testing.TB, l Limiter, key string) bool {
	d, err := l.Allow(context.Background(), key)
	if err != nil {
		t.Errorf("Allow(%q): %v", key, err)
	}
	return d.Allowed
}

func allow(t testing.TB, l Limiter, key string) Decision {
	t.Helper()
	d, err := l.Allow(context.Background(), key)
	if err != nil {
		t.Fatalf("Allow(%q): %v", key, err)
	}
	return d
}

func TestTokenBucketBurstThenRefill(t *testing.T) {
	// PropSight's ai-chat rule: 5 per minute, burst 2. One token every 12s.
	tb, clk := newBucket(t, TokenBucketConfig{Rate: 5, Period: time.Minute, Burst: 2})

	steps := []struct {
		name    string
		advance time.Duration
		want    Decision
	}{
		{"first request spends one of two tokens", 0,
			Decision{Allowed: true, Limit: 2, Remaining: 1, ResetAfter: 12 * time.Second}},
		{"second request empties the bucket", 0,
			Decision{Allowed: true, Limit: 2, Remaining: 0, ResetAfter: 24 * time.Second}},
		{"third request is refused until the next token", 0,
			Decision{Allowed: false, Limit: 2, Remaining: 0, ResetAfter: 24 * time.Second, RetryAfter: 12 * time.Second}},
		{"one nanosecond early is still refused", 12*time.Second - time.Nanosecond,
			Decision{Allowed: false, Limit: 2, Remaining: 0, ResetAfter: 12*time.Second + time.Nanosecond, RetryAfter: time.Nanosecond}},
		{"exactly at RetryAfter it is allowed", time.Nanosecond,
			Decision{Allowed: true, Limit: 2, Remaining: 0, ResetAfter: 24 * time.Second}},
		{"after a long idle the bucket is full, not overfull", time.Hour,
			Decision{Allowed: true, Limit: 2, Remaining: 1, ResetAfter: 12 * time.Second}},
	}
	for _, s := range steps {
		clk.Advance(s.advance)
		if got := allow(t, tb, "ip-1"); got != s.want {
			t.Fatalf("%s:\n got  %+v\n want %+v", s.name, got, s.want)
		}
	}
}

func TestTokenBucketRetryAfterIsHonest(t *testing.T) {
	// Rate 3 per second does not divide a second evenly, so this checks the
	// rounding: waiting exactly RetryAfter must always be enough.
	tb, clk := newBucket(t, TokenBucketConfig{Rate: 3, Period: time.Second, Burst: 1})

	allow(t, tb, "k")
	for i := range 50 {
		d := allow(t, tb, "k")
		if d.Allowed {
			t.Fatalf("round %d: allowed with an empty bucket", i)
		}
		clk.Advance(d.RetryAfter)
		if d := allow(t, tb, "k"); !d.Allowed {
			t.Fatalf("round %d: refused after waiting RetryAfter: %+v", i, d)
		}
	}
}

func TestTokenBucketExactCountOverLongRun(t *testing.T) {
	// A request every millisecond for 300s against 3 per second, burst 2.
	// After the opening burst the bucket never fills again (each token is
	// spent within a millisecond of being earned), so no refill is capped
	// away. It earns exactly 900 tokens by t=300s and starts with 2, so
	// exactly 902 requests pass, the last one at exactly t=300s. Float token
	// counts tend to miss that last one.
	//
	// With burst 1 the count would be 899, not 901: the bucket would sit full
	// for part of each millisecond and lose the refill in that gap.
	tb, clk := newBucket(t, TokenBucketConfig{Rate: 3, Period: time.Second, Burst: 2})

	allowed := 0
	for ms := 0; ms <= 300_000; ms++ {
		if allow(t, tb, "k").Allowed {
			allowed++
		}
		clk.Advance(time.Millisecond)
	}
	if allowed != 902 {
		t.Fatalf("allowed %d requests, want exactly 902", allowed)
	}
}

func TestTokenBucketNeverExceedsLimitInAnyWindow(t *testing.T) {
	// In any span of length w, a token bucket can allow at most
	// Burst + Rate*w/Period requests: a full bucket plus what refills during w.
	cfg := TokenBucketConfig{Rate: 10, Period: time.Second, Burst: 5}
	rng := rand.New(rand.NewPCG(1, 2))

	for trial := range 20 {
		tb, clk := newBucket(t, cfg)
		var times []time.Duration
		var now time.Duration

		// Random traffic with clusters, so bursts often land right as tokens
		// come back, which is the "edge of the window" case.
		for range 5000 {
			if rng.IntN(4) == 0 {
				step := time.Duration(rng.Int64N(int64(300 * time.Millisecond)))
				clk.Advance(step)
				now += step
			}
			if allow(t, tb, "k").Allowed {
				times = append(times, now)
			}
		}

		for _, w := range []time.Duration{0, time.Millisecond, 100 * time.Millisecond, time.Second, 7 * time.Second} {
			bound := cfg.Burst + int(int64(cfg.Rate)*int64(w)/int64(cfg.Period))
			j := 0
			for i := range times {
				for j < len(times) && times[j]-times[i] <= w {
					j++
				}
				if n := j - i; n > bound {
					t.Fatalf("trial %d: %d requests allowed within %v starting at %v, bound is %d",
						trial, n, w, times[i], bound)
				}
			}
		}
	}
}

func TestTokenBucketBurstAtRefillEdge(t *testing.T) {
	// Drain the bucket, wait exactly long enough for k tokens, then fire a
	// burst. Exactly k may pass: no more, however the burst is timed.
	cfg := TokenBucketConfig{Rate: 100, Period: time.Minute, Burst: 10}
	tb, clk := newBucket(t, cfg)

	for range cfg.Burst {
		allow(t, tb, "k")
	}
	perToken := time.Minute / 100
	for k := 1; k <= cfg.Burst; k++ {
		clk.Advance(time.Duration(k) * perToken)
		got := 0
		for range 3 * cfg.Burst {
			if allow(t, tb, "k").Allowed {
				got++
			}
		}
		if got != k {
			t.Fatalf("after %d token times, %d requests passed, want %d", k, got, k)
		}
	}
}

func TestTokenBucketConcurrentOneKey(t *testing.T) {
	// 1,000 goroutines race for one key with the clock frozen. Exactly Burst
	// must win: one more would mean the lock is not doing its job.
	const goroutines = 1000
	cfg := TokenBucketConfig{Rate: 1, Period: time.Hour, Burst: 100}
	tb, _ := newBucket(t, cfg)

	var allowed atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range goroutines {
		wg.Go(func() {
			<-start
			if allowAsync(t, tb, "hot") {
				allowed.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()

	if got := allowed.Load(); got != int64(cfg.Burst) {
		t.Fatalf("allowed %d of %d requests, want exactly %d", got, goroutines, cfg.Burst)
	}
}

func TestTokenBucketConcurrentManyKeys(t *testing.T) {
	// Each key has its own bucket, so 50 keys hammered at once each get
	// exactly Burst.
	const keys, perKey = 50, 40
	cfg := TokenBucketConfig{Rate: 1, Period: time.Hour, Burst: 7}
	tb, _ := newBucket(t, cfg)

	counts := make([]atomic.Int64, keys)
	var wg sync.WaitGroup
	for k := range keys {
		for range perKey {
			wg.Go(func() {
				if allowAsync(t, tb, fmt.Sprintf("ip-%d", k)) {
					counts[k].Add(1)
				}
			})
		}
	}
	wg.Wait()

	for k := range keys {
		if got := counts[k].Load(); got != int64(cfg.Burst) {
			t.Fatalf("key %d: allowed %d, want %d", k, got, cfg.Burst)
		}
	}
}

func TestTokenBucketConcurrentWithMovingClock(t *testing.T) {
	// Time moves while goroutines race. The exact count depends on timing,
	// but it can never exceed a full bucket plus what refilled meanwhile.
	cfg := TokenBucketConfig{Rate: 1000, Period: time.Second, Burst: 50}
	tb, clk := newBucket(t, cfg)

	const ticks, tick = 100, time.Millisecond
	var allowed atomic.Int64
	var wg sync.WaitGroup
	done := make(chan struct{})
	for range 64 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				if allowAsync(t, tb, "k") {
					allowed.Add(1)
				}
			}
		})
	}
	for range ticks {
		clk.Advance(tick)
	}
	close(done)
	wg.Wait()

	refilled := int64(cfg.Rate) * int64(ticks*tick) / int64(cfg.Period)
	if bound := int64(cfg.Burst) + refilled; allowed.Load() > bound {
		t.Fatalf("allowed %d, more than burst plus refill (%d)", allowed.Load(), bound)
	}
}

func TestTokenBucketKeysAreIndependent(t *testing.T) {
	tb, _ := newBucket(t, TokenBucketConfig{Rate: 1, Period: time.Minute, Burst: 1})

	if !allow(t, tb, "a").Allowed {
		t.Fatal("first request for a was refused")
	}
	if allow(t, tb, "a").Allowed {
		t.Fatal("second request for a was allowed")
	}
	if !allow(t, tb, "b").Allowed {
		t.Fatal("b was refused because a was over its limit")
	}
}

func TestTokenBucketClockGoingBackwards(t *testing.T) {
	// If the clock jumps back and then forward again, the time in between
	// must not be paid out twice.
	tb, clk := newBucket(t, TokenBucketConfig{Rate: 5, Period: time.Minute, Burst: 1})

	allow(t, tb, "k")
	clk.Advance(-time.Minute)
	if d := allow(t, tb, "k"); d.Allowed {
		t.Fatalf("allowed after the clock went back: %+v", d)
	}
	clk.Advance(time.Minute)
	if d := allow(t, tb, "k"); d.Allowed {
		t.Fatalf("allowed when the clock returned to where it was: %+v", d)
	}
	clk.Advance(12 * time.Second)
	if d := allow(t, tb, "k"); !d.Allowed {
		t.Fatalf("refused after a full token time: %+v", d)
	}
}

func TestTokenBucketLongIdleDoesNotOverflow(t *testing.T) {
	// A huge rate times a century of idle time would overflow int64 if the
	// refill multiplied before checking.
	cfg := TokenBucketConfig{Rate: math.MaxInt32, Period: time.Nanosecond, Burst: 1000}
	tb, clk := newBucket(t, cfg)

	for range cfg.Burst {
		allow(t, tb, "k")
	}
	clk.Advance(100 * 365 * 24 * time.Hour)
	d := allow(t, tb, "k")
	if !d.Allowed || d.Remaining != cfg.Burst-1 {
		t.Fatalf("after a long idle got %+v, want allowed with %d remaining", d, cfg.Burst-1)
	}
}

func TestTokenBucketRejectsBadConfig(t *testing.T) {
	bad := []TokenBucketConfig{
		{Rate: 0, Period: time.Second, Burst: 1},
		{Rate: -1, Period: time.Second, Burst: 1},
		{Rate: 1, Period: 0, Burst: 1},
		{Rate: 1, Period: -time.Second, Burst: 1},
		{Rate: 1, Period: time.Second, Burst: 0},
		{Rate: 1, Period: time.Second, Burst: -5},
		// Burst*Period does not fit in an int64.
		{Rate: 1, Period: 24 * time.Hour, Burst: math.MaxInt32 * 64},
	}
	for _, cfg := range bad {
		_, err := NewTokenBucket(cfg, clock.Real{})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("NewTokenBucket(%+v) error = %v, want ErrInvalidConfig", cfg, err)
		}
	}
}

func TestCeilDiv(t *testing.T) {
	cases := []struct{ a, b, want int64 }{
		{0, 3, 0}, {1, 3, 1}, {3, 3, 1}, {4, 3, 2},
		{math.MaxInt64, 1, math.MaxInt64},
		{math.MaxInt64, 2, math.MaxInt64/2 + 1},
	}
	for _, c := range cases {
		if got := ceilDiv(c.a, c.b); got != c.want {
			t.Errorf("ceilDiv(%d, %d) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
}

func BenchmarkTokenBucketOneKey(b *testing.B) {
	tb, err := NewTokenBucket(TokenBucketConfig{Rate: 1_000_000, Period: time.Second, Burst: 1000}, clock.Real{})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = tb.Allow(ctx, "hot")
		}
	})
}
