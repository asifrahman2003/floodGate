// File: internal/limiter/redis_bucket_test.go
// Author: Asifur Rahman
// Purpose: Tests the Redis token bucket on miniredis, where the test controls Redis's clock.

package limiter

import (
	"context"
	"errors"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/asifrahman2003/floodGate/internal/clock"
)

// fakeRedis is a miniredis whose TIME and key expiry move only when told.
type fakeRedis struct {
	*miniredis.Miniredis
	now time.Time
}

func newFakeRedis(t *testing.T) (*fakeRedis, *redis.Client) {
	t.Helper()
	m := miniredis.RunT(t)
	fr := &fakeRedis{Miniredis: m, now: epoch}
	m.SetTime(epoch)
	c := redis.NewClient(&redis.Options{Addr: m.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = c.Close() })
	return fr, c
}

// advance moves Redis's clock (what TIME returns) and its key expiry together.
func (f *fakeRedis) advance(d time.Duration) {
	f.now = f.now.Add(d)
	f.SetTime(f.now)
	if d > 0 {
		f.FastForward(d)
	}
}

func newRedisBucket(t *testing.T, c *redis.Client, cfg TokenBucketConfig) *RedisTokenBucket {
	t.Helper()
	rb, err := NewRedisTokenBucket(cfg, RedisOptions{Client: c, Prefix: "test:", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return rb
}

func TestRedisBucketBurstThenRefill(t *testing.T) {
	fr, c := newFakeRedis(t)
	rb := newRedisBucket(t, c, TokenBucketConfig{Rate: 5, Period: time.Minute, Burst: 2})

	steps := []struct {
		name    string
		advance time.Duration
		want    Decision
	}{
		{"first", 0, Decision{Allowed: true, Limit: 2, Remaining: 1, ResetAfter: 12 * time.Second}},
		{"second", 0, Decision{Allowed: true, Limit: 2, Remaining: 0, ResetAfter: 24 * time.Second}},
		{"refused", 0, Decision{Limit: 2, ResetAfter: 24 * time.Second, RetryAfter: 12 * time.Second}},
		{"one microsecond early", 12*time.Second - time.Microsecond,
			Decision{Limit: 2, ResetAfter: 12*time.Second + time.Microsecond, RetryAfter: time.Microsecond}},
		{"exactly on time", time.Microsecond, Decision{Allowed: true, Limit: 2, ResetAfter: 24 * time.Second}},
		{"after a long idle, full not overfull", time.Hour,
			Decision{Allowed: true, Limit: 2, Remaining: 1, ResetAfter: 12 * time.Second}},
	}
	for _, s := range steps {
		fr.advance(s.advance)
		if got := allow(t, rb, "ip-1"); got != s.want {
			t.Fatalf("%s:\n got  %+v\n want %+v", s.name, got, s.want)
		}
	}
}

func TestRedisBucketMatchesInMemoryBucket(t *testing.T) {
	// The same random traffic, on the same timeline, through both buckets.
	// Every decision must be identical: Redis mode is the same algorithm,
	// only stored elsewhere. Steps are whole microseconds, Redis's resolution.
	cfg := TokenBucketConfig{Rate: 7, Period: time.Second, Burst: 4}
	rng := rand.New(rand.NewPCG(7, 8))

	fr, c := newFakeRedis(t)
	rb := newRedisBucket(t, c, cfg)
	clk := clock.NewFake(epoch)
	mem, err := NewTokenBucket(cfg, clk)
	if err != nil {
		t.Fatal(err)
	}

	for i := range 3000 {
		if rng.IntN(3) == 0 {
			step := time.Duration(rng.Int64N(400_000)) * time.Microsecond
			fr.advance(step)
			clk.Advance(step)
		}
		key := "k" + strconv.Itoa(rng.IntN(3))
		got, want := allow(t, rb, key), allow(t, mem, key)
		// Each rounds waits up at its own resolution: nanoseconds in
		// memory, microseconds in Redis. Rounded up to microseconds, the
		// in-memory waits must match exactly.
		want.ResetAfter, want.RetryAfter = ceilMicro(want.ResetAfter), ceilMicro(want.RetryAfter)
		if got != want {
			t.Fatalf("request %d (%s): redis %+v, memory %+v", i, key, got, want)
		}
	}
}

func ceilMicro(d time.Duration) time.Duration {
	return time.Duration(ceilDiv(int64(d), int64(time.Microsecond))) * time.Microsecond
}

func TestRedisBucketStoresExactMicroseconds(t *testing.T) {
	// Redis would write a bare Lua number with 14 significant digits,
	// rounding a 16-digit microsecond timestamp. The script must not.
	fr, c := newFakeRedis(t)
	rb := newRedisBucket(t, c, TokenBucketConfig{Rate: 1, Period: time.Minute, Burst: 3})
	fr.advance(123_457 * time.Microsecond)
	allow(t, rb, "k")

	got := fr.HGet("test:k", "t")
	if want := strconv.FormatInt(fr.now.UnixMicro(), 10); got != want {
		t.Fatalf("stored time %q, want exactly %q", got, want)
	}
}

func TestRedisBucketExpiresWhenFull(t *testing.T) {
	// 5/min, burst 2: an empty bucket is full after 24s, so the key may
	// expire then and not before.
	fr, c := newFakeRedis(t)
	rb := newRedisBucket(t, c, TokenBucketConfig{Rate: 5, Period: time.Minute, Burst: 2})
	allow(t, rb, "k")
	if ttl := fr.TTL("test:k"); ttl != 24*time.Second {
		t.Fatalf("TTL = %v, want 24s", ttl)
	}
	fr.advance(24*time.Second - time.Millisecond)
	if !fr.Exists("test:k") {
		t.Fatal("key expired before its bucket could be full")
	}
	fr.advance(time.Millisecond)
	if fr.Exists("test:k") {
		t.Fatal("key did not expire once its bucket was full")
	}
	if d := allow(t, rb, "k"); !d.Allowed || d.Remaining != 1 {
		t.Fatalf("after expiry got %+v, want a full bucket", d)
	}
}

func TestRedisBucketClockGoingBackwards(t *testing.T) {
	fr, c := newFakeRedis(t)
	rb := newRedisBucket(t, c, TokenBucketConfig{Rate: 5, Period: time.Minute, Burst: 1})
	allow(t, rb, "k")
	fr.advance(-time.Minute)
	if allow(t, rb, "k").Allowed {
		t.Fatal("allowed after Redis's clock went back")
	}
	fr.advance(time.Minute)
	if allow(t, rb, "k").Allowed {
		t.Fatal("allowed when the clock came back to where it was")
	}
	fr.advance(12 * time.Second)
	if !allow(t, rb, "k").Allowed {
		t.Fatal("refused after a full token time")
	}
}

func TestRedisBucketConcurrentOneKey(t *testing.T) {
	_, c := newFakeRedis(t)
	rb := newRedisBucket(t, c, TokenBucketConfig{Rate: 1, Period: time.Hour, Burst: 100})

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 500 {
		wg.Go(func() {
			if allowAsync(t, rb, "hot") {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()
	if got := allowed.Load(); got != 100 {
		t.Fatalf("allowed %d, want exactly 100", got)
	}
}

func TestRedisBucketKeys(t *testing.T) {
	fr, c := newFakeRedis(t)
	rb := newRedisBucket(t, c, TokenBucketConfig{Rate: 1, Period: time.Minute, Burst: 1})

	allow(t, rb, "203.0.113.9")
	if !fr.Exists("test:203.0.113.9") {
		t.Fatalf("expected key test:203.0.113.9, have %v", fr.Keys())
	}

	long := strings.Repeat("x", 5000)
	allow(t, rb, long)
	for _, k := range fr.Keys() {
		if len(k) > 100 {
			t.Fatalf("a %d-byte key reached Redis", len(k))
		}
	}
	if allow(t, rb, long).Allowed {
		t.Fatal("the hashed long key did not keep its count")
	}
}

func TestRedisBucketErrors(t *testing.T) {
	fr, c := newFakeRedis(t)
	rb := newRedisBucket(t, c, TokenBucketConfig{Rate: 1, Period: time.Minute, Burst: 1})

	fr.SetError("LOADING Redis is loading the dataset in memory")
	if _, err := rb.Allow(context.Background(), "k"); err == nil {
		t.Fatal("no error while Redis returns errors")
	}
	fr.SetError("")

	fr.Close()
	start := time.Now()
	if _, err := rb.Allow(context.Background(), "k"); err == nil {
		t.Fatal("no error with Redis gone")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("a failed check took %v; it must fail within its timeout", took)
	}
}

func TestRedisBucketRejectsBadConfig(t *testing.T) {
	_, c := newFakeRedis(t)
	ok := TokenBucketConfig{Rate: 1, Period: time.Second, Burst: 1}
	cases := []struct {
		name string
		cfg  TokenBucketConfig
		opts RedisOptions
	}{
		{"bad bucket", TokenBucketConfig{}, RedisOptions{Client: c, Timeout: time.Second}},
		{"no client", ok, RedisOptions{Timeout: time.Second}},
		{"no timeout", ok, RedisOptions{Client: c}},
		{"period below a microsecond", TokenBucketConfig{Rate: 1, Period: 1500 * time.Nanosecond, Burst: 1}, RedisOptions{Client: c, Timeout: time.Second}},
		{"past 2^53", TokenBucketConfig{Rate: 1, Period: time.Hour, Burst: 3_000_000}, RedisOptions{Client: c, Timeout: time.Second}},
	}
	for _, tc := range cases {
		if _, err := NewRedisTokenBucket(tc.cfg, tc.opts); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: error = %v, want ErrInvalidConfig", tc.name, err)
		}
	}
	// The largest burst that fits for a one-hour period is accepted.
	maxBurst := int((maxExact - 1) / time.Hour.Microseconds())
	if _, err := NewRedisTokenBucket(TokenBucketConfig{Rate: 1, Period: time.Hour, Burst: maxBurst}, RedisOptions{Client: c, Timeout: time.Second}); err != nil {
		t.Errorf("burst %d for 1h rejected: %v", maxBurst, err)
	}
}

func TestRedisBucketPrefixesSeparateRules(t *testing.T) {
	_, c := newFakeRedis(t)
	cfg := TokenBucketConfig{Rate: 1, Period: time.Minute, Burst: 1}
	a, _ := NewRedisTokenBucket(cfg, RedisOptions{Client: c, Prefix: "fg:a:", Timeout: time.Second})
	b, _ := NewRedisTokenBucket(cfg, RedisOptions{Client: c, Prefix: "fg:b:", Timeout: time.Second})
	allow(t, a, "ip")
	if !allow(t, b, "ip").Allowed {
		t.Fatal("rule b was limited by rule a's count")
	}
}
