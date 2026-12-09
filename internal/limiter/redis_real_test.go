// File: internal/limiter/redis_real_test.go
// Author: Asifur Rahman
// Purpose: Tests the Redis token bucket against a real Redis in Docker: sharing, outages and recovery.

package limiter

import (
	"context"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/asifrahman2003/floodGate/internal/testredis"
)

// realClient is configured the way the gateway configures its client.
func realClient(t *testing.T, addr string, timeout time.Duration) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{
		Addr: addr, DialTimeout: timeout, ReadTimeout: timeout, WriteTimeout: timeout,
		PoolTimeout: timeout, ContextTimeoutEnabled: true, MaxRetries: -1,
	})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestRealRedisBucket(t *testing.T) {
	srv := testredis.Start(t)
	c := realClient(t, srv.Addr, time.Second)
	rb, err := NewRedisTokenBucket(TokenBucketConfig{Rate: 60, Period: time.Hour, Burst: 5},
		RedisOptions{Client: c, Prefix: "real:", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}

	for i := range 5 {
		if d := allow(t, rb, "k"); !d.Allowed || d.Remaining != 4-i {
			t.Fatalf("request %d: %+v", i, d)
		}
	}
	d := allow(t, rb, "k")
	// One token a minute; a few milliseconds have passed since the burst.
	if d.Allowed || d.RetryAfter > time.Minute || d.RetryAfter < 59*time.Second {
		t.Fatalf("sixth request: %+v, want refused with about a minute to wait", d)
	}

	ctx := context.Background()
	fields, err := c.HGetAll(ctx, "real:k").Result()
	if err != nil {
		t.Fatal(err)
	}
	// Whole numbers, no exponent: the script formats values itself.
	for name, v := range fields {
		if !regexp.MustCompile(`^\d+$`).MatchString(v) {
			t.Errorf("field %s = %q, want a plain integer", name, v)
		}
	}
	// The bucket refills in 5 minutes, so the key expires then (rounded up
	// to the next millisecond, as PEXPIREAT takes milliseconds).
	if ttl := c.PTTL(ctx, "real:k").Val(); ttl > 5*time.Minute+time.Millisecond || ttl < 4*time.Minute {
		t.Errorf("TTL = %v, want about 5m", ttl)
	}
}

func TestRealRedisSharedByInstances(t *testing.T) {
	// Three clients stand in for three gateway instances. 600 requests race
	// for one key with a burst of 100: exactly 100 may pass, across all of
	// them together.
	srv := testredis.Start(t)
	cfg := TokenBucketConfig{Rate: 1, Period: time.Hour, Burst: 100}
	var instances []*RedisTokenBucket
	for range 3 {
		rb, err := NewRedisTokenBucket(cfg, RedisOptions{Client: realClient(t, srv.Addr, time.Second), Prefix: "shared:", Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		instances = append(instances, rb)
	}

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for i := range 600 {
		wg.Go(func() {
			if allowAsync(t, instances[i%3], "hot") {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()
	if got := allowed.Load(); got != 100 {
		t.Fatalf("allowed %d across 3 instances, want exactly 100", got)
	}
}

func TestRealRedisOutageAndRecovery(t *testing.T) {
	srv := testredis.Start(t)
	const timeout = 50 * time.Millisecond
	rb, err := NewRedisTokenBucket(TokenBucketConfig{Rate: 60, Period: time.Minute, Burst: 10},
		RedisOptions{Client: realClient(t, srv.Addr, timeout), Prefix: "outage:", Timeout: timeout})
	if err != nil {
		t.Fatal(err)
	}
	if d := allow(t, rb, "k"); !d.Allowed {
		t.Fatalf("before the outage: %+v", d)
	}

	// mustFailFast checks that every call errors, and none waits much past
	// the timeout: a stalled Redis must not stall the gateway.
	mustFailFast := func(stage string) {
		t.Helper()
		for i := range 5 {
			start := time.Now()
			_, err := rb.Allow(context.Background(), "k")
			took := time.Since(start)
			if err == nil {
				t.Fatalf("%s, call %d: no error", stage, i)
			}
			if took > 500*time.Millisecond {
				t.Fatalf("%s, call %d: took %v with a %v timeout", stage, i, took, timeout)
			}
		}
	}
	mustRecover := func(stage string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			d, err := rb.Allow(context.Background(), "k")
			if err == nil && d.Allowed {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: never recovered: %+v, %v", stage, d, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	srv.Stop(t) // killed: connections refused
	mustFailFast("Redis stopped")
	// A restarted Redis has an empty script cache, so this also checks that
	// the script is loaded again when EVALSHA reports NOSCRIPT.
	srv.Start(t)
	mustRecover("after restart")

	srv.Pause(t) // frozen: connections open, no answers
	mustFailFast("Redis paused")
	srv.Unpause(t)
	mustRecover("after unpause")
}
