// File: internal/limiter/store_bench_test.go
// Author: Asifur Rahman
// Purpose: Benchmarks each store under parallel load: one hot key, many known keys, and new keys.

package limiter

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asifrahman2003/floodGate/internal/clock"
	"github.com/asifrahman2003/floodGate/internal/store"
)

// BenchmarkStores measures Allow through a token bucket on each store, with
// every core hammering at once (run with -cpu 1,2,4,8 to vary the cores).
//
//   - hot-key: every request is for one key, like one caller flooding.
//     All requests need the same lock, whatever the store.
//   - many-keys: requests spread over 100,000 known keys, like normal
//     traffic from many callers. Here the stores differ in how often two
//     cores want the same lock.
//
// It uses the real clock: the fake clock has its own mutex, which would add
// contention that production does not have.
func BenchmarkStores(b *testing.B) {
	scenarios := []struct {
		name string
		keys int
	}{
		{"hot-key", 1},
		{"many-keys", 100_000},
	}
	for _, kind := range storeKinds {
		for _, sc := range scenarios {
			b.Run(fmt.Sprintf("store=%s/keys=%s", kind, sc.name), func(b *testing.B) {
				benchAllow(b, kind, sc.keys)
			})
		}
	}
}

func benchAllow(b *testing.B, kind store.Kind, n int) {
	// A rate so high every request is allowed, so the work per call is the
	// same in every run and only the locking differs.
	tb, err := NewTokenBucket(TokenBucketConfig{
		Rate: 1_000_000_000, Period: time.Second, Burst: 1_000_000,
		Store: store.Options{Kind: kind},
	}, clock.Real{})
	if err != nil {
		b.Fatal(err)
	}

	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("203.0.113.%d:%d", i%256, i)
	}
	// Warm up: create every key first, so the timed part measures lookups
	// and updates, not map growth.
	ctx := context.Background()
	for _, k := range keys {
		if _, err := tb.Allow(ctx, k); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		// Each goroutine walks the keys from its own random start with a
		// prime stride, so goroutines rarely line up on the same key.
		i := rand.IntN(n)
		for pb.Next() {
			if _, err := tb.Allow(ctx, keys[i]); err != nil {
				b.Error(err)
				return
			}
			i += 7919
			if i >= n {
				i %= n
			}
		}
	})
}

// BenchmarkInserts measures Allow when every request comes from a caller
// never seen before, like a flood from spoofed or rotating IPs. Each call
// creates a key, so this measures the insert path, which the other
// benchmarks skip by warming up first.
//
// It builds b.N keys before timing, so run it with a fixed count such as
// -benchtime 1000000x. With a time-based benchtime b.N could reach tens of
// millions, so it skips itself rather than use gigabytes of memory.
func BenchmarkInserts(b *testing.B) {
	for _, kind := range storeKinds {
		b.Run(fmt.Sprintf("store=%s/keys=new-keys", kind), func(b *testing.B) {
			if b.N > 5_000_000 {
				b.Skipf("b.N = %d; run with -benchtime 1000000x", b.N)
			}
			tb, err := NewTokenBucket(TokenBucketConfig{
				Rate: 1, Period: time.Second, Burst: 1,
				Store: store.Options{Kind: kind},
			}, clock.Real{})
			if err != nil {
				b.Fatal(err)
			}

			// Goroutines claim keys in blocks of 1024 from a shared counter.
			// One atomic add per key would itself be a contended hot spot.
			const block = 1024
			keys := make([]string, b.N+block*runtime.GOMAXPROCS(0))
			for i := range keys {
				keys[i] = fmt.Sprintf("198.51.%d.%d:%d", i/256%256, i%256, i)
			}
			var next atomic.Int64
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i, end := 0, 0
				for pb.Next() {
					if i == end {
						end = int(next.Add(block))
						i = end - block
					}
					if _, err := tb.Allow(ctx, keys[i]); err != nil {
						b.Error(err)
						return
					}
					i++
				}
			})
		})
	}
}
