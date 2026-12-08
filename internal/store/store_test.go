// File: internal/store/store_test.go
// Author: Asifur Rahman
// Purpose: Tests every store kind for mutual exclusion, eviction and races between sweeps and requests.

package store

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

var kinds = []Options{
	{Kind: Global},
	{Kind: Sharded},
	{Kind: Sharded, Shards: 3}, // rounded up to 4
	{Kind: SyncMap},
}

func forEachKind(t *testing.T, test func(t *testing.T, s Store[int])) {
	for _, opts := range kinds {
		t.Run(fmt.Sprintf("%s-%d", opts.Kind, opts.Shards), func(t *testing.T) {
			s, err := New[int](opts)
			if err != nil {
				t.Fatal(err)
			}
			test(t, s)
		})
	}
}

func TestFreshThenExisting(t *testing.T) {
	forEachKind(t, func(t *testing.T, s Store[int]) {
		h := s.Lock("a", 1)
		if !h.Fresh || *h.State != 0 {
			t.Fatalf("first Lock: Fresh=%v State=%d, want fresh zero state", h.Fresh, *h.State)
		}
		*h.State = 42
		h.Unlock()

		h = s.Lock("a", 2)
		if h.Fresh || *h.State != 42 {
			t.Fatalf("second Lock: Fresh=%v State=%d, want existing state 42", h.Fresh, *h.State)
		}
		h.Unlock()

		h = s.Lock("b", 3)
		if !h.Fresh {
			t.Fatal("a different key shared state with a")
		}
		h.Unlock()

		if n := s.Len(); n != 2 {
			t.Fatalf("Len() = %d, want 2", n)
		}
	})
}

func TestLockIsExclusivePerKey(t *testing.T) {
	// 1,000 goroutines each add 1 to the same key. Any gap in the locking
	// loses updates, and -race reports it.
	forEachKind(t, func(t *testing.T, s Store[int]) {
		var wg sync.WaitGroup
		for range 1000 {
			wg.Go(func() {
				h := s.Lock("hot", 1)
				*h.State++
				h.Unlock()
			})
		}
		wg.Wait()

		h := s.Lock("hot", 1)
		defer h.Unlock()
		if *h.State != 1000 {
			t.Fatalf("count = %d, want 1000", *h.State)
		}
	})
}

func TestSweepRemovesOnlyIdleKeys(t *testing.T) {
	forEachKind(t, func(t *testing.T, s Store[int]) {
		for i := range 100 {
			s.Lock(fmt.Sprintf("k%d", i), int64(i)).Unlock()
		}
		// Keys last used at 0..49 are before the cutoff; 50..99 are not.
		if removed := s.Sweep(50); removed != 50 {
			t.Fatalf("Sweep removed %d, want 50", removed)
		}
		if n := s.Len(); n != 50 {
			t.Fatalf("Len() = %d after sweep, want 50", n)
		}
		h := s.Lock("k49", 100)
		if !h.Fresh {
			t.Fatal("k49 should have been swept")
		}
		h.Unlock()
		h = s.Lock("k50", 100)
		if h.Fresh {
			t.Fatal("k50 should have survived the sweep")
		}
		h.Unlock()
	})
}

func TestLastSeenNeverMovesBack(t *testing.T) {
	// A key used at 100 and then at 10 (clock jumped back) was still last
	// used at 100, so a sweep with cutoff 50 must keep it.
	forEachKind(t, func(t *testing.T, s Store[int]) {
		s.Lock("k", 100).Unlock()
		s.Lock("k", 10).Unlock()
		if removed := s.Sweep(50); removed != 0 {
			t.Fatalf("Sweep removed %d, want 0", removed)
		}
	})
}

func TestSweepRacingWithLock(t *testing.T) {
	// A sweeper evicts every key over and over while workers lock the same
	// few keys. If a worker ever used an entry the sweeper had just removed,
	// it and the worker holding the replacement entry would both be inside
	// "the" lock for that key. The inside counters catch that.
	forEachKind(t, func(t *testing.T, s Store[int]) {
		const keys = 4
		var inside [keys]atomic.Int32
		var overlaps atomic.Int64
		stop := make(chan struct{})

		var sweeper sync.WaitGroup
		sweeper.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					s.Sweep(1 << 62) // everything is idle by this cutoff
				}
			}
		})

		var workers sync.WaitGroup
		for w := range 16 {
			workers.Go(func() {
				for i := range 5000 {
					k := (w + i) % keys
					h := s.Lock(fmt.Sprintf("k%d", k), 1)
					if inside[k].Add(1) != 1 {
						overlaps.Add(1)
					}
					*h.State++
					inside[k].Add(-1)
					h.Unlock()
				}
			})
		}
		workers.Wait()
		close(stop)
		sweeper.Wait()

		if n := overlaps.Load(); n != 0 {
			t.Fatalf("two goroutines held the same key at once %d times", n)
		}
	})
}

func TestNewRejectsBadOptions(t *testing.T) {
	if _, err := New[int](Options{Kind: "redis"}); err == nil {
		t.Error("New accepted an unknown kind")
	}
	if _, err := New[int](Options{Kind: Sharded, Shards: -1}); err == nil {
		t.Error("New accepted a negative shard count")
	}
	s, err := New[int](Options{})
	if err != nil {
		t.Fatalf("zero Options: %v", err)
	}
	if got := len(s.(*shardedMap[int]).shards); got != DefaultShards {
		t.Errorf("zero Options gave %d shards, want %d", got, DefaultShards)
	}
}
