// File: internal/store/sharded.go
// Author: Asifur Rahman
// Purpose: Map store split into shards, each with its own lock. One shard is the global-lock store.

package store

import (
	"hash/maphash"
	"sync"
)

// shard is one lock and the keys that hash to it.
type shard[S any] struct {
	mu sync.Mutex
	m  map[string]*entry[S]

	// Padding keeps neighbouring shards' locks on separate cache lines
	// (128 bytes on Apple silicon). Without it, two cores taking two
	// different shard locks would still fight over one cache line.
	_ [128]byte
}

// shardedMap is both the global-lock store (one shard) and the sharded store
// (many). Using the same code for both means a benchmark difference between
// them comes from the number of locks and nothing else.
type shardedMap[S any] struct {
	seed   maphash.Seed
	mask   uint64 // len(shards)-1; shard count is a power of two
	shards []shard[S]
}

func newShardedMap[S any](n int) *shardedMap[S] {
	size := 1
	for size < n {
		size <<= 1
	}
	s := &shardedMap[S]{
		seed:   maphash.MakeSeed(),
		mask:   uint64(size - 1),
		shards: make([]shard[S], size),
	}
	for i := range s.shards {
		s.shards[i].m = make(map[string]*entry[S])
	}
	return s
}

func (s *shardedMap[S]) shardFor(key string) *shard[S] {
	if s.mask == 0 {
		// Global store: skip hashing so it pays nothing for sharding.
		return &s.shards[0]
	}
	return &s.shards[maphash.String(s.seed, key)&s.mask]
}

// Lock locks key's shard and returns key's state. Every other key in the
// shard waits until Unlock.
func (s *shardedMap[S]) Lock(key string, now int64) Handle[S] {
	sh := s.shardFor(key)
	sh.mu.Lock()
	e, ok := sh.m[key]
	if !ok {
		e = &entry[S]{}
		sh.m[key] = e
	}
	e.touch(now)
	return Handle[S]{State: &e.state, Fresh: !ok, mu: &sh.mu}
}

// Sweep holds one shard's lock at a time, so requests for keys in other
// shards keep flowing during a sweep. With one shard (the global store) the
// whole sweep blocks every request.
func (s *shardedMap[S]) Sweep(cutoff int64) int {
	removed := 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for k, e := range sh.m {
			if e.lastSeen < cutoff {
				delete(sh.m, k)
				removed++
			}
		}
		sh.mu.Unlock()
	}
	return removed
}

func (s *shardedMap[S]) Len() int {
	n := 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		n += len(sh.m)
		sh.mu.Unlock()
	}
	return n
}
