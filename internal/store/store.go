// File: internal/store/store.go
// Author: Asifur Rahman
// Purpose: The Store interface for per-key limiter state, and how to pick an implementation.

// Package store keeps per-key limiter state in memory. Each implementation
// hands out a key's state locked, so a limiter can read and update it as one
// step. They differ only in how they lock: one global lock, a lock per shard,
// or a lock per key found through sync.Map.
package store

import (
	"fmt"
	"sync"
)

// Store holds one S per key. Implementations are safe for concurrent use.
type Store[S any] interface {
	// Lock finds key's state, creating a zero S if there is none, and
	// returns it locked. now (unix nanoseconds) is recorded as the key's
	// last use. The caller must call Unlock on the handle, and must not
	// touch the state after that.
	Lock(key string, now int64) Handle[S]

	// Sweep removes every key last used before cutoff (unix nanoseconds)
	// and returns how many it removed.
	Sweep(cutoff int64) int

	// Len returns how many keys are stored.
	Len() int
}

// Handle is a key's state, held under a lock until Unlock.
type Handle[S any] struct {
	State *S
	Fresh bool // the key was just created, so State is the zero value
	mu    *sync.Mutex
}

// Unlock releases the key's state.
func (h Handle[S]) Unlock() { h.mu.Unlock() }

// entry wraps a key's state with what the stores need to manage it.
type entry[S any] struct {
	mu       sync.Mutex // used only by the sync.Map store
	lastSeen int64
	dead     bool // swept away; used only by the sync.Map store
	state    S
}

// touch records a use at now. It never moves lastSeen backwards, so a clock
// that jumps back cannot make a busy key look idle and get it evicted early.
func (e *entry[S]) touch(now int64) {
	if now > e.lastSeen {
		e.lastSeen = now
	}
}

// Kind names a store implementation.
type Kind string

// The available store kinds.
const (
	Global  Kind = "global"  // one lock for every key
	Sharded Kind = "sharded" // keys hashed to shards, one lock per shard
	SyncMap Kind = "syncmap" // sync.Map lookup, one lock per key
)

// DefaultShards is the shard count when Options.Shards is zero. It is far
// more than the core count, so two busy keys rarely share a lock.
const DefaultShards = 64

// Options choose and tune a store. The zero value is a sharded store with
// DefaultShards shards.
type Options struct {
	Kind   Kind
	Shards int // sharded store only; rounded up to a power of two
}

// New returns an empty store as described by opts.
func New[S any](opts Options) (Store[S], error) {
	switch opts.Kind {
	case Global:
		return newShardedMap[S](1), nil
	case Sharded, "":
		if opts.Shards < 0 {
			return nil, fmt.Errorf("store: shard count must not be negative, got %d", opts.Shards)
		}
		n := opts.Shards
		if n == 0 {
			n = DefaultShards
		}
		return newShardedMap[S](n), nil
	case SyncMap:
		return newSyncMap[S](), nil
	default:
		return nil, fmt.Errorf("store: unknown kind %q (want global, sharded or syncmap)", opts.Kind)
	}
}
