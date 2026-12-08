// File: internal/store/syncmap.go
// Author: Asifur Rahman
// Purpose: Store on sync.Map: lock-free lookups, then one lock per key.

package store

import "sync"

// syncMapStore finds a key's entry through sync.Map without taking a shared
// lock, then locks that entry alone. sync.Map cannot do the update itself:
// it can swap whole values atomically, but a limiter needs read, compute,
// write as one step, so each entry carries its own mutex.
type syncMapStore[S any] struct {
	m sync.Map // string -> *entry[S]
}

func newSyncMap[S any]() *syncMapStore[S] {
	return &syncMapStore[S]{}
}

func (s *syncMapStore[S]) Lock(key string, now int64) Handle[S] {
	for {
		v, ok := s.m.Load(key)
		if !ok {
			// Lock the new entry before publishing it, so no one can use it
			// until it is ours.
			fresh := &entry[S]{}
			fresh.mu.Lock()
			actual, loaded := s.m.LoadOrStore(key, fresh)
			if !loaded {
				fresh.touch(now)
				return Handle[S]{State: &fresh.state, Fresh: true, mu: &fresh.mu}
			}
			// Another goroutine created it first; use theirs.
			fresh.mu.Unlock()
			v = actual
		}

		e := v.(*entry[S])
		e.mu.Lock()
		if e.dead {
			// Sweep removed this entry between our Load and our Lock. Using
			// it would let us and whoever creates the replacement both hold
			// "the" lock for this key at once, so look the key up again.
			e.mu.Unlock()
			continue
		}
		e.touch(now)
		return Handle[S]{State: &e.state, mu: &e.mu}
	}
}

func (s *syncMapStore[S]) Sweep(cutoff int64) int {
	removed := 0
	s.m.Range(func(k, v any) bool {
		e := v.(*entry[S])
		e.mu.Lock()
		if e.lastSeen < cutoff {
			e.dead = true
			s.m.CompareAndDelete(k, e)
			removed++
		}
		e.mu.Unlock()
		return true
	})
	return removed
}

// Len walks the whole map: sync.Map keeps no count.
func (s *syncMapStore[S]) Len() int {
	n := 0
	s.m.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}
