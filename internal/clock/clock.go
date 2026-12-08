// File: internal/clock/clock.go
// Author: Asifur Rahman
// Purpose: Clock interface with a real clock and a fake clock that tests move by hand.

// Package clock lets code ask for the time through an interface, so tests can
// swap in a fake clock and move it by hand.
package clock

import (
	"sync"
	"time"
)

// Clock tells the current time. Limiters depend on this instead of calling
// time.Now directly, so tests can control time instead of sleeping.
type Clock interface {
	Now() time.Time
}

// Real is the wall clock.
type Real struct{}

// Now returns time.Now(). The result carries a monotonic reading, so
// subtracting two of them is safe even if the system clock is changed.
func (Real) Now() time.Time { return time.Now() }

// Fake is a clock that only moves when told to. It is safe for concurrent
// use, because limiter tests read it from many goroutines at once.
type Fake struct {
	mu  sync.Mutex
	now time.Time
}

// NewFake returns a fake clock set to start.
func NewFake(start time.Time) *Fake {
	return &Fake{now: start}
}

// Now returns the fake clock's current time.
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Advance moves the clock forward by d. A negative d moves it backward,
// which tests use to check that limiters survive a clock that jumps back.
func (f *Fake) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
}

// Set moves the clock to t.
func (f *Fake) Set(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = t
}
