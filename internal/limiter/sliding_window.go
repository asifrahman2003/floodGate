// File: internal/limiter/sliding_window.go
// Author: Asifur Rahman
// Purpose: Sliding-window counter limiter: current and previous window counts, weighted.

package limiter

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/asifrahman2003/floodGate/internal/clock"
	"github.com/asifrahman2003/floodGate/internal/store"
)

// SlidingWindowConfig allows Limit requests per Window for each key.
// "300 per minute" is Limit 300, Window time.Minute.
type SlidingWindowConfig struct {
	Limit  int
	Window time.Duration
	Store  store.Options // where per-key state lives; zero value is sharded
}

func (c SlidingWindowConfig) validate() error {
	switch {
	case c.Limit <= 0:
		return fmt.Errorf("%w: sliding window limit must be positive, got %d", ErrInvalidConfig, c.Limit)
	case c.Window <= 0:
		return fmt.Errorf("%w: sliding window length must be positive, got %v", ErrInvalidConfig, c.Window)
	case int64(c.Limit) > (math.MaxInt64/int64(c.Window)-1)/2:
		// The weighted sum in Allow reaches at most (2*Limit+1)*Window.
		return fmt.Errorf("%w: sliding window limit %d is too large for window %v", ErrInvalidConfig, c.Limit, c.Window)
	}
	return nil
}

// window is the state kept for one key: request counts for the current fixed
// window and the one before it.
type window struct {
	index int64 // which fixed window curr belongs to: unix nanoseconds / Window
	prev  int64
	curr  int64
}

// SlidingWindow is a Limiter that approximates "at most Limit requests in any
// Window-long span" while storing only two counters per key.
//
// Time is cut into fixed windows aligned to the Unix epoch. A request at
// elapsed time e into the current window sees an estimated count of
//
//	prev * (Window - e) / Window + curr
//
// which assumes the previous window's requests were spread evenly. It is
// allowed if that estimate plus one stays within Limit.
//
// Guarantees: each fixed window allows at most Limit requests, and any span
// of length Window allows at most 2*Limit - 1. The second bound is the price
// of the even-spread assumption: requests packed at the end of one window
// are partly forgotten in the next. A sliding log would be exact, at the cost
// of storing a timestamp per request.
type SlidingWindow struct {
	clock  clock.Clock
	limit  int64
	length int64 // Window in nanoseconds
	store  store.Store[window]
}

// NewSlidingWindow returns a sliding-window limiter, or an error wrapping
// ErrInvalidConfig if cfg is unusable.
func NewSlidingWindow(cfg SlidingWindowConfig, clk clock.Clock) (*SlidingWindow, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	st, err := store.New[window](cfg.Store)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	return &SlidingWindow{
		clock:  clk,
		limit:  int64(cfg.Limit),
		length: int64(cfg.Window),
		store:  st,
	}, nil
}

// Allow counts one request for key if the weighted estimate leaves room for
// it. Refused requests are not counted, so hammering a limit does not push
// the caller's wait further out. It never returns an error; the error is part
// of the Limiter interface for the Redis store.
func (sw *SlidingWindow) Allow(_ context.Context, key string) (Decision, error) {
	nowNs := sw.clock.Now().UnixNano()
	index := floorDiv(nowNs, sw.length)

	h := sw.store.Lock(key, nowNs)
	defer h.Unlock()

	w := h.State
	if h.Fresh {
		w.index = index
	}

	switch {
	case index == w.index+1:
		w.prev, w.curr = w.curr, 0
		w.index = index
	case index > w.index+1:
		// Idle for at least a whole window: nothing recent to weigh.
		w.prev, w.curr = 0, 0
		w.index = index
	}

	// elapsed is how far into the current window we are. If the clock went
	// back into an earlier window, w.index stays put and elapsed is clamped
	// to 0, which gives the previous window its full weight. Without the
	// clamp a large jump back makes Window-elapsed huge, prev*(Window-elapsed)
	// overflows, and the estimate wraps negative and allows everything.
	elapsed := nowNs - w.index*sw.length
	if index < w.index {
		elapsed = 0
	}

	d := Decision{Limit: int(sw.limit)}
	if sw.used(w, elapsed)+sw.length <= sw.limit*sw.length {
		w.curr++
		d.Allowed = true
	} else {
		d.RetryAfter = time.Duration(sw.waitForRoom(w, elapsed))
	}

	free := sw.limit*sw.length - sw.used(w, elapsed)
	d.Remaining = int(max(free, 0) / sw.length)
	d.ResetAfter = time.Duration(sw.untilEmpty(w, elapsed))
	return d, nil
}

// used is the weighted estimate scaled by the window length, so it stays an
// integer: prev*(Window-e) + curr*Window.
func (sw *SlidingWindow) used(w *window, elapsed int64) int64 {
	return w.prev*(sw.length-elapsed) + w.curr*sw.length
}

// waitForRoom returns how long until one more request would be allowed,
// assuming none are allowed meanwhile.
func (sw *SlidingWindow) waitForRoom(w *window, elapsed int64) int64 {
	if w.curr < sw.limit {
		// Room comes back in this window as prev's weight drains. We need
		// prev*(Window-e) <= (limit-curr-1)*Window. Here prev > 0, or the
		// request would have been allowed.
		at := sw.length - (sw.limit-w.curr-1)*sw.length/w.prev
		return at - elapsed
	}
	// This window is full. In the next one, curr becomes prev, and we need
	// curr*(Window-e) <= (limit-1)*Window.
	at := sw.length - (sw.limit-1)*sw.length/w.curr
	return sw.length - elapsed + at
}

// untilEmpty returns how long until the counts no longer hold anything back,
// so the full Limit is available again. After any call to Allow at least one
// count is non-zero: an allowed request adds to curr, and a refused one
// means something was already counted.
func (sw *SlidingWindow) untilEmpty(w *window, elapsed int64) int64 {
	if w.curr > 0 {
		return 2*sw.length - elapsed
	}
	return sw.length - elapsed
}

// Cleanup removes keys idle for two whole windows, and returns how many it
// removed. By then both counts would have rolled to zero anyway, so a
// removed key comes back exactly as it would have been.
func (sw *SlidingWindow) Cleanup() int {
	return sw.store.Sweep(sw.clock.Now().UnixNano() - 2*sw.length)
}

// Len returns how many keys the limiter is tracking.
func (sw *SlidingWindow) Len() int { return sw.store.Len() }

// floorDiv divides rounding toward negative infinity, so times before 1970
// still land in the right window. Go's / rounds toward zero.
func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}
