// File: internal/limiter/token_bucket.go
// Author: Asifur Rahman
// Purpose: Token-bucket limiter: steady refill with a fixed burst size.

package limiter

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/asifrahman2003/floodGate/internal/clock"
	"github.com/asifrahman2003/floodGate/internal/store"
)

// TokenBucketConfig describes one token bucket per key: it holds at most
// Burst tokens, gains Rate tokens every Period, and each request spends one.
// "5 per minute, burst 2" is Rate 5, Period time.Minute, Burst 2.
type TokenBucketConfig struct {
	Rate   int
	Period time.Duration
	Burst  int
	Store  store.Options // where per-key state lives; zero value is sharded
}

func (c TokenBucketConfig) validate() error {
	switch {
	case c.Rate <= 0:
		return fmt.Errorf("%w: token bucket rate must be positive, got %d", ErrInvalidConfig, c.Rate)
	case c.Period <= 0:
		return fmt.Errorf("%w: token bucket period must be positive, got %v", ErrInvalidConfig, c.Period)
	case c.Burst <= 0:
		return fmt.Errorf("%w: token bucket burst must be positive, got %d", ErrInvalidConfig, c.Burst)
	case int64(c.Burst) > math.MaxInt64/int64(c.Period):
		// The bucket's capacity is stored as Burst*Period (see bucket below).
		return fmt.Errorf("%w: token bucket burst %d is too large for period %v", ErrInvalidConfig, c.Burst, c.Period)
	}
	return nil
}

// bucket is the state kept for one key.
//
// Tokens are counted in integer units instead of floats, so refills are exact
// and the allow count in tests never drifts by a rounding error. One token is
// worth Period units (in nanoseconds), and every nanosecond that passes adds
// Rate units. After one Period that is Rate*Period units, which is exactly
// Rate tokens. A full bucket holds Burst*Period units.
type bucket struct {
	level int64 // tokens held, in units
	last  int64 // unix nanoseconds when level was last brought up to date
}

// TokenBucket is a Limiter that allows short bursts up to Burst, then
// settles to Rate requests per Period.
type TokenBucket struct {
	clock    clock.Clock
	rate     int64 // units added per nanosecond
	unit     int64 // units in one token
	capacity int64 // units in a full bucket
	burst    int
	idleTTL  int64 // nanoseconds idle after which any bucket is full again
	store    store.Store[bucket]
}

// NewTokenBucket returns a token-bucket limiter, or an error wrapping
// ErrInvalidConfig if cfg is unusable.
func NewTokenBucket(cfg TokenBucketConfig, clk clock.Clock) (*TokenBucket, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	st, err := store.New[bucket](cfg.Store)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	unit := int64(cfg.Period)
	capacity := int64(cfg.Burst) * unit
	return &TokenBucket{
		clock:    clk,
		rate:     int64(cfg.Rate),
		unit:     unit,
		capacity: capacity,
		burst:    cfg.Burst,
		idleTTL:  ceilDiv(capacity, int64(cfg.Rate)),
		store:    st,
	}, nil
}

// Allow spends one token from key's bucket if it has one. It never returns an
// error; the error is part of the Limiter interface for the Redis store.
func (tb *TokenBucket) Allow(_ context.Context, key string) (Decision, error) {
	now := tb.clock.Now().UnixNano()

	h := tb.store.Lock(key, now)
	defer h.Unlock()

	b := h.State
	if h.Fresh {
		// A caller seen for the first time starts with a full bucket.
		*b = bucket{level: tb.capacity, last: now}
	}
	tb.refill(b, now)

	d := Decision{Limit: tb.burst}
	if b.level >= tb.unit {
		b.level -= tb.unit
		d.Allowed = true
	} else {
		d.RetryAfter = time.Duration(ceilDiv(tb.unit-b.level, tb.rate))
	}
	d.Remaining = int(b.level / tb.unit)
	d.ResetAfter = time.Duration(ceilDiv(tb.capacity-b.level, tb.rate))
	return d, nil
}

// refill adds the tokens earned since b.last, capped at a full bucket.
func (tb *TokenBucket) refill(b *bucket, now int64) {
	elapsed := now - b.last
	if elapsed <= 0 {
		// The clock stood still or went backwards. Keep b.last where it is,
		// so time that was already paid out is not paid out twice when the
		// clock catches up.
		return
	}
	b.last = now

	missing := tb.capacity - b.level
	// Compare by division first: elapsed*rate could overflow for a key that
	// has been idle for a long time.
	if elapsed > missing/tb.rate {
		b.level = tb.capacity
		return
	}
	b.level += elapsed * tb.rate
}

// Cleanup removes keys idle long enough that their bucket is full again, and
// returns how many it removed. A removed key comes back as a full bucket, so
// eviction never changes a decision.
func (tb *TokenBucket) Cleanup() int {
	return tb.store.Sweep(tb.clock.Now().UnixNano() - tb.idleTTL)
}

// Len returns how many keys the limiter is tracking.
func (tb *TokenBucket) Len() int { return tb.store.Len() }
