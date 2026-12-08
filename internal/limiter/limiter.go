// File: internal/limiter/limiter.go
// Author: Asifur Rahman
// Purpose: The Limiter interface and the Decision it returns for each request.

// Package limiter holds the rate-limit algorithms: token bucket and sliding
// window. Each one answers "may this caller make a request now?".
package limiter

import (
	"context"
	"errors"
	"time"
)

// Decision is the outcome of one rate-limit check. The gateway turns it into
// a 429 or a forwarded request, plus the RateLimit-* response headers.
type Decision struct {
	Allowed    bool
	Limit      int           // requests allowed per window, or the bucket size
	Remaining  int           // requests still allowed right now
	ResetAfter time.Duration // until the window resets or the bucket is full again
	RetryAfter time.Duration // until the next request would be allowed; zero when allowed
}

// Limiter decides whether the caller identified by key may make a request now.
// Implementations must be safe for concurrent use.
type Limiter interface {
	Allow(ctx context.Context, key string) (Decision, error)
}

// ErrInvalidConfig is wrapped by every configuration error, so callers can
// tell a bad config apart from a runtime failure with errors.Is.
var ErrInvalidConfig = errors.New("invalid limiter config")

// ceilDiv returns a/b rounded up, for a >= 0 and b > 0. Wait times round up so
// a caller told to retry after d is never refused again at exactly d.
// It avoids the usual (a+b-1)/b because that can overflow when a is large.
func ceilDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 {
		q++
	}
	return q
}
