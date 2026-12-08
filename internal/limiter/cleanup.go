// File: internal/limiter/cleanup.go
// Author: Asifur Rahman
// Purpose: Background loop that evicts idle keys so memory stays bounded.

package limiter

import (
	"context"
	"time"
)

// Cleaner is a limiter that can drop keys it no longer needs.
type Cleaner interface {
	Cleanup() int
}

// RunCleanup calls c.Cleanup every interval until ctx is done. Run it in its
// own goroutine. Without it, every caller ever seen stays in memory, so a
// flood of spoofed or one-off IPs would grow the map without limit.
func RunCleanup(ctx context.Context, c Cleaner, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.Cleanup()
		}
	}
}
