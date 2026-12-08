// File: internal/gateway/server.go
// Author: Asifur Rahman
// Purpose: The HTTP server around the gateway: timeouts, and a graceful shutdown that lets requests finish.

package gateway

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/asifrahman2003/floodGate/internal/config"
)

// NewServer wraps h in an http.Server with the configured timeouts.
//
// There is deliberately no WriteTimeout or ReadTimeout: the AI analyst's
// answer streams for as long as the model takes, and a write deadline would
// cut it off mid-answer. ReadHeaderTimeout stops slow-header attacks, the
// upstream's own timeout bounds each request, and IdleTimeout closes
// connections left open between requests.
func NewServer(h http.Handler, t config.Timeouts) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: t.ReadHeader,
		IdleTimeout:       t.Idle,
		MaxHeaderBytes:    64 << 10,
	}
}

// Serve runs srv on ln until ctx is done, then shuts down gracefully: it
// stops accepting connections and waits up to grace for in-flight requests
// to finish, then closes whatever is left.
func Serve(ctx context.Context, srv *http.Server, ln net.Listener, grace time.Duration) error {
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()

	select {
	case err := <-errc:
		return err // failed before any shutdown was asked for
	case <-ctx.Done():
	}

	sctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	err := srv.Shutdown(sctx)
	if errors.Is(err, context.DeadlineExceeded) {
		// Some requests (a long stream, say) outlived the grace period.
		_ = srv.Close()
	}
	if serr := <-errc; !errors.Is(serr, http.ErrServerClosed) {
		return serr
	}
	return err
}
