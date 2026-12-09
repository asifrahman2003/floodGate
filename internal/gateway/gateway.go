// File: internal/gateway/gateway.go
// Author: Asifur Rahman
// Purpose: The HTTP handler: match a rule, check the caller's limit, then answer 429 or proxy upstream.

// Package gateway is floodGate's HTTP side: a reverse proxy that checks
// each request against its rule's rate limit before forwarding it.
package gateway

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/asifrahman2003/floodGate/internal/clock"
	"github.com/asifrahman2003/floodGate/internal/config"
	"github.com/asifrahman2003/floodGate/internal/limiter"
	"github.com/asifrahman2003/floodGate/internal/metrics"
)

// Paths the gateway answers itself instead of forwarding.
const (
	HealthPath  = "/healthz"
	MetricsPath = "/metrics"
)

// Gateway is an http.Handler that rate-limits and forwards requests.
type Gateway struct {
	rules       []*rule
	proxy       *httputil.ReverseProxy
	ip          ipResolver
	metrics     *metrics.Metrics
	metricsPage http.Handler
	log         *slog.Logger
	origins     map[string]bool
	denyOnError bool
	metricsMode metricsAccess
	metricsAuth string // bearer token for /metrics, in metricsToken mode
	cleanup     time.Duration
	redis       *redis.Client // nil unless store is redis
}

// New builds a gateway from a validated config. clk is the limiters' clock;
// pass clock.Real{} outside tests.
func New(cfg *config.Config, clk clock.Clock, m *metrics.Metrics, log *slog.Logger) (*Gateway, error) {
	var rdb *redis.Client
	if cfg.Store == config.StoreRedis {
		var err error
		if rdb, err = newRedisClient(cfg.Redis, log); err != nil {
			return nil, err
		}
	}
	rules, err := buildRules(cfg, clk, rdb)
	if err != nil {
		if rdb != nil {
			_ = rdb.Close()
		}
		return nil, err
	}
	g := &Gateway{
		redis:       rdb,
		rules:       rules,
		ip:          newIPResolver(cfg.ClientIP),
		metrics:     m,
		metricsPage: m.Handler(),
		log:         log,
		origins:     map[string]bool{},
		denyOnError: cfg.OnLimiterError == "deny",
		cleanup:     cfg.CleanupInterval,
	}
	for _, o := range cfg.CORS.AllowedOrigins {
		g.origins[o] = true
	}
	switch {
	case cfg.Metrics.TokenEnv == "":
		g.metricsMode = metricsLocal
	case os.Getenv(cfg.Metrics.TokenEnv) == "":
		// A token was meant to protect /metrics but none is set. Falling
		// back to "this machine only" is not safe: a proxy on the same
		// machine (Render's, for one) makes every visitor look local.
		g.metricsMode = metricsOff
		log.Warn("metrics.token_env is set but the variable is empty, so /metrics is off", "variable", cfg.Metrics.TokenEnv)
	default:
		g.metricsMode = metricsToken
		g.metricsAuth = os.Getenv(cfg.Metrics.TokenEnv)
	}
	g.proxy = newProxy(cfg, g.upstreamError)

	for _, r := range rules {
		if kl, ok := r.limiter.(keyedLimiter); ok {
			m.TrackKeys(r.name, kl.Len)
		}
	}
	if !rules[len(rules)-1].anyPath || rules[len(rules)-1].methods != nil {
		log.Warn("the last rule does not match every request, so unmatched requests pass without a limit",
			"last_rule", rules[len(rules)-1].name)
	}
	return g, nil
}

// newRedisClient connects to Redis for store: redis. Every call is bounded
// by the configured timeout and never retried: a retry would double the
// worst-case wait, and when Redis is struggling, failing fast and letting
// on_limiter_error decide is better than piling on.
func newRedisClient(c config.Redis, log *slog.Logger) (*redis.Client, error) {
	opts, err := redis.ParseURL(c.URL)
	if err != nil {
		// The URL may hold a password, so the error names the variable only.
		return nil, fmt.Errorf("the Redis URL in %s is not valid", c.URLEnv)
	}
	opts.DialTimeout = c.Timeout
	opts.ReadTimeout = c.Timeout
	opts.WriteTimeout = c.Timeout
	opts.PoolTimeout = c.Timeout
	// Without this, go-redis ignores the per-call context deadline while
	// waiting on the socket.
	opts.ContextTimeoutEnabled = true
	opts.MaxRetries = -1
	rdb := redis.NewClient(opts)

	// A Redis that is down at startup is not fatal: the gateway runs, and
	// on_limiter_error applies until Redis is back.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Warn("Redis is not reachable at startup; on_limiter_error applies until it is", "err", err)
	}
	return rdb, nil
}

// RedisLogger sends the Redis client library's own messages (such as "failed
// to dial" while Redis is down) to log, so they come out as JSON like every
// other line instead of as plain text. Pass it to redis.SetLogger once, at
// startup: the library keeps a single global logger.
func RedisLogger(log *slog.Logger) interface {
	Printf(ctx context.Context, format string, v ...any)
} {
	return redisLogger{log}
}

type redisLogger struct{ log *slog.Logger }

func (l redisLogger) Printf(ctx context.Context, format string, v ...any) {
	l.log.WarnContext(ctx, "redis client", "detail", fmt.Sprintf(format, v...))
}

// Close releases the gateway's connections to Redis, if any.
func (g *Gateway) Close() error {
	if g.redis != nil {
		return g.redis.Close()
	}
	return nil
}

// RunCleanup evicts idle callers from every rule's limiter until ctx ends.
// Run it in its own goroutine.
func (g *Gateway) RunCleanup(ctx context.Context) {
	for _, r := range g.rules {
		if c, ok := r.limiter.(limiter.Cleaner); ok {
			go limiter.RunCleanup(ctx, c, g.cleanup)
		}
	}
	<-ctx.Done()
}

func newProxy(cfg *config.Config, onError func(http.ResponseWriter, *http.Request, error)) *httputil.ReverseProxy {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.DialContext = (&net.Dialer{Timeout: cfg.Timeouts.UpstreamDial, KeepAlive: 30 * time.Second}).DialContext
	t.ResponseHeaderTimeout = cfg.Timeouts.UpstreamResponseHeader
	// Pass bodies through untouched. Otherwise, for a client that did not
	// ask for gzip, the transport would ask for it and unzip it itself.
	t.DisableCompression = true
	// The default keeps only 2 idle connections per host, so under load
	// most requests would open a new connection to the upstream.
	t.MaxIdleConns = 512
	t.MaxIdleConnsPerHost = 256

	target := cfg.UpstreamURL
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			// Forward as if the gateway were not there: the visitor's Host,
			// and the X-Forwarded-* headers exactly as they arrived.
			// Rewrite strips the latter by default, and SetXForwarded would
			// append this hop. PropSight takes the client from the last
			// X-Forwarded-For entry, so appending one would make every
			// visitor look like Render's proxy.
			pr.Out.Host = pr.In.Host
			for _, h := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
				if v, ok := pr.In.Header[h]; ok {
					pr.Out.Header[h] = v
				}
			}
		},
		// Send each write on as soon as it arrives, so server-sent events
		// stream instead of arriving in one lump at the end.
		FlushInterval: -1,
		Transport:     t,
		ErrorHandler:  onError,
	}
}

// ServeHTTP implements http.Handler.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case HealthPath:
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok\n"))
		return
	case MetricsPath:
		if !g.metricsAllowed(r) {
			http.NotFound(w, r)
			return
		}
		g.metricsPage.ServeHTTP(w, r)
		return
	}

	start := time.Now()
	sw := &statusWriter{ResponseWriter: w}
	ruleName := g.handle(sw, r)
	g.metrics.RequestSeconds.WithLabelValues(ruleName, sw.class()).Observe(time.Since(start).Seconds())
}

// handle answers or forwards one request and returns the matched rule's name.
func (g *Gateway) handle(w http.ResponseWriter, r *http.Request) string {
	rl := matchRule(g.rules, r.Method, cleanPath(r.URL.Path))
	switch {
	case rl == nil:
		g.metrics.Requests.WithLabelValues("none", metrics.OutcomeUnmatched).Inc()
		g.proxy.ServeHTTP(w, r)
		return "none"
	case rl.exempt:
		g.metrics.Requests.WithLabelValues(rl.name, metrics.OutcomeExempt).Inc()
		g.proxy.ServeHTTP(w, r)
		return rl.name
	}

	key := g.callerKey(rl, r)
	checkStart := time.Now()
	d, err := rl.limiter.Allow(r.Context(), key)
	g.metrics.CheckSeconds.WithLabelValues(rl.name).Observe(time.Since(checkStart).Seconds())

	if err != nil {
		g.metrics.LimiterErrors.WithLabelValues(rl.name).Inc()
		g.metrics.Requests.WithLabelValues(rl.name, metrics.OutcomeError).Inc()
		g.log.Error("rate-limit check failed", "rule", rl.name, "deny", g.denyOnError, "err", err)
		if g.denyOnError {
			g.writeError(w, r, http.StatusServiceUnavailable, "The service is busy. Please try again shortly.", 0)
			return rl.name
		}
		g.proxy.ServeHTTP(w, r)
		return rl.name
	}

	setRateLimitHeaders(w.Header(), d)
	if !d.Allowed {
		g.metrics.Requests.WithLabelValues(rl.name, metrics.OutcomeLimited).Inc()
		g.log.Debug("rate limited", "rule", rl.name, "key", key, "retry_after", d.RetryAfter.Round(time.Millisecond).String())
		secs := ceilSeconds(d.RetryAfter)
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		g.writeError(w, r, http.StatusTooManyRequests,
			fmt.Sprintf("Too many requests. Please wait %s and try again.", plural(secs, "second")), secs)
		return rl.name
	}
	g.metrics.Requests.WithLabelValues(rl.name, metrics.OutcomeAllowed).Inc()
	g.proxy.ServeHTTP(w, r)
	return rl.name
}

// callerKey picks the limiter key: the configured header if present, else
// the client IP.
func (g *Gateway) callerKey(rl *rule, r *http.Request) string {
	if rl.keyHeader != "" {
		if v := r.Header.Get(rl.keyHeader); v != "" {
			return "h:" + v
		}
	}
	addr, fallback := g.ip.clientAddr(r)
	if fallback != "" {
		g.metrics.ClientIPFallbacks.WithLabelValues(fallback).Inc()
	}
	return g.ip.key(addr)
}

// setRateLimitHeaders adds the RateLimit-* headers from the IETF draft
// "RateLimit header fields for HTTP", with times in whole seconds.
func setRateLimitHeaders(h http.Header, d limiter.Decision) {
	h.Set("RateLimit-Limit", strconv.Itoa(d.Limit))
	h.Set("RateLimit-Remaining", strconv.Itoa(d.Remaining))
	h.Set("RateLimit-Reset", strconv.Itoa(ceilSeconds(d.ResetAfter)))
}

// ceilSeconds rounds up, so a client that waits the number it was given is
// never early. Retry-After of 0 would invite an instant retry, so any
// positive wait is at least 1.
func ceilSeconds(d time.Duration) int {
	if d <= 0 {
		return 0
	}
	return int(math.Ceil(d.Seconds()))
}

func plural(n int, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return strconv.Itoa(n) + " " + word + "s"
}

// errorBody matches the shape PropSight's frontend reads from its own API
// errors: a message in "error", and for 429s the wait in seconds.
type errorBody struct {
	Error             string `json:"error"`
	RetryAfterSeconds int    `json:"retryAfterSeconds,omitempty"`
}

// writeError sends one of the gateway's own JSON error responses, with CORS
// headers for allowed origins: without them a browser hides the response
// from the page, and a 429 would look like a network failure.
func (g *Gateway) writeError(w http.ResponseWriter, r *http.Request, status int, msg string, retryAfter int) {
	h := w.Header()
	if origin := strings.TrimRight(r.Header.Get("Origin"), "/"); origin != "" && g.origins[origin] {
		h.Set("Access-Control-Allow-Origin", origin)
		h.Set("Access-Control-Expose-Headers", "Retry-After, RateLimit-Limit, RateLimit-Remaining, RateLimit-Reset")
	}
	h.Add("Vary", "Origin")
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorBody{Error: msg, RetryAfterSeconds: retryAfter})
}

// upstreamError handles requests the upstream did not answer.
func (g *Gateway) upstreamError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, context.Canceled) && r.Context().Err() != nil {
		// The client went away; there is no one to answer.
		g.log.Debug("client disconnected", "path", r.URL.Path)
		return
	}
	g.metrics.UpstreamErrors.Inc()
	g.log.Error("upstream request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	g.writeError(w, r, http.StatusBadGateway, "The service is not responding. Please try again shortly.", 0)
}

// metricsAccess is who may read /metrics.
type metricsAccess int

const (
	// metricsLocal: no token configured (local development). Requests from
	// this machine only, and not ones that came through a proxy.
	metricsLocal metricsAccess = iota
	// metricsToken: a token is configured and set. It is always required.
	metricsToken
	// metricsOff: a token is configured but not set. Nobody.
	metricsOff
)

// metricsAllowed decides who may read /metrics.
func (g *Gateway) metricsAllowed(r *http.Request) bool {
	switch g.metricsMode {
	case metricsToken:
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		// Constant-time, so response timing does not reveal how much matched.
		return ok && subtle.ConstantTimeCompare([]byte(got), []byte(g.metricsAuth)) == 1
	case metricsLocal:
		// A loopback connection is not proof of a local caller: a reverse
		// proxy on the same machine connects over loopback for everyone.
		// Proxies add forwarding headers, so a request carrying one came
		// from outside.
		return peerAddr(r).IsLoopback() && !g.cameThroughProxy(r)
	default:
		return false
	}
}

func (g *Gateway) cameThroughProxy(r *http.Request) bool {
	h := r.Header
	if len(h["X-Forwarded-For"]) > 0 || len(h["Forwarded"]) > 0 {
		return true
	}
	return g.ip.header != "" && len(h[g.ip.header]) > 0
}

// statusWriter records the status code for metrics. It keeps Flush and
// Unwrap working, so streaming through the proxy is not broken by wrapping.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

func (s *statusWriter) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *statusWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// class is the status class for metrics labels, such as "2xx". A request
// with no status at all is one the client abandoned.
func (s *statusWriter) class() string {
	if s.status == 0 {
		return "none"
	}
	return strconv.Itoa(s.status/100) + "xx"
}
