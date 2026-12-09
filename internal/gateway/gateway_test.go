// File: internal/gateway/gateway_test.go
// Author: Asifur Rahman
// Purpose: End-to-end tests through a real upstream: limits, headers, passthrough, streaming, CORS, metrics and failures.

package gateway

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asifrahman2003/floodGate/internal/clock"
	"github.com/asifrahman2003/floodGate/internal/config"
	"github.com/asifrahman2003/floodGate/internal/limiter"
	"github.com/asifrahman2003/floodGate/internal/metrics"
)

// testRules mirrors PropSight's rules, with small numbers.
const testRules = `
rules:
  - name: health
    match: { paths: [/health] }
    exempt: true
  - name: preflight
    match: { methods: [OPTIONS] }
    exempt: true
  - name: ai-chat
    match: { methods: [POST], paths: [/agent/chat] }
    algorithm: token_bucket
    limit: 5
    per: 1m
    burst: 2
  - name: keyed
    match: { paths: ["/keyed/*"] }
    key: header:X-Api-Key
    algorithm: sliding_window
    limit: 1
    per: 1m
  - name: default
    algorithm: token_bucket
    limit: 300
    per: 1m
    burst: 60
`

type harness struct {
	gw       *Gateway
	clk      *clock.Fake
	metrics  *metrics.Metrics
	upstream *httptest.Server
	front    *httptest.Server // the gateway, on a real listener
	hits     atomic.Int64     // requests that reached the upstream
}

// newHarness starts upstream behind a gateway configured with extra YAML
// plus testRules. A nil upstream handler echoes what it received.
func newHarness(t *testing.T, extra string, upstream http.HandlerFunc) *harness {
	t.Helper()
	h := &harness{clk: clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)), metrics: metrics.New()}
	if upstream == nil {
		upstream = echo
	}
	h.upstream = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.hits.Add(1)
		upstream(w, r)
	}))
	t.Cleanup(h.upstream.Close)

	cfg, err := config.Parse(strings.NewReader("upstream: "+h.upstream.URL+"\n"+extra+testRules), config.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	h.gw, err = New(cfg, h.clk, h.metrics, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	h.front = httptest.NewServer(h.gw)
	t.Cleanup(h.front.Close)
	return h
}

// echoed is what the echo upstream reports back.
type echoed struct {
	Method, Path, RawQuery, Host, Body string
	Header                             http.Header
}

func echo(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(echoed{r.Method, r.URL.Path, r.URL.RawQuery, r.Host, string(body), r.Header})
}

// reply is a response with its body already read and closed.
type reply struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

func (h *harness) do(t *testing.T, method, path string, headers map[string]string) reply {
	t.Helper()
	req, err := http.NewRequest(method, h.front.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		if k == "Host" {
			req.Host = v
		} else {
			req.Header.Set(k, v)
		}
	}
	resp, err := h.front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return reply{resp.StatusCode, resp.Header, body}
}

// serve calls the gateway directly, for requests a real client cannot
// make, such as a chosen peer address or an uncleaned path.
func (h *harness) serve(method, path, peer string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	req.RemoteAddr = peer
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.gw.ServeHTTP(rec, req)
	return rec
}

func TestLimitedRouteHeadersAnd429(t *testing.T) {
	h := newHarness(t, "", nil)

	for i, wantRemaining := range []string{"1", "0"} {
		resp := h.do(t, "POST", "/agent/chat", nil)
		if resp.StatusCode != 200 {
			t.Fatalf("request %d: status %d", i, resp.StatusCode)
		}
		if got := resp.Header.Get("RateLimit-Remaining"); got != wantRemaining {
			t.Errorf("request %d: RateLimit-Remaining = %q, want %s", i, got, wantRemaining)
		}
		if got := resp.Header.Get("RateLimit-Limit"); got != "2" {
			t.Errorf("request %d: RateLimit-Limit = %q, want 2", i, got)
		}
	}

	resp := h.do(t, "POST", "/agent/chat", nil)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("third request: status %d, want 429", resp.StatusCode)
	}
	// 5 per minute is one token every 12s.
	for header, want := range map[string]string{
		"Retry-After": "12", "RateLimit-Limit": "2", "RateLimit-Remaining": "0",
		"RateLimit-Reset": "24", "Content-Type": "application/json", "Cache-Control": "no-store",
	} {
		if got := resp.Header.Get(header); got != want {
			t.Errorf("429 %s = %q, want %q", header, got, want)
		}
	}
	var body errorBody
	if err := json.Unmarshal(resp.Body, &body); err != nil {
		t.Fatal(err)
	}
	if body.RetryAfterSeconds != 12 || !strings.Contains(body.Error, "12 seconds") {
		t.Errorf("429 body = %+v", body)
	}
	if n := h.hits.Load(); n != 2 {
		t.Errorf("upstream saw %d requests, want 2: a limited request must not reach it", n)
	}

	h.clk.Advance(12 * time.Second)
	if resp := h.do(t, "POST", "/agent/chat", nil); resp.StatusCode != 200 {
		t.Fatalf("after waiting Retry-After: status %d", resp.StatusCode)
	}
}

func TestRedisLoggerWritesJSON(t *testing.T) {
	var buf bytes.Buffer
	RedisLogger(slog.New(slog.NewJSONHandler(&buf, nil))).Printf(context.Background(), "failed to dial after %d attempts", 5)
	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("not a JSON line: %q", buf.String())
	}
	if line["level"] != "WARN" || line["detail"] != "failed to dial after 5 attempts" {
		t.Fatalf("logged %v", line)
	}
}

func TestRetryAfterIsAtLeastOneSecond(t *testing.T) {
	if got := ceilSeconds(time.Nanosecond); got != 1 {
		t.Errorf("ceilSeconds(1ns) = %d, want 1", got)
	}
	if got := ceilSeconds(0); got != 0 {
		t.Errorf("ceilSeconds(0) = %d, want 0", got)
	}
	if got := plural(1, "second"); got != "1 second" {
		t.Errorf("plural(1) = %q", got)
	}
}

func TestExemptRulesAreNeverLimited(t *testing.T) {
	h := newHarness(t, "", nil)
	for i := range 500 {
		resp := h.do(t, "GET", "/health", nil)
		if resp.StatusCode != 200 {
			t.Fatalf("/health request %d: status %d", i, resp.StatusCode)
		}
		if resp.Header.Get("RateLimit-Limit") != "" {
			t.Fatal("/health got RateLimit headers; it is exempt")
		}
	}
	for range 10 {
		if resp := h.do(t, "OPTIONS", "/agent/chat", nil); resp.StatusCode != 200 {
			t.Fatalf("preflight: status %d", resp.StatusCode)
		}
	}
}

func TestRulesHaveSeparateCounts(t *testing.T) {
	h := newHarness(t, "", nil)
	for range 3 {
		h.do(t, "POST", "/agent/chat", nil)
	}
	if resp := h.do(t, "GET", "/markets", nil); resp.StatusCode != 200 {
		t.Fatalf("default rule limited because ai-chat was: status %d", resp.StatusCode)
	}
	// GET /agent/chat is not the ai-chat rule (POST only), so it falls
	// through to default.
	if resp := h.do(t, "GET", "/agent/chat", nil); resp.Header.Get("RateLimit-Limit") != "60" {
		t.Fatalf("GET /agent/chat matched the wrong rule: RateLimit-Limit %q", resp.Header.Get("RateLimit-Limit"))
	}
}

func TestPathTricksStillMatchTheRule(t *testing.T) {
	h := newHarness(t, "", nil)
	tricks := []string{"/agent/chat", "//agent/chat", "/agent/./chat", "/x/../agent/chat", "/agent/chat/", "/agent//chat"}
	limited := 0
	for _, p := range tricks {
		if rec := h.serve("POST", p, "192.0.2.1:1000", nil); rec.Code == http.StatusTooManyRequests {
			limited++
		} else if rec.Header().Get("RateLimit-Limit") != "2" {
			t.Errorf("%s was not counted by the ai-chat rule", p)
		}
	}
	// Burst 2: every spelling shares one bucket, so all but 2 are limited.
	if limited != len(tricks)-2 {
		t.Fatalf("%d of %d requests limited, want %d", limited, len(tricks), len(tricks)-2)
	}
}

func TestHeaderKeyedRule(t *testing.T) {
	h := newHarness(t, "", nil)
	if rec := h.serve("GET", "/keyed/a", "192.0.2.1:1000", map[string]string{"X-Api-Key": "alice"}); rec.Code != 200 {
		t.Fatalf("alice's first request: %d", rec.Code)
	}
	if rec := h.serve("GET", "/keyed/a", "192.0.2.1:1000", map[string]string{"X-Api-Key": "alice"}); rec.Code != 429 {
		t.Fatalf("alice's second request: %d, want 429", rec.Code)
	}
	// Same IP, different key: a separate caller.
	if rec := h.serve("GET", "/keyed/a", "192.0.2.1:1000", map[string]string{"X-Api-Key": "bob"}); rec.Code != 200 {
		t.Fatalf("bob was limited by alice's count: %d", rec.Code)
	}
	// No key: falls back to the IP, a third caller.
	if rec := h.serve("GET", "/keyed/a", "192.0.2.1:1000", nil); rec.Code != 200 {
		t.Fatalf("keyless request: %d", rec.Code)
	}
	if rec := h.serve("GET", "/keyed/a", "192.0.2.1:1000", nil); rec.Code != 429 {
		t.Fatalf("second keyless request from the same IP: %d, want 429", rec.Code)
	}
}

func TestSpoofedHeaderFromUntrustedPeerIsOneCaller(t *testing.T) {
	// An attacker connecting directly rotates CF-Connecting-IP to look like
	// many callers. Their own address is used, so they share one bucket.
	h := newHarness(t, "client_ip: {trusted_header: CF-Connecting-IP, trusted_proxies: [10.0.0.0/8]}\n", nil)
	allowed := 0
	for i := range 10 {
		hdr := map[string]string{"CF-Connecting-IP": fmt.Sprintf("198.51.100.%d", i)}
		if rec := h.serve("POST", "/agent/chat", "203.0.113.66:4000", hdr); rec.Code == 200 {
			allowed++
		}
	}
	if allowed != 2 {
		t.Fatalf("allowed %d spoofed requests, want 2 (one caller's burst)", allowed)
	}

	// Through the trusted proxy, the same header values are real callers.
	for i := range 10 {
		hdr := map[string]string{"CF-Connecting-IP": fmt.Sprintf("198.51.100.%d", i)}
		if rec := h.serve("POST", "/agent/chat", "10.0.0.5:4000", hdr); rec.Code != 200 {
			t.Fatalf("real caller %d via the trusted proxy: %d", i, rec.Code)
		}
	}
}

func TestRequestPassesThroughUnchanged(t *testing.T) {
	h := newHarness(t, "client_ip: {trusted_header: CF-Connecting-IP, trusted_proxies: [0.0.0.0/0, \"::/0\"]}\n", nil)

	sent := map[string]string{
		"Host":              "api.propsight.example",
		"X-Forwarded-For":   "198.51.100.7, 172.70.1.1",
		"X-Forwarded-Proto": "https",
		"CF-Connecting-IP":  "198.51.100.7",
		"Authorization":     "Bearer abc",
	}
	resp := h.do(t, "GET", "/market/42?window=12m&x=%2F", sent)
	var got echoed
	if err := json.Unmarshal(resp.Body, &got); err != nil {
		t.Fatal(err)
	}
	if got.Host != sent["Host"] {
		t.Errorf("upstream saw Host %q, want %q", got.Host, sent["Host"])
	}
	if got.Path != "/market/42" || got.RawQuery != "window=12m&x=%2F" {
		t.Errorf("upstream saw %s?%s", got.Path, got.RawQuery)
	}
	for _, k := range []string{"X-Forwarded-For", "X-Forwarded-Proto", "CF-Connecting-IP", "Authorization"} {
		if v := got.Header.Values(k); len(v) != 1 || v[0] != sent[k] {
			t.Errorf("upstream saw %s = %q, want exactly %q", k, v, sent[k])
		}
	}

	// Without X-Forwarded-For, none is invented.
	resp = h.do(t, "GET", "/markets", nil)
	got = echoed{}
	if err := json.Unmarshal(resp.Body, &got); err != nil {
		t.Fatal(err)
	}
	if v := got.Header.Get("X-Forwarded-For"); v != "" {
		t.Errorf("upstream saw an X-Forwarded-For the client never sent: %q", v)
	}
}

func TestNoCompressionAddedOnTheWay(t *testing.T) {
	// Go's HTTP client normally asks for gzip on its own and unzips the
	// reply. The gateway must not: the upstream should see exactly what the
	// client asked for. (httptest.NewRequest adds no Accept-Encoding.)
	h := newHarness(t, "", nil)
	rec := h.serve("GET", "/markets", "192.0.2.1:1000", nil)
	var got echoed
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if v := got.Header.Get("Accept-Encoding"); v != "" {
		t.Fatalf("upstream saw Accept-Encoding %q that the client never sent", v)
	}
}

func TestPostBodyIsForwarded(t *testing.T) {
	h := newHarness(t, "", nil)
	req, _ := http.NewRequest("POST", h.front.URL+"/compare", strings.NewReader(`{"markets":["a","b"]}`))
	resp, err := h.front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var got echoed
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.Body != `{"markets":["a","b"]}` {
		t.Fatalf("upstream got body %q", got.Body)
	}
}

func TestGzipBodyPassesThroughByteForByte(t *testing.T) {
	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	_, _ = zw.Write([]byte(strings.Repeat(`{"market":"Austin"}`, 200)))
	_ = zw.Close()

	h := newHarness(t, "", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept-Encoding") != "gzip" {
			http.Error(w, "client did not ask for gzip", 400)
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(zipped.Bytes())
	})

	// A client that handles gzip itself, so it sees the raw bytes.
	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	req, _ := http.NewRequest("GET", h.front.URL+"/markets", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	got, _ := io.ReadAll(resp.Body)
	if resp.Header.Get("Content-Encoding") != "gzip" || !bytes.Equal(got, zipped.Bytes()) {
		t.Fatalf("body changed in transit: encoding %q, %d bytes vs %d sent",
			resp.Header.Get("Content-Encoding"), len(got), zipped.Len())
	}
}

func TestServerSentEventsStreamOneByOne(t *testing.T) {
	// The upstream sends one event, then waits until the test has read it
	// through the gateway before sending the next. If the gateway buffered
	// the response, the first read would never finish.
	next := make(chan struct{})
	h := newHarness(t, "", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		for i := 1; i <= 3; i++ {
			_, _ = fmt.Fprintf(w, "data: {\"n\":%d}\n\n", i)
			w.(http.Flusher).Flush()
			if i < 3 {
				select {
				case <-next:
				case <-time.After(5 * time.Second):
					return
				}
			}
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", h.front.URL+"/agent/chat", nil)
	resp, err := h.front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q", ct)
	}

	br := bufio.NewReader(resp.Body)
	for i := 1; i <= 3; i++ {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("event %d did not arrive on its own (the proxy is buffering?): %v", i, err)
		}
		if want := fmt.Sprintf("data: {\"n\":%d}\n", i); line != want {
			t.Fatalf("event %d = %q, want %q", i, line, want)
		}
		_, _ = br.ReadString('\n') // the blank line ending the event
		if i < 3 {
			next <- struct{}{}
		}
	}
}

func TestCORSOnGatewayResponses(t *testing.T) {
	h := newHarness(t, "cors: {allowed_origins: [\"https://app.example\"]}\n", nil)
	for range 2 {
		h.do(t, "POST", "/agent/chat", nil)
	}

	resp := h.do(t, "POST", "/agent/chat", map[string]string{"Origin": "https://app.example"})
	if resp.StatusCode != 429 {
		t.Fatalf("status %d, want 429", resp.StatusCode)
	}
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "https://app.example" {
		t.Errorf("Access-Control-Allow-Origin = %q", got)
	}
	if got := resp.Header.Get("Access-Control-Expose-Headers"); !strings.Contains(got, "Retry-After") {
		t.Errorf("Retry-After not exposed to scripts: %q", got)
	}
	if got := resp.Header.Get("Vary"); got != "Origin" {
		t.Errorf("Vary = %q, want Origin", got)
	}

	resp = h.do(t, "POST", "/agent/chat", map[string]string{"Origin": "https://evil.example"})
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "" {
		t.Errorf("unlisted origin was allowed: %q", got)
	}
}

func TestHealthz(t *testing.T) {
	h := newHarness(t, "", nil)
	resp := h.do(t, "GET", "/healthz", nil)
	if resp.StatusCode != 200 || string(resp.Body) != "ok\n" {
		t.Fatalf("/healthz: %d %q", resp.StatusCode, resp.Body)
	}
	if h.hits.Load() != 0 {
		t.Fatal("/healthz was forwarded upstream")
	}
}

func TestMetricsAccess(t *testing.T) {
	t.Run("token configured but not set: off for everyone", func(t *testing.T) {
		// What Render looked like: its proxy reaches the container over
		// loopback, so a loopback fallback made /metrics public.
		t.Setenv("TEST_UNSET_METRICS_TOKEN", "")
		h := newHarness(t, "metrics: {token_env: TEST_UNSET_METRICS_TOKEN}\n", nil)
		for _, peer := range []string{"127.0.0.1:4000", "[::1]:4000", "203.0.113.5:4000"} {
			if rec := h.serve("GET", "/metrics", peer, nil); rec.Code != 404 {
				t.Errorf("peer %s: %d, want 404", peer, rec.Code)
			}
		}
	})
	t.Run("no token: loopback, but not through a proxy", func(t *testing.T) {
		h := newHarness(t, "client_ip: {trusted_header: CF-Connecting-IP, trusted_proxies: [127.0.0.0/8]}\n", nil)
		if rec := h.serve("GET", "/metrics", "127.0.0.1:4000", nil); rec.Code != 200 {
			t.Errorf("plain loopback request: %d, want 200", rec.Code)
		}
		for _, hdr := range []map[string]string{
			{"X-Forwarded-For": "198.51.100.7"},
			{"Forwarded": "for=198.51.100.7"},
			{"CF-Connecting-IP": "198.51.100.7"},
		} {
			if rec := h.serve("GET", "/metrics", "127.0.0.1:4000", hdr); rec.Code != 404 {
				t.Errorf("loopback request with %v: %d, want 404 (it came through a proxy)", hdr, rec.Code)
			}
		}
	})
	t.Run("no token: loopback only", func(t *testing.T) {
		h := newHarness(t, "", nil)
		h.do(t, "GET", "/markets", nil)
		resp := h.do(t, "GET", "/metrics", nil)
		body := resp.Body
		if resp.StatusCode != 200 || !strings.Contains(string(body), `floodgate_requests_total{outcome="allowed",rule="default"} 1`) {
			t.Fatalf("loopback /metrics: %d\n%s", resp.StatusCode, body)
		}
		if !strings.Contains(string(body), `floodgate_tracked_keys{rule="default"} 1`) {
			t.Errorf("tracked keys gauge missing or wrong")
		}
		if rec := h.serve("GET", "/metrics", "203.0.113.5:4000", nil); rec.Code != 404 {
			t.Fatalf("remote /metrics without a token: %d, want 404", rec.Code)
		}
	})
	t.Run("token set", func(t *testing.T) {
		t.Setenv("TEST_METRICS_TOKEN", "s3cret")
		h := newHarness(t, "metrics: {token_env: TEST_METRICS_TOKEN}\n", nil)
		for auth, want := range map[string]int{"": 404, "Bearer wrong": 404, "s3cret": 404, "Bearer s3cret": 200} {
			hdr := map[string]string{}
			if auth != "" {
				hdr["Authorization"] = auth
			}
			if rec := h.serve("GET", "/metrics", "203.0.113.5:4000", hdr); rec.Code != want {
				t.Errorf("Authorization %q: %d, want %d", auth, rec.Code, want)
			}
		}
		if rec := h.serve("GET", "/metrics", "127.0.0.1:4000", nil); rec.Code != 404 {
			t.Errorf("with a token set, loopback without it got %d, want 404", rec.Code)
		}
	})
}

func TestUpstreamDown(t *testing.T) {
	h := newHarness(t, "cors: {allowed_origins: [\"https://app.example\"]}\n", nil)
	h.upstream.Close()

	resp := h.do(t, "GET", "/markets", map[string]string{"Origin": "https://app.example"})
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status %d, want 502", resp.StatusCode)
	}
	var body errorBody
	if err := json.Unmarshal(resp.Body, &body); err != nil || body.Error == "" {
		t.Fatalf("502 body: %+v, %v", body, err)
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "https://app.example" {
		t.Error("502 is missing CORS headers")
	}
}

type failingLimiter struct{}

func (failingLimiter) Allow(context.Context, string) (limiter.Decision, error) {
	return limiter.Decision{}, errors.New("redis: connection refused")
}

func TestLimiterErrors(t *testing.T) {
	for _, c := range []struct {
		policy string
		want   int
		hits   int64
	}{{"allow", 200, 1}, {"deny", 503, 0}} {
		t.Run(c.policy, func(t *testing.T) {
			h := newHarness(t, "on_limiter_error: "+c.policy+"\n", nil)
			for _, r := range h.gw.rules {
				if r.name == "default" {
					r.limiter = failingLimiter{}
				}
			}
			resp := h.do(t, "GET", "/markets", nil)
			if resp.StatusCode != c.want {
				t.Fatalf("status %d, want %d", resp.StatusCode, c.want)
			}
			if resp.Header.Get("RateLimit-Limit") != "" {
				t.Error("RateLimit headers sent without a decision")
			}
			if n := h.hits.Load(); n != c.hits {
				t.Errorf("upstream saw %d requests, want %d", n, c.hits)
			}
		})
	}
}

func TestUnmatchedRequestsPassWithoutLimit(t *testing.T) {
	h := newHarness(t, "", nil)
	h.gw.rules = h.gw.rules[:3] // drop keyed and default
	resp := h.do(t, "GET", "/markets", nil)
	if resp.StatusCode != 200 || resp.Header.Get("RateLimit-Limit") != "" {
		t.Fatalf("unmatched request: %d, RateLimit-Limit %q", resp.StatusCode, resp.Header.Get("RateLimit-Limit"))
	}
}

func TestClientDisconnectIsNotAnUpstreamError(t *testing.T) {
	started := make(chan struct{})
	h := newHarness(t, "", func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	})
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", h.front.URL+"/slow", nil)
	go func() {
		<-started
		cancel()
	}()
	resp, err := h.front.Client().Do(req)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("request succeeded after being cancelled")
	}
	// The gateway notices the disconnect asynchronously.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if rec := h.serve("GET", "/metrics", "127.0.0.1:1", nil); strings.Contains(rec.Body.String(), `code="none"`) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rec := h.serve("GET", "/metrics", "127.0.0.1:1", nil); strings.Contains(rec.Body.String(), "floodgate_upstream_errors_total 1") {
		t.Fatal("a client hanging up was counted as an upstream failure")
	}
}

func TestRunCleanupStopsWithContext(t *testing.T) {
	h := newHarness(t, "", nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		h.gw.RunCleanup(ctx)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunCleanup did not return after cancel")
	}
}

func TestServeShutsDownGracefully(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		_, _ = w.Write([]byte("finished"))
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- Serve(ctx, NewServer(handler, config.Timeouts{ReadHeader: time.Second}), ln, 5*time.Second)
	}()

	type result struct {
		body string
		err  error
	}
	inflight := make(chan result, 1)
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String())
		if err != nil {
			inflight <- result{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		b, err := io.ReadAll(resp.Body)
		inflight <- result{string(b), err}
	}()

	<-entered
	stop() // SIGTERM arrives while a request is in flight

	// New connections are refused once shutdown starts.
	deadline := time.Now().Add(2 * time.Second)
	for {
		c, err := net.DialTimeout("tcp", ln.Addr().String(), 100*time.Millisecond)
		if err != nil {
			break
		}
		_ = c.Close()
		if time.Now().After(deadline) {
			t.Fatal("still accepting connections after shutdown began")
		}
		time.Sleep(10 * time.Millisecond)
	}

	close(release)
	if r := <-inflight; r.err != nil || r.body != "finished" {
		t.Fatalf("in-flight request: %q, %v; want it to finish", r.body, r.err)
	}
	if err := <-served; err != nil {
		t.Fatalf("Serve returned %v", err)
	}
}

func TestServeGivesUpAfterGracePeriod(t *testing.T) {
	entered := make(chan struct{})
	handler := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done() // a stream that never ends by itself
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- Serve(ctx, NewServer(handler, config.Timeouts{}), ln, 100*time.Millisecond) }()
	clientDone := make(chan error, 1)
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String())
		if err == nil {
			_ = resp.Body.Close()
		}
		clientDone <- err
	}()
	<-entered
	stop()
	select {
	case err := <-served:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Serve returned %v, want a deadline error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not give up after the grace period")
	}
	// The stuck connection must actually be closed, not left open forever.
	select {
	case err := <-clientDone:
		if err == nil {
			t.Fatal("the stuck request got a response instead of being cut off")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the stuck connection was left open after the grace period")
	}
}

func TestServeReportsListenerFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = ln.Close()
	if err := Serve(context.Background(), NewServer(http.NotFoundHandler(), config.Timeouts{}), ln, time.Second); err == nil {
		t.Fatal("Serve on a closed listener returned nil")
	}
}
