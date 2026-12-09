// File: internal/gateway/redis_test.go
// Author: Asifur Rahman
// Purpose: Tests Redis mode end to end: several gateways share one limit, and Redis outages follow on_limiter_error.

package gateway

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asifrahman2003/floodGate/internal/clock"
	"github.com/asifrahman2003/floodGate/internal/config"
	"github.com/asifrahman2003/floodGate/internal/metrics"
	"github.com/asifrahman2003/floodGate/internal/testredis"
)

// redisGateway starts one gateway instance in Redis mode in front of
// upstream and returns its URL. extra is more top-level YAML.
func redisGateway(t *testing.T, srv *testredis.Server, upstream, extra string) string {
	return redisGatewayWithTimeout(t, srv, upstream, extra, "100ms")
}

func redisGatewayWithTimeout(t *testing.T, srv *testredis.Server, upstream, extra, timeout string) string {
	t.Helper()
	t.Setenv("TEST_GATEWAY_REDIS_URL", srv.URL())
	cfg, err := config.Parse(strings.NewReader(`
upstream: `+upstream+`
store: redis
redis: { url_env: TEST_GATEWAY_REDIS_URL, timeout: `+timeout+`, key_prefix: "gwtest:" }
`+extra+`
rules:
  - name: ai-chat
    match: { methods: [POST], paths: [/agent/chat] }
    algorithm: token_bucket
    limit: 1
    per: 1h
    burst: 25
  - name: default
    algorithm: token_bucket
    limit: 1
    per: 1h
    burst: 3
`), config.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	gw, err := New(cfg, clock.Real{}, metrics.New(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gw.Close() })
	front := httptest.NewServer(gw)
	t.Cleanup(front.Close)
	return front.URL
}

func countingUpstream(t *testing.T) (*httptest.Server, *atomic.Int64) {
	var hits atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(up.Close)
	return up, &hits
}

func status(t *testing.T, method, url string) int {
	t.Helper()
	req, _ := http.NewRequest(method, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Errorf("%s %s: %v", method, url, err)
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func TestRedisModeInstancesShareOneLimit(t *testing.T) {
	// Three gateways, one Redis. 300 requests hit them round-robin, all at
	// once. With a burst of 25, exactly 25 may pass in total: each gateway
	// alone would have allowed 25 of its own.
	//
	// This tests sharing, not speed, so the timeout is generous, and a check
	// that fails anyway is denied (503) instead of waved through. With fail
	// open, a slow machine (CI, with the race detector) turned timed-out
	// checks into 200s that looked like the limit was broken.
	srv := testredis.Start(t)
	up, hits := countingUpstream(t)
	var fronts []string
	for range 3 {
		fronts = append(fronts, redisGatewayWithTimeout(t, srv, up.URL, "on_limiter_error: deny", "5s"))
	}

	var ok, limited, other atomic.Int64
	var wg sync.WaitGroup
	for i := range 300 {
		wg.Go(func() {
			switch status(t, "POST", fronts[i%3]+"/agent/chat") {
			case 200:
				ok.Add(1)
			case 429:
				limited.Add(1)
			default:
				other.Add(1)
			}
		})
	}
	wg.Wait()

	if other.Load() != 0 {
		t.Fatalf("%d requests got neither 200 nor 429: limit checks failed, so sharing was not tested", other.Load())
	}
	if ok.Load() != 25 || limited.Load() != 275 {
		t.Fatalf("allowed %d and limited %d across 3 gateways, want exactly 25 and 275", ok.Load(), limited.Load())
	}
	if hits.Load() != 25 {
		t.Fatalf("upstream saw %d requests, want 25", hits.Load())
	}
}

func TestRedisModeRulesKeepSeparateCounts(t *testing.T) {
	// The same caller has a separate count per rule, across instances too:
	// using up ai-chat on one gateway must not limit /markets on another.
	srv := testredis.Start(t)
	up, _ := countingUpstream(t)
	a, b := redisGateway(t, srv, up.URL, ""), redisGateway(t, srv, up.URL, "")
	for range 30 {
		status(t, "POST", a+"/agent/chat")
	}
	if got := status(t, "POST", b+"/agent/chat"); got != 429 {
		t.Fatalf("ai-chat on the second gateway: %d, want 429 (shared count)", got)
	}
	if got := status(t, "GET", b+"/markets"); got != 200 {
		t.Fatalf("default rule limited by ai-chat's count: %d", got)
	}
}

func TestRedisModeOutage(t *testing.T) {
	for _, c := range []struct {
		policy     string
		wantStatus int
		reachesAPI bool
	}{
		{"allow", 200, true},
		{"deny", 503, false},
	} {
		t.Run("on_limiter_error="+c.policy, func(t *testing.T) {
			srv := testredis.Start(t)
			up, hits := countingUpstream(t)
			front := redisGateway(t, srv, up.URL, "on_limiter_error: "+c.policy)

			srv.Stop(t)
			before := hits.Load()
			for i := range 5 {
				start := time.Now()
				if got := status(t, "GET", front+"/markets"); got != c.wantStatus {
					t.Fatalf("request %d with Redis down: %d, want %d", i, got, c.wantStatus)
				}
				if took := time.Since(start); took > time.Second {
					t.Fatalf("request %d with Redis down took %v", i, took)
				}
			}
			if reached := hits.Load() > before; reached != c.reachesAPI {
				t.Fatalf("requests reached the upstream: %v, want %v", reached, c.reachesAPI)
			}

			// Back up (and empty): limits apply again.
			srv.Start(t)
			deadline := time.Now().Add(10 * time.Second)
			for status(t, "GET", front+"/markets") != 200 {
				if time.Now().After(deadline) {
					t.Fatal("gateway did not recover after Redis restarted")
				}
				time.Sleep(50 * time.Millisecond)
			}
			codes := []int{}
			for range 4 {
				codes = append(codes, status(t, "GET", front+"/markets"))
			}
			// Burst 3, one already used by the recovery check above.
			if fmt.Sprint(codes) != "[200 200 429 429]" {
				t.Fatalf("after recovery got %v, want [200 200 429 429]", codes)
			}
		})
	}
}

func TestRedisModeStartsWithRedisDown(t *testing.T) {
	// A gateway that starts while Redis is down must still start and serve,
	// following on_limiter_error, rather than crash-looping.
	srv := testredis.Start(t)
	srv.Stop(t)
	up, _ := countingUpstream(t)
	front := redisGateway(t, srv, up.URL, "on_limiter_error: allow")
	if got := status(t, "GET", front+"/markets"); got != 200 {
		t.Fatalf("with Redis down at startup: %d, want 200 (fail open)", got)
	}
}

func TestRedisModeRejectsBadURL(t *testing.T) {
	t.Setenv("TEST_BAD_REDIS_URL", "not a url")
	cfg, err := config.Parse(strings.NewReader(`
upstream: http://127.0.0.1:9
store: redis
redis: { url_env: TEST_BAD_REDIS_URL }
rules: [{name: all, algorithm: token_bucket, limit: 1, per: 1s, burst: 1}]
`), config.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = New(cfg, clock.Real{}, metrics.New(), slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "TEST_BAD_REDIS_URL") {
		t.Fatalf("error = %v, want it to name the variable", err)
	}
}
