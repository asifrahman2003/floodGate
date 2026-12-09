// File: internal/config/config_test.go
// Author: Asifur Rahman
// Purpose: Tests config loading: the example file, defaults, env expansion, and every validation error.

package config

import (
	"strings"
	"testing"
	"time"

	"github.com/asifrahman2003/floodGate/internal/store"
)

func TestExampleConfigLoads(t *testing.T) {
	t.Setenv("PORT", "10000")
	t.Setenv("PROPSIGHT_ALLOWED_ORIGINS", "https://prop-sight-amber.vercel.app/, http://localhost:5173")

	cfg, err := Load("../../config/example.yaml", Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != ":10000" {
		t.Errorf("Listen = %q, want :10000", cfg.Listen)
	}
	if got := cfg.UpstreamURL.String(); got != "http://127.0.0.1:8000" {
		t.Errorf("UpstreamURL = %q", got)
	}
	want := []string{"https://prop-sight-amber.vercel.app", "http://localhost:5173"}
	if strings.Join(cfg.CORS.AllowedOrigins, " ") != strings.Join(want, " ") {
		t.Errorf("AllowedOrigins = %q, want %q", cfg.CORS.AllowedOrigins, want)
	}
	if len(cfg.ClientIP.Proxies) != 2 {
		t.Errorf("parsed %d trusted proxy ranges, want 2", len(cfg.ClientIP.Proxies))
	}

	names := []string{}
	for _, r := range cfg.Rules {
		names = append(names, r.Name)
	}
	if got := strings.Join(names, ","); got != "health,preflight,ai-chat,auth,default" {
		t.Errorf("rules = %s", got)
	}
	chat := cfg.Rules[2]
	if chat.Key != "ip" || chat.Limit != 5 || chat.Per != time.Minute || chat.Burst != 2 || chat.Match.Methods[0] != "POST" {
		t.Errorf("ai-chat rule = %+v", chat)
	}
}

func TestListenOverrideWinsOverFile(t *testing.T) {
	t.Setenv("PORT", "")
	cfg, err := Load("../../config/example.yaml", Overrides{Listen: "127.0.0.1:5050"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != "127.0.0.1:5050" {
		t.Errorf("Listen = %q", cfg.Listen)
	}
}

func TestDefaults(t *testing.T) {
	cfg, err := Parse(strings.NewReader(`
upstream: http://127.0.0.1:9000
rules:
  - name: all
    algorithm: sliding_window
    limit: 10
    per: 1s
`), Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	checks := map[string]bool{
		"listen":           cfg.Listen == ":8080",
		"store":            cfg.Store == store.Sharded,
		"on_limiter_error": cfg.OnLimiterError == "allow",
		"log_level":        cfg.LogLevel == "info",
		"cleanup_interval": cfg.CleanupInterval == time.Minute,
		"ipv6_prefix":      cfg.ClientIP.IPv6Prefix == 64,
		"read_header":      cfg.Timeouts.ReadHeader == 10*time.Second,
		"idle":             cfg.Timeouts.Idle == 120*time.Second,
		"shutdown":         cfg.Timeouts.Shutdown == 25*time.Second,
		"upstream_dial":    cfg.Timeouts.UpstreamDial == 5*time.Second,
		"rule key":         cfg.Rules[0].Key == "ip",
	}
	for name, ok := range checks {
		if !ok {
			t.Errorf("default for %s not applied: %+v", name, cfg)
		}
	}
}

func TestInvalidConfigs(t *testing.T) {
	const good = `
upstream: http://127.0.0.1:9000
rules:
  - name: all
    algorithm: token_bucket
    limit: 10
    per: 1s
    burst: 5
`
	cases := []struct {
		name, yaml, wantErr string
	}{
		{"typo in a key", good + "  - name: x\n    exmept: true\n", "exmept"},
		{"no upstream", "rules: [{name: a, exempt: true}]", "upstream is required"},
		{"upstream not http", strings.Replace(good, "http://127.0.0.1:9000", "ftp://x", 1), "must be an http"},
		{"listen without port", "listen: \":\"\n" + good, "needs a port"},
		{"unknown store", "store: memcached\n" + good, "unknown kind"},
		{"redis without url_env", "store: redis\n" + good, "redis.url_env must name"},
		{"redis url_env not a name", "store: redis\nredis: {url_env: \"my url\"}\n" + good, "not an environment variable name"},
		{"redis url_env unset", "store: redis\nredis: {url_env: FLOODGATE_TEST_UNSET_VAR}\n" + good, "is not set"},
		{"redis negative timeout", "store: redis\nredis: {url_env: FLOODGATE_TEST_REDIS_URL, timeout: -1s}\n" + good, "redis.timeout"},
		{"redis with sliding window", "store: redis\nredis: {url_env: FLOODGATE_TEST_REDIS_URL}\n" +
			strings.Replace(strings.Replace(good, "token_bucket", "sliding_window", 1), "    burst: 5\n", "", 1), "token_bucket only"},
		{"bad on_limiter_error", "on_limiter_error: maybe\n" + good, "allow or deny"},
		{"bad log level", "log_level: loud\n" + good, "log_level"},
		{"header without proxies", "client_ip: {trusted_header: CF-Connecting-IP}\n" + good, "trusted_proxies must list"},
		{"proxies without header", "client_ip: {trusted_proxies: [10.0.0.0/8]}\n" + good, "trusted_header is not"},
		{"bad CIDR", "client_ip: {trusted_header: X-Real-IP, trusted_proxies: [10.0.0.0/33]}\n" + good, "not a CIDR"},
		{"bad header name", "client_ip: {trusted_header: \"Bad Header\", trusted_proxies: [0.0.0.0/0]}\n" + good, "not a valid header name"},
		{"ipv6 prefix too long", "client_ip: {ipv6_prefix: 129}\n" + good, "ipv6_prefix"},
		{"bad origin", "cors: {allowed_origins: [example.com]}\n" + good, "must look like"},
		{"bad token env", "metrics: {token_env: \"1BAD\"}\n" + good, "not an environment variable"},
		{"negative timeout", "timeouts: {idle: -1s}\n" + good, "timeouts.idle"},
		{"no rules", "upstream: http://x", "at least one rule"},
		{"bad rule name", strings.Replace(good, "name: all", "name: All Rules", 1), "lower case"},
		{"duplicate rule name", good + "  - name: all\n    exempt: true\n", "used twice"},
		{"bad method", strings.Replace(good, "    limit: 10", "    match: {methods: [\"GE T\"]}\n    limit: 10", 1), "method"},
		{"path without slash", strings.Replace(good, "    limit: 10", "    match: {paths: [agent]}\n    limit: 10", 1), "must start with /"},
		{"star in the middle", strings.Replace(good, "    limit: 10", "    match: {paths: [\"/a/*/b\"]}\n    limit: 10", 1), "may only end in *"},
		{"exempt with a limit", "upstream: http://x\nrules: [{name: a, exempt: true, limit: 3}]", "exempt rule takes no"},
		{"bad key", strings.Replace(good, "    limit: 10", "    key: cookie\n    limit: 10", 1), "key must be"},
		{"zero limit", strings.Replace(good, "limit: 10", "limit: 0", 1), "limit must be positive"},
		{"no per", strings.Replace(good, "    per: 1s\n", "", 1), "per must be"},
		{"bucket without burst", strings.Replace(good, "    burst: 5\n", "", 1), "positive burst"},
		{"window with burst", strings.Replace(good, "token_bucket", "sliding_window", 1), "does not use burst"},
		{"unknown algorithm", strings.Replace(good, "token_bucket", "leaky_bucket", 1), "algorithm must be"},
	}
	t.Setenv("FLOODGATE_TEST_REDIS_URL", "redis://127.0.0.1:6379/0")
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse(strings.NewReader(c.yaml), Overrides{})
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("error = %v, want it to mention %q", err, c.wantErr)
			}
		})
	}
}

func TestRedisSettings(t *testing.T) {
	t.Setenv("TEST_REDIS_URL", "redis://:secret@redis.internal:6379/2")
	cfg, err := Parse(strings.NewReader(`
upstream: http://127.0.0.1:9000
store: redis
redis: { url_env: TEST_REDIS_URL }
rules: [{name: all, algorithm: token_bucket, limit: 10, per: 1s, burst: 5}]
`), Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Redis.URL != "redis://:secret@redis.internal:6379/2" {
		t.Errorf("URL = %q, want the value of TEST_REDIS_URL", cfg.Redis.URL)
	}
	if cfg.Redis.Timeout != 50*time.Millisecond || cfg.Redis.KeyPrefix != "floodgate:" {
		t.Errorf("defaults not applied: %+v", cfg.Redis)
	}
}

func TestAllErrorsReportedAtOnce(t *testing.T) {
	// Fixing a config one error per run is tedious, so report them all.
	_, err := Parse(strings.NewReader(`
on_limiter_error: maybe
log_level: loud
rules: [{name: a, algorithm: nope, limit: 0}]
`), Overrides{})
	for _, want := range []string{"upstream is required", "on_limiter_error", "log_level", "algorithm must be", "limit must be positive"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %q: %v", want, err)
		}
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load("does-not-exist.yaml", Overrides{}); err == nil {
		t.Fatal("Load of a missing file succeeded")
	}
}
