// File: internal/config/config.go
// Author: Asifur Rahman
// Purpose: Loads the YAML config, fills in defaults, and rejects anything ambiguous or unsafe.

// Package config reads floodGate's YAML configuration. Unknown keys are an
// error, so a typo cannot silently turn a limit off.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/asifrahman2003/floodGate/internal/store"
)

// Config is the whole configuration file.
type Config struct {
	// Listen is the address to serve on, such as ":8080". ${VAR} is expanded.
	Listen string `yaml:"listen"`
	// Upstream is the API behind the gateway, such as
	// "http://127.0.0.1:8000". ${VAR} is expanded.
	Upstream string `yaml:"upstream"`
	// Store is where limiter state lives: global, sharded or syncmap (in
	// this process), or redis (shared by every gateway using that Redis).
	Store store.Kind `yaml:"store"`
	// OnLimiterError is what to do when a limit cannot be checked: "allow"
	// (fail open) or "deny" (fail closed, with a 503).
	OnLimiterError string `yaml:"on_limiter_error"`
	// CleanupInterval is how often idle keys are evicted.
	CleanupInterval time.Duration `yaml:"cleanup_interval"`
	// LogLevel is debug, info, warn or error.
	LogLevel string `yaml:"log_level"`

	ClientIP ClientIP `yaml:"client_ip"`
	CORS     CORS     `yaml:"cors"`
	Metrics  Metrics  `yaml:"metrics"`
	Redis    Redis    `yaml:"redis"`
	Timeouts Timeouts `yaml:"timeouts"`
	Rules    []Rule   `yaml:"rules"`

	// UpstreamURL is Upstream, parsed. Filled in by Load.
	UpstreamURL *url.URL `yaml:"-"`
}

// ClientIP says where the caller's address comes from.
type ClientIP struct {
	// TrustedHeader, if set, holds the client address as written by a proxy
	// in front of floodGate, such as Cloudflare's CF-Connecting-IP. It is
	// read only from peers in TrustedProxies; otherwise, and when it is
	// empty, the connection's own address is used.
	TrustedHeader string `yaml:"trusted_header"`
	// TrustedProxies lists the CIDR ranges allowed to set TrustedHeader.
	// Required when TrustedHeader is set, so trusting everyone is always a
	// written-down decision ("0.0.0.0/0" and "::/0").
	TrustedProxies []string `yaml:"trusted_proxies"`
	// IPv6Prefix is how many leading bits of an IPv6 address identify one
	// caller. One home or server usually gets a whole /64, so limiting
	// single IPv6 addresses would let one caller rotate through billions.
	IPv6Prefix int `yaml:"ipv6_prefix"`

	// Proxies is TrustedProxies, parsed. Filled in by Load.
	Proxies []netip.Prefix `yaml:"-"`
}

// CORS lists browser origins allowed to read floodGate's own responses
// (429, 502, 503). Proxied responses keep the upstream's CORS headers.
type CORS struct {
	// AllowedOrigins are origins such as "https://example.com". Each entry
	// has ${VAR} expanded and is then split on commas, so one entry can
	// reuse an existing comma-separated environment variable.
	AllowedOrigins []string `yaml:"allowed_origins"`
}

// Metrics controls the Prometheus endpoint at /metrics.
type Metrics struct {
	// TokenEnv names an environment variable holding a bearer token, and
	// then /metrics always needs "Authorization: Bearer <token>". If the
	// variable is empty, /metrics is off. Leave TokenEnv out only where no
	// proxy runs on the same machine (local development): /metrics then
	// answers loopback connections that carry no forwarding headers.
	TokenEnv string `yaml:"token_env"`
}

// StoreRedis keeps limits in Redis instead of in memory.
const StoreRedis store.Kind = "redis"

// Redis configures store: redis.
type Redis struct {
	// URLEnv names the environment variable holding the Redis URL, such
	// as redis://:password@host:6379/0. The URL can contain a password, so
	// it never goes in this file.
	URLEnv string `yaml:"url_env"`
	// Timeout bounds every Redis call. Past it the check fails and
	// on_limiter_error decides, so a slow Redis cannot stall all traffic.
	Timeout time.Duration `yaml:"timeout"`
	// KeyPrefix starts every key, before the rule name.
	KeyPrefix string `yaml:"key_prefix"`

	// URL is the value of URLEnv. Filled in by Load.
	URL string `yaml:"-"`
}

// Timeouts bound how long connections and requests can take.
type Timeouts struct {
	// ReadHeader limits how long a client may take to send its headers,
	// which stops slow-header attacks from tying up connections.
	ReadHeader time.Duration `yaml:"read_header"`
	// Idle closes keep-alive connections that sit unused.
	Idle time.Duration `yaml:"idle"`
	// Shutdown is how long in-flight requests get to finish on SIGTERM.
	Shutdown time.Duration `yaml:"shutdown"`
	// UpstreamDial limits connecting to the upstream.
	UpstreamDial time.Duration `yaml:"upstream_dial"`
	// UpstreamResponseHeader limits waiting for the upstream's response
	// headers. Zero means no limit (the upstream's own timeout applies).
	UpstreamResponseHeader time.Duration `yaml:"upstream_response_header"`
}

// Rule limits the requests it matches. Rules are tried in order and the
// first match wins.
type Rule struct {
	Name  string `yaml:"name"`
	Match Match  `yaml:"match"`
	// Exempt rules are never limited.
	Exempt bool `yaml:"exempt"`
	// Key groups requests into callers: "ip" (default) or "header:Name".
	// A request without that header is keyed by IP instead.
	Key string `yaml:"key"`
	// Algorithm is token_bucket or sliding_window.
	Algorithm string `yaml:"algorithm"`
	// Limit requests per Per. For a token bucket that is the refill rate.
	Limit int           `yaml:"limit"`
	Per   time.Duration `yaml:"per"`
	// Burst is the token bucket's size. Not used by sliding_window.
	Burst int `yaml:"burst"`
}

// Match selects requests. Empty fields match everything.
type Match struct {
	// Methods such as GET or POST.
	Methods []string `yaml:"methods"`
	// Paths match exactly, or by prefix when they end in "*", as in
	// "/admin/*". Paths are compared after cleaning ("//a/./b" is "/a/b").
	Paths []string `yaml:"paths"`
}

// The algorithms a rule can use.
const (
	TokenBucket   = "token_bucket"
	SlidingWindow = "sliding_window"
)

// HeaderKeyPrefix starts a Rule.Key that names a header.
const HeaderKeyPrefix = "header:"

// Overrides replace values from the file, before validation. Command-line
// flags use them.
type Overrides struct {
	Listen string
}

// Load reads and validates the config file at path.
func Load(path string, o Overrides) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }() // read-only, so a close error loses nothing
	cfg, err := Parse(f, o)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

// Parse reads and validates a config from r.
func Parse(r io.Reader, o Overrides) (*Config, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var cfg Config
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("config: %w", err)
	}
	if o.Listen != "" {
		cfg.Listen = o.Listen
	}
	cfg.applyDefaults()
	cfg.expandEnv()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	setDefault(&c.Listen, ":8080")
	if c.Store == "" {
		c.Store = store.Sharded
	}
	setDefault(&c.OnLimiterError, "allow")
	setDefault(&c.LogLevel, "info")
	if c.CleanupInterval == 0 {
		c.CleanupInterval = time.Minute
	}
	if c.Store == StoreRedis {
		if c.Redis.Timeout == 0 {
			c.Redis.Timeout = 50 * time.Millisecond
		}
		setDefault(&c.Redis.KeyPrefix, "floodgate:")
	}
	if c.ClientIP.IPv6Prefix == 0 {
		c.ClientIP.IPv6Prefix = 64
	}
	t := &c.Timeouts
	if t.ReadHeader == 0 {
		t.ReadHeader = 10 * time.Second
	}
	if t.Idle == 0 {
		t.Idle = 120 * time.Second
	}
	if t.Shutdown == 0 {
		t.Shutdown = 25 * time.Second
	}
	if t.UpstreamDial == 0 {
		t.UpstreamDial = 5 * time.Second
	}
	for i := range c.Rules {
		if !c.Rules[i].Exempt && c.Rules[i].Key == "" {
			c.Rules[i].Key = "ip"
		}
	}
}

func setDefault(s *string, v string) {
	if *s == "" {
		*s = v
	}
}

// expandEnv fills in ${VAR} only in the fields that hold deployment-specific
// values. Expanding the whole file would let a stray $ in a path change it.
func (c *Config) expandEnv() {
	c.Listen = os.ExpandEnv(c.Listen)
	c.Upstream = os.ExpandEnv(c.Upstream)
	var origins []string
	for _, entry := range c.CORS.AllowedOrigins {
		for o := range strings.SplitSeq(os.ExpandEnv(entry), ",") {
			if o = strings.TrimRight(strings.TrimSpace(o), "/"); o != "" {
				origins = append(origins, o)
			}
		}
	}
	c.CORS.AllowedOrigins = origins
}

var (
	ruleNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)
	// An HTTP method is a token (RFC 9110); upper case by convention.
	methodRE = regexp.MustCompile(`^[A-Z]+$`)
	// A header field name is a token too.
	headerRE  = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
	envNameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

func (c *Config) validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	// ":${PORT}" with PORT unset expands to ":", which would quietly listen
	// on a random port.
	if _, port, err := net.SplitHostPort(c.Listen); err != nil || port == "" {
		add("listen %q needs a port, such as :8080 (is an environment variable unset?)", c.Listen)
	}
	if c.Upstream == "" {
		add("upstream is required")
	} else if u, err := url.Parse(c.Upstream); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		add("upstream %q must be an http:// or https:// URL with a host", c.Upstream)
	} else {
		c.UpstreamURL = u
	}
	if c.Store == StoreRedis {
		switch {
		case c.Redis.URLEnv == "":
			add("store is redis, so redis.url_env must name the variable holding the Redis URL")
		case !envNameRE.MatchString(c.Redis.URLEnv):
			add("redis.url_env %q is not an environment variable name", c.Redis.URLEnv)
		default:
			if c.Redis.URL = os.Getenv(c.Redis.URLEnv); c.Redis.URL == "" {
				add("store is redis, but the environment variable %s is not set", c.Redis.URLEnv)
			}
		}
		if c.Redis.Timeout < 0 {
			add("redis.timeout must be positive")
		}
	} else if _, err := store.New[struct{}](store.Options{Kind: c.Store}); err != nil {
		add("store: %v (or redis)", err)
	}
	if c.OnLimiterError != "allow" && c.OnLimiterError != "deny" {
		add("on_limiter_error must be allow or deny, got %q", c.OnLimiterError)
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		add("log_level must be debug, info, warn or error, got %q", c.LogLevel)
	}
	if c.CleanupInterval < 0 {
		add("cleanup_interval must be positive")
	}

	ip := &c.ClientIP
	if ip.TrustedHeader != "" && !headerRE.MatchString(ip.TrustedHeader) {
		add("client_ip.trusted_header %q is not a valid header name", ip.TrustedHeader)
	}
	if ip.TrustedHeader != "" && len(ip.TrustedProxies) == 0 {
		add("client_ip.trusted_header is set, so client_ip.trusted_proxies must list who may set it (use 0.0.0.0/0 and ::/0 to trust every peer)")
	}
	if ip.TrustedHeader == "" && len(ip.TrustedProxies) > 0 {
		add("client_ip.trusted_proxies is set but client_ip.trusted_header is not")
	}
	for _, s := range ip.TrustedProxies {
		p, err := netip.ParsePrefix(s)
		if err != nil {
			add("client_ip.trusted_proxies: %q is not a CIDR range: %v", s, err)
			continue
		}
		ip.Proxies = append(ip.Proxies, p.Masked())
	}
	if ip.IPv6Prefix < 1 || ip.IPv6Prefix > 128 {
		add("client_ip.ipv6_prefix must be between 1 and 128, got %d", ip.IPv6Prefix)
	}

	for _, o := range c.CORS.AllowedOrigins {
		if u, err := url.Parse(o); err != nil || u.Scheme == "" || u.Host == "" || u.Path != "" {
			add("cors.allowed_origins: %q must look like https://example.com", o)
		}
	}
	if c.Metrics.TokenEnv != "" && !envNameRE.MatchString(c.Metrics.TokenEnv) {
		add("metrics.token_env %q is not an environment variable name", c.Metrics.TokenEnv)
	}

	t := c.Timeouts
	for name, d := range map[string]time.Duration{
		"read_header": t.ReadHeader, "idle": t.Idle, "shutdown": t.Shutdown,
		"upstream_dial": t.UpstreamDial, "upstream_response_header": t.UpstreamResponseHeader,
	} {
		if d < 0 {
			add("timeouts.%s must not be negative", name)
		}
	}

	if len(c.Rules) == 0 {
		add("at least one rule is required")
	}
	seen := map[string]bool{}
	for i := range c.Rules {
		r := &c.Rules[i]
		where := fmt.Sprintf("rules[%d] (%s)", i, r.Name)
		if !ruleNameRE.MatchString(r.Name) {
			add("rules[%d]: name %q must be lower case letters, digits, - or _", i, r.Name)
		} else if seen[r.Name] {
			add("%s: name is used twice", where)
		}
		seen[r.Name] = true
		errs = append(errs, r.validate(where)...)
		if c.Store == StoreRedis && r.Algorithm == SlidingWindow {
			add("%s: store redis supports token_bucket only", where)
		}
	}
	return errors.Join(errs...)
}

func (r *Rule) validate(where string) []error {
	var errs []error
	add := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(where+": "+format, args...))
	}

	for i, m := range r.Match.Methods {
		r.Match.Methods[i] = strings.ToUpper(m)
		if !methodRE.MatchString(r.Match.Methods[i]) {
			add("method %q is not valid", m)
		}
	}
	for _, p := range r.Match.Paths {
		body := strings.TrimSuffix(p, "*")
		if !strings.HasPrefix(p, "/") || strings.Contains(body, "*") {
			add("path %q must start with / and may only end in *", p)
		}
	}

	if r.Exempt {
		if r.Key != "" || r.Algorithm != "" || r.Limit != 0 || r.Per != 0 || r.Burst != 0 {
			add("an exempt rule takes no key, algorithm, limit, per or burst")
		}
		return errs
	}

	switch {
	case r.Key == "ip":
	case strings.HasPrefix(r.Key, HeaderKeyPrefix) && headerRE.MatchString(strings.TrimPrefix(r.Key, HeaderKeyPrefix)):
	default:
		add(`key must be "ip" or "header:Name", got %q`, r.Key)
	}
	if r.Limit <= 0 {
		add("limit must be positive")
	}
	if r.Per <= 0 {
		add("per must be a positive duration such as 1m")
	}
	switch r.Algorithm {
	case TokenBucket:
		if r.Burst <= 0 {
			add("token_bucket needs a positive burst")
		}
	case SlidingWindow:
		if r.Burst != 0 {
			add("sliding_window does not use burst")
		}
	default:
		add("algorithm must be token_bucket or sliding_window, got %q", r.Algorithm)
	}
	return errs
}
