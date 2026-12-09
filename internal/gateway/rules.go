// File: internal/gateway/rules.go
// Author: Asifur Rahman
// Purpose: Builds rules from config, each with its own limiter, and finds the first rule a request matches.

package gateway

import (
	"fmt"
	"path"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/asifrahman2003/floodGate/internal/clock"
	"github.com/asifrahman2003/floodGate/internal/config"
	"github.com/asifrahman2003/floodGate/internal/limiter"
	"github.com/asifrahman2003/floodGate/internal/store"
)

// rule is a config.Rule made ready to use.
type rule struct {
	name      string
	methods   map[string]bool // nil means any method
	exact     map[string]bool
	prefixes  []string
	anyPath   bool
	exempt    bool
	keyHeader string // empty means key by client IP
	limiter   limiter.Limiter
}

// keyedLimiter is what the gateway needs from a limiter beyond Allow.
type keyedLimiter interface {
	limiter.Limiter
	limiter.Cleaner
	Len() int
}

func buildRules(cfg *config.Config, clk clock.Clock, rdb *redis.Client) ([]*rule, error) {
	rules := make([]*rule, 0, len(cfg.Rules))
	for _, rc := range cfg.Rules {
		r := &rule{name: rc.Name, exempt: rc.Exempt, exact: map[string]bool{}}
		if len(rc.Match.Methods) > 0 {
			r.methods = map[string]bool{}
			for _, m := range rc.Match.Methods {
				r.methods[m] = true
			}
		}
		r.anyPath = len(rc.Match.Paths) == 0
		for _, p := range rc.Match.Paths {
			if prefix, ok := strings.CutSuffix(p, "*"); ok {
				r.prefixes = append(r.prefixes, prefix)
			} else {
				r.exact[cleanPath(p)] = true
			}
		}
		if !rc.Exempt {
			r.keyHeader, _ = strings.CutPrefix(rc.Key, config.HeaderKeyPrefix)
			if rc.Key == "ip" {
				r.keyHeader = ""
			}
			l, err := newLimiter(rc, cfg, clk, rdb)
			if err != nil {
				return nil, fmt.Errorf("rule %s: %w", rc.Name, err)
			}
			r.limiter = l
		}
		rules = append(rules, r)
	}
	return rules, nil
}

// newLimiter gives each rule its own limiter, so the same caller has
// separate counts per rule and keys never collide across rules. In Redis
// mode the rule name goes in the key prefix for the same reason.
func newLimiter(rc config.Rule, cfg *config.Config, clk clock.Clock, rdb *redis.Client) (limiter.Limiter, error) {
	if cfg.Store == config.StoreRedis {
		if rc.Algorithm != config.TokenBucket {
			return nil, fmt.Errorf("store redis supports token_bucket only")
		}
		return limiter.NewRedisTokenBucket(
			limiter.TokenBucketConfig{Rate: rc.Limit, Period: rc.Per, Burst: rc.Burst},
			limiter.RedisOptions{Client: rdb, Prefix: cfg.Redis.KeyPrefix + rc.Name + ":", Timeout: cfg.Redis.Timeout},
		)
	}
	opts := store.Options{Kind: cfg.Store}
	switch rc.Algorithm {
	case config.TokenBucket:
		return limiter.NewTokenBucket(limiter.TokenBucketConfig{Rate: rc.Limit, Period: rc.Per, Burst: rc.Burst, Store: opts}, clk)
	case config.SlidingWindow:
		return limiter.NewSlidingWindow(limiter.SlidingWindowConfig{Limit: rc.Limit, Window: rc.Per, Store: opts}, clk)
	default:
		return nil, fmt.Errorf("unknown algorithm %q", rc.Algorithm)
	}
}

func (r *rule) matches(method, cleanPath string) bool {
	if r.methods != nil && !r.methods[method] {
		return false
	}
	if r.anyPath || r.exact[cleanPath] {
		return true
	}
	for _, p := range r.prefixes {
		if strings.HasPrefix(cleanPath, p) {
			return true
		}
	}
	return false
}

func matchRule(rules []*rule, method, cleanPath string) *rule {
	for _, r := range rules {
		if r.matches(method, cleanPath) {
			return r
		}
	}
	return nil
}

// cleanPath normalizes a path before matching, so "//agent/chat",
// "/agent/./chat", "/x/../agent/chat" and "/agent/chat/" all meet the
// /agent/chat rule. Erring toward a match is the safe side for a limiter:
// the worst case is limiting a path the upstream would have answered with a
// 404 anyway. The request is forwarded with its original path.
func cleanPath(p string) string {
	return path.Clean("/" + p)
}
