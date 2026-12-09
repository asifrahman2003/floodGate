// File: internal/limiter/redis_bucket.go
// Author: Asifur Rahman
// Purpose: Token bucket kept in Redis and updated by one Lua script, so several gateways share one limit.

package limiter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// maxExact is the largest integer a Lua number (a float64) holds exactly.
// Every value the script computes must stay at or below it.
const maxExact = 1 << 53

// tokenBucketScript checks and updates one bucket as a single atomic step.
// Redis runs one script at a time, so no other gateway can read the bucket
// between this script's read and its write.
//
// It counts like the in-memory TokenBucket, but in microseconds: one token
// is worth Period microseconds of units, and each microsecond adds Rate
// units. Lua numbers are float64, exact only up to 2^53; the current time in
// nanoseconds is past that, in microseconds it is not (until about 2255).
//
// KEYS[1]: the bucket. ARGV: rate, unit, capacity, fill time (microseconds
// to refill an empty bucket).
// Returns {allowed (1 or 0), level after this request}.
const tokenBucketScript = `
local t = redis.call('TIME')
-- The time comes from Redis itself, so every gateway uses the same clock
-- and no instance's clock skew can hand out extra tokens.
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local rate = tonumber(ARGV[1])
local unit = tonumber(ARGV[2])
local cap = tonumber(ARGV[3])
local fill = tonumber(ARGV[4]) -- only for the expiry below

local s = redis.call('HMGET', KEYS[1], 'l', 't')
local level, last = tonumber(s[1]), tonumber(s[2])
if level == nil or last == nil then
  level, last = cap, now
end

local elapsed = now - last
if elapsed > 0 then
  -- For a long-idle key elapsed * rate can pass 2^53. Unlike Go's int64 it
  -- cannot wrap negative; it only loses precision, and min() discards it.
  level = math.min(cap, level + elapsed * rate)
  last = now
end
-- If Redis's clock went backwards, last stays put, so time already paid
-- out is not paid out again.

local allowed = 0
if level >= unit then
  level = level - unit
  allowed = 1
end

-- Format explicitly: Redis turns a bare Lua number into a string with 14
-- significant digits, which would round a microsecond timestamp.
redis.call('HSET', KEYS[1], 'l', string.format('%.0f', level), 't', string.format('%.0f', last))
-- An idle bucket is full again fill microseconds after last, so expiring it
-- then loses nothing: it comes back as a full bucket either way. This is an
-- absolute time, not PEXPIRE's "from now": if Redis's clock went back, "now
-- plus fill" would come too early once the clock caught up, and a bucket
-- still being paid back would vanish. last never moves back, so this cannot.
redis.call('PEXPIREAT', KEYS[1], string.format('%.0f', math.ceil((last + fill) / 1000)))
return {allowed, level}
`

var tokenBucketLua = redis.NewScript(tokenBucketScript)

// RedisOptions connect a limiter to Redis.
type RedisOptions struct {
	// Client runs the script. *redis.Client satisfies it.
	Client redis.Scripter
	// Prefix starts every key this limiter writes, such as
	// "floodgate:ai-chat:", so rules and other apps never collide.
	Prefix string
	// Timeout bounds each check. A slow Redis must not stall every
	// request; past this the check fails and on_limiter_error decides.
	Timeout time.Duration
}

// RedisTokenBucket is a TokenBucket whose state lives in Redis, shared by
// every gateway that uses the same Redis and prefix.
type RedisTokenBucket struct {
	opts     RedisOptions
	rate     int64 // units added per microsecond
	unit     int64 // units in one token: Period in microseconds
	capacity int64
	fill     int64 // microseconds for an empty bucket to fill
	burst    int
}

// NewRedisTokenBucket returns a Redis-backed token bucket, or an error
// wrapping ErrInvalidConfig.
func NewRedisTokenBucket(cfg TokenBucketConfig, opts RedisOptions) (*RedisTokenBucket, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if opts.Client == nil {
		return nil, fmt.Errorf("%w: redis token bucket needs a client", ErrInvalidConfig)
	}
	if opts.Timeout <= 0 {
		return nil, fmt.Errorf("%w: redis token bucket needs a positive timeout", ErrInvalidConfig)
	}
	if cfg.Period%time.Microsecond != 0 {
		return nil, fmt.Errorf("%w: redis token bucket period must be whole microseconds, got %v", ErrInvalidConfig, cfg.Period)
	}
	unit := cfg.Period.Microseconds()
	rate := int64(cfg.Rate)
	// The script's largest value is just under capacity + rate.
	if int64(cfg.Burst) > (maxExact-rate)/unit {
		return nil, fmt.Errorf("%w: burst %d with period %v is too large for Redis mode (Lua numbers are exact only up to 2^53)", ErrInvalidConfig, cfg.Burst, cfg.Period)
	}
	capacity := int64(cfg.Burst) * unit
	fill := ceilDiv(capacity, rate)
	return &RedisTokenBucket{
		opts:     opts,
		rate:     rate,
		unit:     unit,
		capacity: capacity,
		fill:     fill,
		burst:    cfg.Burst,
	}, nil
}

// Allow spends one token from key's bucket in Redis. It returns an error if
// Redis cannot be reached in time; the gateway then applies
// on_limiter_error.
func (rb *RedisTokenBucket) Allow(ctx context.Context, key string) (Decision, error) {
	ctx, cancel := context.WithTimeout(ctx, rb.opts.Timeout)
	defer cancel()

	res, err := tokenBucketLua.Run(ctx, rb.opts.Client, []string{rb.redisKey(key)},
		rb.rate, rb.unit, rb.capacity, rb.fill).Int64Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("redis token bucket: %w", err)
	}
	if len(res) != 2 {
		return Decision{}, fmt.Errorf("redis token bucket: script returned %d values, want 2", len(res))
	}
	level := res[1]

	d := Decision{Allowed: res[0] == 1, Limit: rb.burst}
	if !d.Allowed {
		d.RetryAfter = time.Duration(ceilDiv(rb.unit-level, rb.rate)) * time.Microsecond
	}
	d.Remaining = int(level / rb.unit)
	d.ResetAfter = time.Duration(ceilDiv(rb.capacity-level, rb.rate)) * time.Microsecond
	return d, nil
}

// redisKey prefixes key, hashing it if it is long. Keys can come from a
// request header, and a client should not be able to make Redis store
// kilobyte-long keys.
func (rb *RedisTokenBucket) redisKey(key string) string {
	if len(key) > 128 {
		sum := sha256.Sum256([]byte(key))
		key = "sha256:" + hex.EncodeToString(sum[:])
	}
	return rb.opts.Prefix + key
}
