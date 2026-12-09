# floodGate

A rate-limiting reverse proxy in Go. It sits in front of an API, works out
who each caller is, and turns away callers who go too fast with a `429` before
the API ever sees the request. Limits use a token bucket or a sliding-window
counter, kept in memory or shared by several instances through Redis.

It runs in production in front of
[PropSight](https://github.com/asifrahman2003/PropSight), a housing analytics
app, on a single free Render container.

```mermaid
flowchart LR
  C[Caller] --> IP[Who is it?<br/>client IP or header]
  subgraph floodGate
    IP --> R[First matching rule]
    R -->|exempt| P[Reverse proxy]
    R --> L{Limiter.Allow}
    L -->|allowed| P
    L -->|over the limit| T[429 + Retry-After]
    L --- S[(memory: sharded map<br/>or Redis + Lua)]
  end
  P --> U[Upstream API]
```

- **Two algorithms:** token bucket (bursts up to a size, then a steady rate)
  and sliding-window counter.
- **Two places to keep counts:** in memory (one instance, fastest), or in
  Redis, where each check is one atomic Lua script and every instance shares
  the limit.
- **Safe client identity:** a proxy header such as `CF-Connecting-IP` is
  trusted only from listed proxy ranges, `X-Forwarded-For` never is, and IPv6
  callers are grouped by /64.
- **A transparent proxy:** requests go upstream as they arrived, responses
  stream back as they are written (server-sent events included), and bodies
  pass through untouched.
- **Operable:** Prometheus metrics, `/healthz`, graceful shutdown on SIGTERM,
  and a strict config that rejects typos.

## Contents

- [Quick start](#quick-start)
- [Configuration](#configuration)
- [How the algorithms work](#how-the-algorithms-work)
- [Design decisions and trade-offs](#design-decisions-and-trade-offs)
- [Benchmarks](#benchmarks)
- [In front of PropSight](#in-front-of-propsight)
- [Tests](#tests)
- [Project layout](#project-layout)

## Quick start

Needs Go 1.27 or later.

```sh
make build
./bin/floodgate -config config/example.yaml -listen :8080 -check   # validate
./bin/floodgate -config config/example.yaml -listen :8080          # run
```

`config/example.yaml` forwards to `http://127.0.0.1:8000`. The gateway answers
`/healthz` itself, serves Prometheus metrics at `/metrics`, and matches
everything else against its rules.

## Configuration

[config/example.yaml](config/example.yaml) is the annotated config PropSight
runs in production. The parts:

```yaml
listen: ":${PORT}"                 # ${VAR} is expanded in listen, upstream and CORS origins
upstream: "http://127.0.0.1:8000"
store: sharded                     # global | sharded | syncmap | redis
on_limiter_error: allow            # if a limit can't be checked: allow (fail open) or deny (503)

client_ip:
  trusted_header: CF-Connecting-IP # read only from the ranges below
  trusted_proxies: ["0.0.0.0/0", "::/0"]
  ipv6_prefix: 64

rules:                             # the first match wins
  - name: health
    match: { paths: [/health] }
    exempt: true
  - name: ai-chat
    match: { methods: [POST], paths: [/agent/chat] }
    key: ip                        # or header:X-Api-Key
    algorithm: token_bucket
    limit: 5                       # 5 per minute...
    per: 1m
    burst: 2                       # ...at most 2 at once
  - name: default
    algorithm: token_bucket
    limit: 300
    per: 1m
    burst: 60
```

- **Rules** match by method and path: exact, or a prefix ending in `*`. Paths
  are cleaned before matching, so `//agent/./chat/` meets the `/agent/chat`
  rule. A rule keys callers by IP or by a header (falling back to IP when the
  header is missing), and each rule has its own counts.
- **Responses.** Over the limit: `429`, `Retry-After`, and a JSON body
  (`{"error": "...", "retryAfterSeconds": N}`). Every response on a limited
  route also carries `RateLimit-Limit`, `RateLimit-Remaining` and
  `RateLimit-Reset`. For origins listed under `cors.allowed_origins`, the
  gateway's own responses carry CORS headers, so a browser app can read a 429.
- **Metrics** (`floodgate_requests_total{rule,outcome}`, limiter latency,
  request latency, client-IP fallbacks, limiter and upstream errors, keys
  held) need a bearer token when `metrics.token_env` names the variable that
  holds it, and are off while that variable is empty. Without `token_env`
  (local development) they answer loopback connections that carry no
  forwarding headers. Loopback alone is not enough: behind a proxy on the
  same machine, as on Render, every visitor arrives over loopback. That
  is how `/metrics` was briefly public in production.
- **Redis mode:** `store: redis` with `redis.url_env` naming the variable that
  holds the Redis URL (it may contain a password, so it never goes in the
  file), and `redis.timeout` (50ms by default).

The config is strict: unknown keys, an unset `${PORT}`, a trusted header
without trusted ranges, or a sliding-window rule in Redis mode are all
errors, and every error is reported at once.

## How the algorithms work

### Token bucket

Each caller has a bucket that holds at most `burst` tokens and gains `limit`
tokens every `per`. A request takes one token, or is refused if there is none.
"5 per minute, burst 2" allows 2 requests at once, then one every 12 seconds.
In any span of length `t`, a caller can get at most `burst + limit × t / per`
requests through.

Token counts are integers, not floats: one token is worth `per` (in
nanoseconds) units, and every nanosecond adds `limit` units. Refills are
exact, so a test can require exactly 902 requests to pass over 300 seconds at
3 per second, and a long-idle caller's refill is capped before it can
overflow.

### Sliding-window counter

Time is cut into fixed windows of length `per`. Each caller keeps two counts,
this window's and the previous one's, and a request is allowed if

```
previous × (time left in this window / per) + current + 1  ≤  limit
```

That estimates a true sliding window while storing two numbers instead of a
timestamp per request. The cost is precision: the estimate assumes the
previous window's requests were spread evenly. Each fixed window still allows
at most `limit`, but any span of length `per` can allow up to `2 × limit − 1`.
A test pins down the worst case exactly: with a limit of 10 a minute, 10
requests in the last nanosecond of one window and 9 more by second 54 of the
next make 19 in under a minute.

### Why these two, and not the others

| Algorithm | Memory per caller | Bursts at a window edge |
| --- | --- | --- |
| Fixed window | 1 counter | up to 2 × limit in a moment |
| Sliding log | 1 timestamp per request | none (exact) |
| Sliding-window counter | 2 counters | up to 2 × limit − 1 in one window, usually far less |
| Token bucket | 1 level + 1 time | at most burst, by design |

The token bucket is the default: its burst is an explicit setting rather than
an artifact of where window edges fall. The sliding-window counter is there
for limits people think of as "N per minute".

## Design decisions and trade-offs

**Sharded store.** Every request reads and writes its caller's state, so each
update is locked. One global lock makes every core queue for one mutex; the
sharded store hashes keys to 64 shards, each with its own lock and padded to
its own cache line. The global store is the same code with one shard, so the
benchmark compares the number of locks and nothing else. See
[Benchmarks](#benchmarks) for when `sync.Map` is better.

**Lossless eviction.** Idle callers are removed in the background, so memory
stays bounded. A caller is removed only once its state is back where it
started (a full bucket, or two empty windows), so removing it never changes a
decision. A test runs two limiters on the same traffic, one evicting and one
not, and requires identical decisions.

**Redis as one atomic step.** Redis runs one script at a time, so the Lua
script that reads a bucket, refills it, takes a token and writes it back
cannot be interleaved with another instance. Details that matter:

- The time comes from Redis (`TIME`), so instances with skewed clocks cannot
  hand out extra tokens.
- Lua numbers are 64-bit floats, exact only to 2^53. Today's time in
  nanoseconds is past that, so the script counts in microseconds (exact until
  about 2255), and config validation rejects limits that would not fit.
- Redis turns a bare Lua number into a string with 14 significant digits,
  which would round a microsecond timestamp, so the script formats numbers
  itself.
- Keys expire at an absolute time (`PEXPIREAT`) once the bucket would be full.
  An earlier version used a relative `PEXPIRE`; a test with a clock that jumps
  back caught that buckets could then expire while still empty.
- A test runs the Redis and in-memory buckets on the same random traffic and
  requires identical decisions.

**Fail open, and what it hides.** If Redis is down or slower than its timeout
(50ms, no retries), `on_limiter_error` decides: `allow` keeps the API up but
stops limiting, `deny` keeps limiting but takes the API down. floodGate
defaults to `allow`, and counts every such request in
`floodgate_limiter_errors_total`. That counter matters: fail open makes an
overloaded limiter look like a permissive one. A pilot load test reported 0%
failures while the gateway had waved through 2,530 requests unchecked, and a
CI test once "allowed" 113 requests against a limit of 25 for the same reason.
Both now count limiter errors as failures.

**Client identity.** `X-Forwarded-For` is never trusted: anyone can send it,
and choosing the right entry depends on knowing every proxy hop. A single
header that the edge proxy overwrites, such as Cloudflare's
`CF-Connecting-IP`, is read only when the connection comes from a listed
range; otherwise the connection's own address is used. IPv6 callers are keyed
by /64, since one home or server usually holds a whole /64 and could
otherwise rotate addresses.

**A transparent proxy.** The request goes upstream with its original `Host`
and its `X-Forwarded-*` headers exactly as received. A standard proxy appends
its own hop to `X-Forwarded-For`; PropSight reads the client from the last
entry of that header, so appending would have made every visitor look like
Render's proxy. Bodies, gzip included, pass through untouched, and responses
are flushed as they are written, so streamed AI answers arrive word by word.
The server has a header timeout but no write timeout, which would cut long
streams off.

**Graceful shutdown.** On SIGTERM the gateway stops accepting connections and
gives in-flight requests up to 25 seconds (Render allows 30) before closing
what is left.

## Benchmarks

Measured numbers only, each with its method. Nothing here is estimated.

### In-memory stores and lock contention

![Throughput against cores for the three stores](bench/results/m2-stores.svg)

Apple M5 (4 performance and 6 efficiency cores), Go 1.27.4, median of 10
runs per point. Full table: [m2-stores.md](bench/results/m2-stores.md).
Method and caveats: [m2-stores-method.md](bench/results/m2-stores-method.md).
Raw output: [m2-stores.txt](bench/results/m2-stores.txt). These measure the
limiter alone, without HTTP.

**Why the sharded store scales.** With one lock, every core queues for the
same mutex, and the cache line holding it bounces between cores. Adding cores
makes the global store slower: 16.6 million requests/sec on 1 core, 5.0 on 10.
With 64 shards, two requests rarely need the same lock, so throughput rose
2.4× from 1 to 4 cores. Past 4 cores it levels off at about 37 million/sec.
On this machine the extra goroutines run on slower efficiency cores, so the
data can't say how much of the flattening is the hardware and how much is the
store. At 8 cores the sharded store is 6.6× the global lock.

Sharding costs a little when there is no contention: hashing the key made it
12% slower than the global lock on 1 core.

**One hot key is a different problem.** When every request is for one key,
every store needs the same lock, and all three drop from about 25 million/sec
on 1 core to between 6 and 10 million/sec on 2 or more (sync.Map's runs
varied widely here). Sharding spreads keys, not requests for a single key. A
fix would need a different design, such as packing the state into one word
and updating it with compare-and-swap.

**When sync.Map fits and when it doesn't.** Since Go 1.24, `sync.Map` is a
concurrent hash trie, and the results were mixed:

- *Many new keys (a good fit).* When every request is from a new caller, like
  a flood of spoofed IPs, `sync.Map` was 2.0× the sharded store at 10 cores.
  The sharded store's per-shard maps grow and rehash while holding the
  shard's lock (the likely cause; not measured separately).
- *Known keys (slightly worse).* With 100,000 existing keys, it ran at 80 to
  91% of the sharded store's throughput from 4 cores up.
- *Little contention (worse).* On 1 core it was the slowest store: 60% of the
  global lock's throughput on known keys.
- *Other costs.* 3 allocations per new key against 1 for the sharded store,
  type assertions on every lookup, and no cheap count of keys (`Len` walks
  the whole map).

floodGate defaults to the sharded store. In front of a real API most traffic
comes from callers seen moments before, which is the known-keys case. The
sync.Map store is one option away for a deployment that expects a flood of
new keys.

### Load tests through the gateway

**Pending.** The harness is ready (`make bench-load`, about 30 minutes): k6
at fixed request rates, so slow responses cannot hide by slowing the load
down; overhead against calling the upstream directly; the highest rate that
holds p99 under 10 ms with at most 0.1% failed, unsent or unchecked requests;
a million distinct callers; and Redis mode. Results will appear here with
their method once they have been run on a quiet machine.

## In front of PropSight

PropSight's API runs on Render's free plan, one container per service, so
floodGate and gunicorn share a container: floodGate takes the public port,
gunicorn listens on `127.0.0.1:8000`, and a start script runs both and stops
them in the right order. PropSight's own limits (failed sign-ins, sign-ups,
daily AI quotas) stay as a second layer: floodGate stops bursts and floods,
PropSight counts daily usage.

It is live at `propsight-api.onrender.com`, checked with
[a script](deploy/propsight/verify.sh): `/health` is never limited, pages
carry RateLimit headers, a burst on the AI chat gets a `429` with
`Retry-After`, and a forged `CF-Connecting-IP` never decides who a caller is
(Cloudflare, in front of Render, refuses any request that sets it).
[deploy/propsight](deploy/propsight/README.md) has the files, the deploy
steps and how to roll back.

To try it in front of a local PropSight instead: Vite's dev server sends
`/api` to port 5050, so floodGate takes that port and Flask moves to 5052.

```sh
# in PropSight
PROPSIGHT_PORT=5052 PROPSIGHT_DEBUG=1 backend/.venv/bin/python backend/app.py
# in floodGate
make run            # uses config/propsight-dev.yaml
# in PropSight, another terminal
npm run dev         # then open http://localhost:5173
```

## Tests

```sh
make test     # every test, with the race detector (Redis tests need Docker; they skip without it)
make cover    # the same, with coverage
make lint     # go vet and golangci-lint, as CI runs them
make bench    # the benchmarks (about 40 minutes)
```

Time-dependent tests use a fake clock instead of sleeping. Beyond the usual
cases, the tests check properties: no span of any length allows more than an
algorithm's bound under random traffic; 1,000 goroutines on one key get
exactly the limit; waiting exactly `Retry-After` is always enough; eviction
never changes a decision; three gateways on one Redis allow exactly the
shared limit; killing or freezing Redis fails within the timeout and
recovers; a forged client-IP header from an untrusted peer counts as one
caller; and a server-sent event stream arrives event by event through the
proxy.

To check that the tests catch real bugs, 35 deliberate bugs were
injected one at a time (a missing lock, an off-by-one, a forgotten header,
trusting a forged IP, rounding a wait down). Every one is now caught; the
few that first slipped through each led to a stronger test.

## Project layout

```
cmd/floodgate/        entry point: config, server, shutdown
internal/clock/       real and fake clocks
internal/limiter/     token bucket, sliding window, Redis token bucket, cleanup
internal/store/       in-memory stores: global lock, sharded, sync.Map
internal/gateway/     proxy, rule matching, client IP, metrics endpoint, server
internal/config/      YAML loading and validation
internal/metrics/     Prometheus metrics
internal/testredis/   throwaway Redis in Docker, for tests
config/               example configs (production and local PropSight)
bench/                store benchmarks, load tests (k6), results
deploy/propsight/     how floodGate runs in front of PropSight
```
