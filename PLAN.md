# floodGate: project plan

A rate-limiting reverse proxy in Go. It sits in front of an API, counts requests per
caller, and turns away callers who go too fast, with limits kept in memory or shared
across instances through Redis. It is load-tested with published, reproducible
numbers, and deployed in front of PropSight's API.

Progress checklist (tick tasks there as they're done):
https://claude.ai/artifact/43bDA1fbfz6aeT4KfsJf6v

---

## 1. Why this project exists

A resume review found that Asif's projects show full-stack and AI work, but not:

- **Go (or Java)**
- **Concurrency**
- **Measured performance at scale** ("handles N requests/sec at p99 under X ms")

floodGate covers all three in one focused project, and it has a real user:
PropSight, Asif's housing analytics app (github.com/asifrahman2003/PropSight,
live at https://prop-sight-amber.vercel.app).

**The project succeeds when** the README shows correct algorithms backed by tests,
a concurrency story backed by benchmarks and a graph, load-test numbers with a
stated method, and the gateway running in front of PropSight in production.

## 2. Decisions already made

These were settled while planning. Don't reopen them without a strong reason.

1. **Its own repo** (this one). PropSight's code stays unchanged; only its
   deployment changes in M6.
2. **Two algorithms only:** token bucket and sliding window (counter-based).
   No fixed window or sliding log, beyond mentioning them in the README trade-offs.
3. **Two storage modes:** in memory (one instance, fastest) and Redis (several
   instances share one set of counts).
4. **In front of PropSight, memory mode, one container.** Render's free tier
   runs one Docker container. The gateway takes the public port and proxies to
   gunicorn on localhost. That means no second service to sleep and no extra
   cold start. Redis mode is shown in the benchmarks, not in production.
5. **PropSight's daily AI quotas stay in its database.** They count usage per
   day; floodGate limits request rate (bursts and floods). Flask's own checks
   stay as the second layer.
6. **Only measured numbers**, with hardware, Go version and method stated next
   to them. Never estimate a benchmark figure anywhere: README, resume or chat.
7. **No paid infrastructure without asking.** A one-hour cloud machine for a
   clean benchmark (about $1) is optional and needs Asif's yes first.
8. **Out of scope:** Kubernetes, gRPC, a web dashboard, a fourth algorithm,
   auth or API keys. Each adds time without strengthening the story.

## 3. How it fits with PropSight

Today:

```
Browser → (Cloudflare, Render) → PropSight API: gunicorn + Flask → Neon Postgres
```

After M6:

```
Browser → (Cloudflare, Render) → floodGate :$PORT → gunicorn 127.0.0.1:8000 → Neon
                                     │
                                     └─ over the limit → 429 + Retry-After (Flask never sees it)
```

Facts about PropSight that the integration must respect:

- **Client IP:** Render sits behind Cloudflare. PropSight reads the visitor's IP
  from `CF-Connecting-IP` when `PROPSIGHT_TRUST_PROXY=1`. floodGate must key on
  that same header, trust it only from the configured proxy setup, and pass it
  through unchanged so Flask still sees the real IP.
- **Streaming:** `POST /agent/chat` streams the AI analyst's answer as
  server-sent events (`text/event-stream`). The proxy must flush each event
  immediately, not buffer the response. Go's `httputil.ReverseProxy` flushes
  event streams on its own; set `FlushInterval: -1` anyway, and test it.
- **Health checks:** Render checks `GET /health`, and an UptimeRobot monitor
  pings it every 5 minutes to keep the free instance awake. `/health` must
  never be rate-limited.
- **Gzip:** Flask gzips JSON responses. The proxy passes bodies through
  untouched; it doesn't decompress or recompress.
- **Current Render start command** (`render.yaml` in PropSight):
  `gunicorn app:app --bind 0.0.0.0:$PORT --worker-class gthread --workers 1 --threads 4 --timeout 60`.
  In M6, gunicorn binds to `127.0.0.1:8000` instead and floodGate takes `$PORT`.
- **Limits PropSight already has** (in-process, in Flask, keep them):
  5 failed sign-ins per email per 15 minutes; 20 failed sign-ins per IP per 15
  minutes; 10 sign-ups per IP per hour; AI questions: 3 a day per guest, 20 per
  account, 30 for all guests, 50 for everyone.

Starting rules for PropSight (tune them using the gateway's own metrics):

| Rule | Match | Key | Limit |
| --- | --- | --- | --- |
| health | `/health` | none | never limited |
| ai-chat | `POST /agent/chat` | client IP | 5 per minute, burst 2 |
| auth | `/auth/login`, `/auth/register` | client IP | 10 per minute, burst 5 |
| default | everything else | client IP | 300 per minute, burst 60 (the home page fires about 6 requests at once) |

## 4. Architecture

```
            ┌──────────────────────────── floodGate ────────────────────────────┐
request ──▶ │ client IP ─▶ match rule ─▶ Limiter.Allow(key) ─▶ allowed? ─▶ proxy │ ──▶ upstream
            │                                   │                  │            │
            │                                 Store            429 + headers    │
            │                       memory (sharded) or Redis (Lua)             │
            │   /metrics (Prometheus)   /healthz   graceful shutdown            │
            └─────────────────────────────────────────────────────────────────────┘
```

Suggested layout:

```
cmd/floodgate/main.go         entry point: load config, start server, shut down cleanly
internal/clock/               Clock interface, real clock, fake clock for tests
internal/limiter/             Limiter interface, Decision, token bucket, sliding window
internal/store/               memory stores (global lock, sharded, sync.Map) and Redis + Lua
internal/gateway/             reverse proxy, rule matching, client IP, response headers
internal/config/              YAML config loading and validation
internal/metrics/             Prometheus counters and histograms
config/example.yaml           annotated example config (PropSight's rules)
bench/upstream/               tiny fast upstream server for load tests
bench/k6/                     k6 scenario scripts
bench/results/                raw results (JSON) and graphs (PNG/SVG) from each run
deploy/propsight/             Dockerfile and entrypoint for the PropSight container
.github/workflows/ci.yml      vet, lint, test -race
Makefile                      test, bench, run, lint targets
```

Core types (a starting point, not a contract):

```go
type Decision struct {
    Allowed    bool
    Limit      int           // requests allowed per window, or the bucket size
    Remaining  int
    ResetAfter time.Duration // until the window resets or the bucket refills
    RetryAfter time.Duration // zero when allowed
}

type Limiter interface {
    Allow(ctx context.Context, key string) (Decision, error)
}
```

Limiters take a `clock.Clock`, so tests control time instead of sleeping.

Dependencies: keep them few and well known. The likely set is
`github.com/redis/go-redis/v9`, `github.com/prometheus/client_golang`,
`gopkg.in/yaml.v3`, and `github.com/alicebob/miniredis/v2` or a Redis container
for tests. Everything else comes from the standard library.

## 5. Milestones

About 3 to 4 weeks part-time. Each milestone ends with its acceptance checks
passing and a commit.

### M0 · Setup (half a day)
- Install Go (`brew install go`, latest stable). Docker is already installed.
- `go mod init github.com/asifrahman2003/floodGate`
- CI: `go vet ./...`, `golangci-lint run`, `go test -race ./...`
- Makefile with `test`, `lint`, `run`, `bench` targets.

**Done when:** CI passes on an empty `main.go` that prints a version.

### M1 · Algorithms (3–4 days)
- `Decision` and `Limiter` interface; real and fake clock.
- Token bucket (rate and burst).
- Sliding window counter (current and previous window, weighted).
- Tests:
  - no window ever allows more than the limit, including bursts at a window edge;
  - a 1,000-goroutine test on one key gives the exact allow count;
  - refill and reset times are right;
  - everything passes under `go test -race`.

**Done when:** both algorithms pass the tests above with a fake clock, at 85%+
coverage of `internal/limiter`.

### M2 · In-memory store and concurrency (3–4 days)
This is the best interview material, so measure it carefully.
- Three stores: one global `sync.Mutex`, a sharded map (a lock per shard, keys
  hashed to shards), and `sync.Map`.
- A background cleanup that evicts idle keys, so memory stays bounded.
- `go test -bench` at `-cpu 1,2,4,8`, many keys and one hot key.
- A graph of throughput against CPU count, one line per store.

**Done when:** the graph and a table are in `bench/results/`, and the README says
why the sharded store scales and when `sync.Map` is or isn't a good fit.

### M3 · HTTP gateway (3–4 days)
- Reverse proxy on `httputil.ReverseProxy` with `FlushInterval: -1`.
- YAML rules: method and path match, key (client IP or a header), algorithm,
  limit and burst. The first matching rule wins, and a rule can exempt.
- Responses: `429` with `Retry-After` when limited; `RateLimit-Limit`,
  `RateLimit-Remaining`, `RateLimit-Reset` on every limited route.
- Client IP: from a configured trusted header (`CF-Connecting-IP`) only when
  configured, otherwise the connection's address. Never trust
  `X-Forwarded-For` blindly.
- Server timeouts (read header, idle), graceful shutdown on SIGTERM (finish
  in-flight requests), `/healthz`, Prometheus `/metrics`.
- Tests: rule matching, headers, IP spoofing attempts, and that an SSE upstream
  streams event by event through the proxy.

**Done when:** it runs in front of a local PropSight (`npm run dev:api` on
:5050) and the site works through it, Ask PropSight streaming included.

### M4 · Redis mode (3–4 days)
- Token bucket as a Lua script (`EVALSHA`), so each check is one atomic step.
- Time comes from Redis (`TIME`), not each instance's clock, so instances
  can't disagree.
- Configurable Redis-down behaviour: `fail_open` (allow, log, count it) or
  `fail_closed` (429). Add a short timeout on every Redis call.
- Tests against a real Redis in Docker, including killing Redis mid-run.
- Two or three gateway instances share one limit, proven by a test that the
  total allowed equals the limit.

**Done when:** the multi-instance test passes, and the fail-open and fail-closed
behaviours are tested.

### M5 · Load testing (4–5 days)
This milestone produces the resume numbers.
- `bench/upstream`: a minimal Go server that returns a small body instantly,
  so the test measures floodGate, not the upstream.
- k6 with an open model (`constant-arrival-rate`), which avoids coordinated
  omission (a closed loop hides latency spikes).
- Scenarios:
  1. **Overhead:** p50, p95 and p99 latency through the gateway compared with
     the upstream directly, at a fixed rate.
  2. **Throughput ceiling:** raise the rate until p99 passes its target or
     errors pass 0.1%. Report the highest rate that held.
  3. **Many callers:** a million distinct keys, measuring memory and latency.
  4. **Redis mode:** scenarios 1 and 2 with shared limits, to show the cost of
     sharing.
- Method, recorded with every result: machine and CPU, core counts given to the
  gateway and to k6, Go version, `GOMAXPROCS`, test length, warm-up, number of
  runs (at least 3; report the median).
- On a Mac the gateway and k6 share the CPU. Say so. An optional clean run on a
  cloud machine needs Asif's yes first.
- `make bench` reruns everything and writes `bench/results/`.

**Done when:** the README has a results table and graphs, with the method,
reproducible with one command.

### M6 · In front of PropSight (2–3 days)
- `deploy/propsight/Dockerfile`: a multi-stage build that compiles floodGate,
  then a Python image with PropSight's backend and the floodGate binary. An
  entrypoint starts gunicorn on `127.0.0.1:8000`, waits until it's healthy, then
  runs floodGate on `$PORT`.
- PropSight's `render.yaml` switches from `runtime: python` to `runtime: docker`.
  That's the only PropSight change. Keep the old start command in a comment, so
  rolling back is a revert.
- Rules from section 3, memory mode.
- Verify on the live site: pages load, Ask PropSight streams, `/health` stays
  up for UptimeRobot, and a quick burst on `/agent/chat` gets a 429 with
  `Retry-After`.

**Done when:** PropSight runs through floodGate in production with no visible
change for normal visitors.

### M7 · Write-up (2 days)
- README:
  - what it is, with a diagram;
  - quick start;
  - configuration;
  - how each algorithm works;
  - design decisions and trade-offs (for example, a sliding-window counter
    rather than a log, the fail-open choice, sharding);
  - benchmark results with the method;
  - running in front of PropSight.
- Final resume bullet with measured numbers.

**Done when:** a stranger can understand the project, run it, and reproduce
the benchmarks from the README alone.

## 6. Resume bullet (fill in only measured numbers)

> Built a rate-limiting gateway in Go (token bucket and sliding window, in-memory
> and Redis-backed) serving **[N] requests/sec at p99 < [X] ms**; sharded the
> in-memory store to cut lock contention, raising throughput **[Y]×** at 8 cores;
> deployed in front of PropSight's API.

## 7. Interview topics this prepares

- Choosing a rate-limit algorithm, and the burst-at-the-window-edge problem.
- Lock contention, sharding, atomics versus mutexes, and when `sync.Map` helps.
- Why the Redis check is a Lua script; clock skew and races across instances.
- Measuring latency honestly: percentiles, coordinated omission, warm-up.
- Failure modes: Redis down, slow upstream, spoofed client IPs, memory growth.

## 8. Working agreements (for Asif and for Claude sessions in this repo)

- Work on `main`; no feature branches.
- Asif commits and pushes. Claude gives the commit command and doesn't commit
  unless asked.
- Every source file starts with a header comment:
  ```go
  // File: internal/limiter/token_bucket.go
  // Author: Asifur Rahman
  // Purpose: Token-bucket limiter: steady refill with a fixed burst size.
  ```
  Inline comments explain why, not what.
- Real, measured numbers only. Nothing estimated is presented as a result.
- Ask before anything that costs money.
- Keep explanations plain and short. Don't use em dashes in docs or the README.
- Never put secrets in the repo. Config files hold placeholders, and real values
  live in environment variables.

## 9. First session

1. Install Go: `brew install go`, then `go version`.
2. Do M0 (module, Makefile, CI).
3. Start M1: `internal/clock`, the `Decision` and `Limiter` types, then the token
   bucket with its tests.
