# floodGate

A rate-limiting reverse proxy in Go. It counts requests per caller and turns
away callers who go too fast, using a token bucket or a sliding-window counter.

Work in progress. Done so far: both algorithms (M1), the in-memory stores
with their benchmarks (M2), the HTTP gateway (M3) and Redis mode (M4). Load
tests and the PropSight deployment come next.

## Quick start

```sh
make build
./bin/floodgate -config config/example.yaml -listen :8080   # check a config: add -check
```

The gateway answers `/healthz` itself and serves Prometheus metrics at
`/metrics` (to this machine only, unless a token is configured). Everything
else is matched against the rules and forwarded to the upstream.

[config/example.yaml](config/example.yaml) is the annotated config for
PropSight in production. In short:

- **Rules** are tried in order and the first match wins. A rule matches by
  method and path (exact, or a prefix ending in `*`), keys callers by IP or by
  a header, and uses a token bucket (`limit` per `per`, with a `burst`) or a
  sliding window (`limit` per `per`). A rule can be `exempt`.
- **Over the limit** the gateway answers `429` with `Retry-After` and a JSON
  body; limited routes also get `RateLimit-Limit`, `RateLimit-Remaining` and
  `RateLimit-Reset` on every response.
- **Client IP** comes from the connection, or from a trusted header such as
  `CF-Connecting-IP` when it arrives from a listed proxy range.
  `X-Forwarded-For` is never trusted. IPv6 callers are grouped by /64.
- **Passthrough:** the request goes upstream as it arrived (Host,
  `X-Forwarded-*`, body, gzip), and responses stream back as they are written,
  so server-sent events arrive one by one.

### In front of a local PropSight

Vite's dev server sends `/api` to port 5050, so floodGate takes that port and
Flask moves to 5052:

```sh
# PropSight terminal 1
PROPSIGHT_PORT=5052 PROPSIGHT_DEBUG=1 backend/.venv/bin/python backend/app.py
# floodGate
make run            # uses config/propsight-dev.yaml
# PropSight terminal 2
npm run dev         # then open http://localhost:5173
```

## Redis mode

With `store: redis`, several gateway instances share one set of limits. Each
check is one Lua script, run with `EVALSHA`: Redis runs scripts one at a time,
so reading the bucket, refilling it, taking a token and writing it back is a
single atomic step that no other instance can interleave with.

- **One clock.** The script reads the time from Redis (`TIME`), not from the
  gateway, so instances with skewed clocks cannot disagree about refills.
- **Exact arithmetic.** Lua numbers are 64-bit floats, exact only up to 2^53,
  so the script counts in microseconds (the current time in nanoseconds is
  past 2^53). Config validation rejects limits that would not fit. The script
  also formats numbers itself, because Redis would store a bare Lua number
  with only 14 significant digits.
- **Lossless expiry.** A key expires once its bucket would be full again, at
  an absolute time (`PEXPIREAT`), so even a Redis clock that jumps back cannot
  expire a bucket that is still being paid back.
- **Failure.** Every call has a short timeout (50ms by default) and no
  retries. If Redis is down or slow, `on_limiter_error` decides: `allow`
  forwards the request (fail open), `deny` answers 503 (fail closed).

Redis mode is the same algorithm as the in-memory token bucket: a test runs
both on the same random traffic and requires identical decisions. Tests
against a real Redis in Docker check that three gateways share one limit
exactly, and that killing or freezing Redis fails fast and recovers.

## Running the tests

```sh
make test     # all tests with the race detector (Redis tests need Docker)
make cover    # the same, plus coverage
make lint     # go vet and golangci-lint, as CI runs them
make bench    # the store benchmarks below (about 10 minutes)
```

## In-memory stores and lock contention

Every request reads and updates its caller's limiter state, so that update
has to be atomic. The stores differ only in how they lock:

| Store | Locking |
| --- | --- |
| Global lock | One `sync.Mutex` for every key. |
| Sharded | Keys are hashed to 64 shards, and each shard has its own mutex. The global store is this same code with one shard, so the comparison isolates the number of locks. Shards are padded to separate 128-byte cache lines, so neighbouring locks don't share one. |
| sync.Map | Lookups go through `sync.Map` with no shared lock, then each key has its own mutex. `sync.Map` can't do the update itself: it swaps whole values, but a limiter needs read, compute, write as one step. |

Idle keys are evicted in the background so memory stays bounded. A key is
evicted only once it would be back at its starting state anyway (a full
bucket, or two empty windows), so eviction never changes a decision.

### Results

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
varied widely here). Sharding spreads keys, not requests for a single key.
The M5 load tests will show whether this matters once HTTP is in the path. A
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
