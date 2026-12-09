#!/usr/bin/env bash
# File: bench/load.sh
# Author: Asifur Rahman
# Purpose: Runs the M5 load tests (overhead, throughput ceiling, a million callers, Redis mode) and writes the results.
#
# Usage: bench/load.sh                 (everything, about 30 minutes)
#        RUNS=1 DURATION=10s bench/load.sh   (quick check, not for publishing)
# Needs: go, k6, jq, redis-server (for Redis mode).
set -euo pipefail

cd "$(dirname "$0")/.."
OUT=${OUT:-bench/results}
RAW=$OUT/m5-raw

RUNS=${RUNS:-3}                  # runs per reported point; the median is reported
WARMUP=${WARMUP:-10s}            # not measured
DURATION=${DURATION:-30s}        # measured
FIXED_RATE=${FIXED_RATE:-5000}   # requests/sec for the overhead comparison
RATES=${RATES:-"10000 12500 15000 17500 20000 22500 25000 27500 30000 35000 40000"}
P99_MS=${P99_MS:-10}             # a rate holds if p99 is at most this...
MAX_FAIL=${MAX_FAIL:-0.001}      # ...and at most this share of requests fail
MANY_RATE=${MANY_RATE:-10000}    # a million callers: rate and length
MANY_DURATION=${MANY_DURATION:-100s}
# CPU split on one machine. GOMAXPROCS caps how many cores each Go program
# runs on at once (k6 is a Go program too); macOS cannot pin them to cores.
GW_PROCS=${GW_PROCS:-4}
K6_PROCS=${K6_PROCS:-4}
UP_PROCS=${UP_PROCS:-2}

GW=http://127.0.0.1:8080
UP=http://127.0.0.1:9090
REDIS_PORT=6390
export FLOODGATE_REDIS_URL=redis://127.0.0.1:$REDIS_PORT/0

# k6 holds a connection per virtual user; macOS shells often allow only 256.
ulimit -n 65536 2>/dev/null || ulimit -n 10240 2>/dev/null || true

for tool in go k6 jq redis-server redis-cli; do
  command -v "$tool" >/dev/null || { echo "missing: $tool" >&2; exit 1; }
done

rm -rf "$RAW"
mkdir -p "$RAW"
INDEX=$RAW/runs.jsonl

PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  redis-cli -p $REDIS_PORT shutdown nosave >/dev/null 2>&1 || true
}
trap cleanup EXIT

wait_http() { # url
  for _ in $(seq 100); do curl -sf -o /dev/null "$1" && return 0; sleep 0.1; done
  echo "not ready: $1" >&2; exit 1
}

metric() { # name: summed value from the gateway's /metrics, 0 if absent
  curl -s $GW/metrics | awk -v n="$1" '$1 == n || index($1, n "{") == 1 { s += $2 } END { printf "%.0f", s + 0 }'
}

GW_PID=""
start_gateway() { # config
  GOMAXPROCS=$GW_PROCS ./bin/floodgate -config "$1" >>"$RAW/gateway.log" 2>&1 &
  GW_PID=$!
  PIDS+=("$GW_PID")
  wait_http $GW/healthz
}
stop_gateway() {
  kill "$GW_PID" 2>/dev/null || true
  wait "$GW_PID" 2>/dev/null || true
}

# run_k6 scenario mode rate run phase [keys duration]: one k6 run, its summary
# saved with the gateway's limiter errors during it, and a line in the index.
run_k6() {
  local scenario=$1 mode=$2 rate=$3 run=$4 phase=$5 keys=${6:-pool} duration=${7:-$DURATION}
  local target=$GW/item file=$RAW/$scenario-$mode-$rate-$run.json
  [ "$mode" = direct ] && target=$UP/item
  local errs_before=0
  [ "$mode" != direct ] && errs_before=$(metric floodgate_limiter_errors_total)

  printf '%-9s %-7s %6s/s run %s: ' "$scenario" "$mode" "$rate" "$run"
  GOMAXPROCS=$K6_PROCS k6 run --quiet --no-usage-report \
    -e TARGET=$target -e RATE="$rate" -e WARMUP="$WARMUP" -e DURATION="$duration" \
    -e KEYS="$keys" -e SUMMARY="$file" bench/k6/load.js | tail -1

  local errs=0
  [ "$mode" != direct ] && errs=$(( $(metric floodgate_limiter_errors_total) - errs_before ))
  jq --argjson e "$errs" '. + {limiter_errors: $e}' "$file" >"$file.tmp" && mv "$file.tmp" "$file"
  jq -cn --arg s "$scenario" --arg m "$mode" --argjson r "$rate" --argjson n "$run" --arg p "$phase" --arg f "$(basename "$file")" \
    '{scenario: $s, mode: $m, rate: $r, run: $n, phase: $p, file: $f}' >>"$INDEX"
}

# holds file: did this run meet the target? Requests that failed, that k6
# could not send on time, or whose limit could not be checked all count
# against it.
holds() {
  jq -e --argjson p99 "$P99_MS" --argjson max "$MAX_FAIL" '
    ((.failed_rate * .requests) + .dropped + .limiter_errors) as $bad
    | (.requests + .dropped) as $sent
    | .ms.p99 <= $p99 and ($bad / $sent) <= $max' "$1" >/dev/null
}

median_holds() { # scenario mode rate: do most of the runs at this rate hold?
  local ok=0 total=0
  for f in "$RAW/$1-$2-$3"-*.json; do
    total=$((total + 1))
    holds "$f" && ok=$((ok + 1))
  done
  [ $((ok * 2)) -gt "$total" ]
}

# ceiling mode: step up the rate until a run fails, then repeat the last
# rate that held until it has RUNS runs, and step down if most of them fail.
ceiling() {
  local mode=$1 last="" rates=()
  for rate in $RATES; do
    rates+=("$rate")
    run_k6 ceiling "$mode" "$rate" 1 search
    holds "$RAW/ceiling-$mode-$rate-1.json" || break
    last=$rate
  done
  while [ -n "$last" ]; do
    for run in $(seq 2 "$RUNS"); do run_k6 ceiling "$mode" "$last" "$run" confirm; done
    if median_holds ceiling "$mode" "$last"; then break; fi
    # Most runs failed at closer look: fall back to the rate below.
    local prev=""
    for r in "${rates[@]}"; do [ "$r" = "$last" ] && break; prev=$r; done
    last=$prev
  done
  echo "ceiling $mode: ${last:-none}" | tee -a "$RAW/ceilings.txt"
}

echo "== building"
go build -ldflags "-X main.version=$(git describe --tags --always --dirty)" -o bin/floodgate ./cmd/floodgate
go build -o bin/bench-upstream ./bench/upstream

GOMAXPROCS=$UP_PROCS ./bin/bench-upstream -listen 127.0.0.1:9090 >"$RAW/upstream.log" 2>&1 &
PIDS+=($!)
wait_http $UP/

echo "== 1. overhead at $FIXED_RATE/s: direct and through the gateway (memory)"
start_gateway bench/config/memory.yaml
for run in $(seq "$RUNS"); do
  run_k6 overhead direct "$FIXED_RATE" "$run" measure
  run_k6 overhead memory "$FIXED_RATE" "$run" measure
done

echo "== 2. throughput ceiling (p99 <= ${P99_MS}ms, failures <= $MAX_FAIL)"
ceiling memory
stop_gateway
ceiling direct

echo "== 3. a million callers"
for run in $(seq "$RUNS"); do
  start_gateway bench/config/many-keys.yaml
  before=$(jq -n --argjson rss "$(metric process_resident_memory_bytes)" --argjson heap "$(metric go_memstats_heap_inuse_bytes)" '{rss: $rss, heap: $heap}')
  run_k6 manykeys memory "$MANY_RATE" "$run" measure unique "$MANY_DURATION"
  f=$RAW/manykeys-memory-$MANY_RATE-$run.json
  jq --argjson b "$before" --argjson rss "$(metric process_resident_memory_bytes)" \
     --argjson heap "$(metric go_memstats_heap_inuse_bytes)" --argjson keys "$(metric floodgate_tracked_keys)" \
     '. + {memory: {before: $b, after: {rss: $rss, heap: $heap}, keys: $keys}}' "$f" >"$f.tmp" && mv "$f.tmp" "$f"
  stop_gateway
done

echo "== 4. Redis mode"
redis-server --port $REDIS_PORT --save "" --appendonly no --daemonize yes --logfile "$RAW/redis.log"
for _ in $(seq 50); do redis-cli -p $REDIS_PORT ping >/dev/null 2>&1 && break; sleep 0.1; done
start_gateway bench/config/redis.yaml
for run in $(seq "$RUNS"); do run_k6 overhead redis "$FIXED_RATE" "$run" measure; done
ceiling redis
stop_gateway

echo "== writing the method and the report"
cpu_model=$(sysctl -n machdep.cpu.brand_string 2>/dev/null || grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)
pcores=$(sysctl -n hw.perflevel0.physicalcpu 2>/dev/null || echo "")
ecores=$(sysctl -n hw.perflevel1.physicalcpu 2>/dev/null || echo "")
mem_gb=$(( $(sysctl -n hw.memsize 2>/dev/null || echo 0) / 1024 / 1024 / 1024 ))
power=$(pmset -g batt 2>/dev/null | head -1 | sed "s/Now drawing from //; s/'//g" || echo "unknown")
cat >"$OUT/m5-load-method.md" <<EOF
# M5 load tests: method

- Date: $(date -u +%Y-%m-%dT%H:%MZ)
- Commit: $(git rev-parse --short HEAD)$(git diff --quiet || echo " (with uncommitted changes)")
- Machine: $cpu_model, $(sysctl -n hw.physicalcpu 2>/dev/null || nproc) cores (${pcores:-?} performance, ${ecores:-?} efficiency), ${mem_gb} GB RAM; power: $power
- Software: $(go env GOVERSION), $(k6 version | head -1 | cut -d' ' -f1-2), $(redis-server --version | cut -d' ' -f1-3)
- Everything ran on this one machine, talking over loopback: k6 (GOMAXPROCS=$K6_PROCS), floodGate (GOMAXPROCS=$GW_PROCS) and a minimal Go upstream that answers at once (GOMAXPROCS=$UP_PROCS). They share the CPU, so the ceiling is the whole machine's, not floodGate's alone.
- Load: k6 constant-arrival-rate (an open model: requests start on schedule whether or not earlier ones finished, which avoids coordinated omission). $WARMUP warm-up, not measured, then $DURATION measured. Keep-alive connections. Each request carries a caller key from a pool of 10,000 (the "many callers" test uses a new key per request).
- Gateway: one rule keyed by the X-Bench-Key header, with a limit far above the test rate, so every request is checked and allowed, then proxied. Configs: bench/config/.
- A rate holds when p99 latency is at most ${P99_MS} ms and at most $(jq -n "$MAX_FAIL * 100")% of requests went wrong: failed, not sent on time by k6 (dropped iterations), or forwarded without a limit check (limiter errors, which fail open).
- Ceiling: rates stepped up ($RATES) one run each until a run failed; the last rate that held was repeated to $RUNS runs and is reported if most of them held.
- Runs: $RUNS per reported point; the median is reported.
- Redis mode used Redis on this machine (not in Docker, whose network on macOS adds its own latency). A Redis across a network adds its round-trip time to every check.
- Memory with a million callers: process RSS and Go heap in use, read from /metrics before and after; they include garbage not yet collected.
EOF

go run ./bench/loadreport -raw "$RAW" -out "$OUT" -p99 "$P99_MS" -max-fail "$MAX_FAIL" \
  -note "$cpu_model, ${pcores:-?}P+${ecores:-?}E cores, one machine for k6, gateway and upstream"
echo "Wrote $OUT/m5-load.md, $OUT/m5-load.json, $OUT/m5-load.svg and $OUT/m5-load-method.md"
