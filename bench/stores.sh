#!/usr/bin/env bash
# File: bench/stores.sh
# Author: Asifur Rahman
# Purpose: Runs the M2 store benchmarks, records the method next to the results, and draws the chart.
#
# Usage: bench/stores.sh            (full run, about 8 minutes)
#        COUNT=3 BENCHTIME=300ms bench/stores.sh   (quick check, not for publishing)
set -euo pipefail

cd "$(dirname "$0")/.."
OUT=${OUT:-bench/results}
mkdir -p "$OUT"

CPUS=${CPUS:-1,2,4,8,10}
COUNT=${COUNT:-10}
BENCHTIME=${BENCHTIME:-1s}
INSERTS=${INSERTS:-1000000x} # fixed count: the insert benchmark builds b.N keys up front
RAW=$OUT/m2-stores.txt
METHOD=$OUT/m2-stores-method.md

cpu_model=$(sysctl -n machdep.cpu.brand_string 2>/dev/null || grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)
cores=$(sysctl -n hw.physicalcpu 2>/dev/null || nproc)
pcores=$(sysctl -n hw.perflevel0.physicalcpu 2>/dev/null || echo "")
ecores=$(sysctl -n hw.perflevel1.physicalcpu 2>/dev/null || echo "")
mem_gb=$(( $(sysctl -n hw.memsize 2>/dev/null || echo 0) / 1024 / 1024 / 1024 ))
os_ver=$(sw_vers -productVersion 2>/dev/null || uname -r)
power=$(pmset -g batt 2>/dev/null | head -1 | sed "s/Now drawing from //; s/'//g" || echo "unknown")
lowpower=$(pmset -g 2>/dev/null | awk '/lowpowermode/ {print ($2==1 ? "on" : "off")}' || true)

echo "Running store benchmarks: cpu=$CPUS count=$COUNT benchtime=$BENCHTIME"
go test -run '^$' -bench '^BenchmarkStores$' -benchmem \
  -cpu "$CPUS" -count "$COUNT" -benchtime "$BENCHTIME" \
  ./internal/limiter | tee "$RAW"
go test -run '^$' -bench '^BenchmarkInserts$' -benchmem \
  -cpu "$CPUS" -count "$COUNT" -benchtime "$INSERTS" \
  ./internal/limiter | tee -a "$RAW"

note="$cpu_model, ${pcores:-?}P+${ecores:-?}E cores, $(go env GOVERSION), median of $COUNT runs per point"
go run ./bench/plot -in "$RAW" -note "$note" -pcores "${pcores:-0}"

cat > "$METHOD" <<EOF
# M2 store benchmarks: method

- Date: $(date -u +%Y-%m-%dT%H:%MZ)
- Commit: $(git rev-parse --short HEAD)$(git diff --quiet || echo " (with uncommitted changes)")
- Machine: $cpu_model, $cores cores (${pcores:-?} performance, ${ecores:-?} efficiency), ${mem_gb} GB RAM
- OS: $os_ver; power: $power; low power mode: ${lowpower:-unknown}
- Go: $(go env GOVERSION) $(go env GOOS)/$(go env GOARCH)
- Commands:
  - \`go test -run '^\$' -bench '^BenchmarkStores\$' -benchmem -cpu $CPUS -count $COUNT -benchtime $BENCHTIME ./internal/limiter\`
  - \`go test -run '^\$' -bench '^BenchmarkInserts\$' -benchmem -cpu $CPUS -count $COUNT -benchtime $INSERTS ./internal/limiter\`
- \`-cpu N\` sets GOMAXPROCS to N, and RunParallel starts N goroutines that
  call Allow in a loop through a token bucket on the named store.
- Hot key and known keys: every request is allowed, and every key exists
  before timing starts, so only lookups, updates and locking are measured.
- New keys: every request is from a key never seen before, so each call
  creates an entry; ${INSERTS%x} calls per run, with fresh keys each run.
- Reported: median ns/op of the $COUNT runs, turned into requests/sec
  (1e9 / ns/op); the table also gives the fastest and slowest run.
- Caveats: macOS cannot pin goroutines to cores, so above ${pcores:-?} cores
  some goroutines run on efficiency cores, which are slower; other apps were
  running. These are micro-benchmarks of the limiter alone, with no network or
  HTTP. Throughput through the full gateway comes from M5.
EOF

echo "Wrote $RAW, $METHOD and the chart, table and JSON beside them."
