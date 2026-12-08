# M2 store benchmarks: method

- Date: 2026-12-08T18:29Z
- Commit: de11697 (with uncommitted changes)
- Machine: Apple M5, 10 cores (4 performance, 6 efficiency), 24 GB RAM
- OS: 26.3.1; power: AC Power; low power mode: off
- Go: go1.27.4 darwin/arm64
- Commands:
  - `go test -run '^$' -bench '^BenchmarkStores$' -benchmem -cpu 1,2,4,8,10 -count 10 -benchtime 1s ./internal/limiter`
  - `go test -run '^$' -bench '^BenchmarkInserts$' -benchmem -cpu 1,2,4,8,10 -count 10 -benchtime 1000000x ./internal/limiter`
- `-cpu N` sets GOMAXPROCS to N, and RunParallel starts N goroutines that
  call Allow in a loop through a token bucket on the named store.
- Hot key and known keys: every request is allowed, and every key exists
  before timing starts, so only lookups, updates and locking are measured.
- New keys: every request is from a key never seen before, so each call
  creates an entry; 1000000 calls per run, with fresh keys each run.
- Reported: median ns/op of the 10 runs, turned into requests/sec
  (1e9 / ns/op); the table also gives the fastest and slowest run.
- Caveats: macOS cannot pin goroutines to cores, so above 4 cores
  some goroutines run on efficiency cores, which are slower; other apps were
  running. These are micro-benchmarks of the limiter alone, with no network or
  HTTP. Throughput through the full gateway comes from M5.
