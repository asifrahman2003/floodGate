// File: bench/k6/load.js
// Author: Asifur Rahman
// Purpose: Open-model k6 load test: a fixed request rate, a warm-up, then a measured phase.

// Requests start on a fixed schedule (constant-arrival-rate), whether or
// not earlier ones have finished. A closed loop, where each virtual user
// waits for its last answer, slows down when the server does and so hides
// the very latency spikes we want to see (coordinated omission). If k6
// cannot start a request on time it counts a dropped iteration, and the
// run is not valid.
//
// Settings come from environment variables (-e NAME=value):
//   TARGET    URL to request (required)
//   RATE      requests per second (required)
//   WARMUP    warm-up length, not measured (default 10s)
//   DURATION  measured length (default 30s)
//   KEYS      "pool": each request picks one of POOL callers at random;
//             "unique": every request is a caller never seen before
//   POOL      callers in the pool (default 10000)
//   SUMMARY   where to write the JSON summary (required)

import http from 'k6/http'
import exec from 'k6/execution'

const RATE = parseInt(__ENV.RATE, 10)
const WARMUP = __ENV.WARMUP || '10s'
const DURATION = __ENV.DURATION || '30s'
const KEYS = __ENV.KEYS || 'pool'
const POOL = parseInt(__ENV.POOL || '10000', 10)

// Enough virtual users, created up front, to keep the schedule through a
// stall of about 100ms. Adding users mid-run is slow, and while k6 does it
// requests miss their start time and count as dropped.
const vus = { preAllocatedVUs: Math.max(100, Math.ceil(RATE / 10)), maxVUs: Math.max(1000, Math.ceil(RATE / 2)) }

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['min', 'med', 'avg', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
  scenarios: {
    warmup: { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: WARMUP, ...vus },
    measure: { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: DURATION, startTime: WARMUP, ...vus },
  },
  // Thresholds that always pass, only so k6 reports these submetrics for
  // the measured phase alone.
  thresholds: {
    'http_req_duration{scenario:measure}': ['max>=0'],
    'http_req_failed{scenario:measure}': ['rate>=0'],
    'http_reqs{scenario:measure}': ['count>=0'],
    'dropped_iterations{scenario:measure}': ['count>=0'],
  },
}

export default function () {
  const key = KEYS === 'unique'
    ? `${exec.scenario.name}-${exec.scenario.iterationInTest}`
    : `c${Math.floor(Math.random() * POOL)}`
  http.get(__ENV.TARGET, { headers: { 'X-Bench-Key': key } })
}

export function handleSummary(data) {
  const m = (name) => (data.metrics[name] && data.metrics[name].values) || {}
  const d = m('http_req_duration{scenario:measure}')
  const out = {
    target: __ENV.TARGET,
    rate: RATE,
    duration: DURATION,
    warmup: WARMUP,
    keys: KEYS,
    requests: m('http_reqs{scenario:measure}').count || 0,
    achieved_rps: m('http_reqs{scenario:measure}').rate || 0,
    failed_rate: m('http_req_failed{scenario:measure}').rate || 0,
    dropped: m('dropped_iterations{scenario:measure}').count || 0,
    ms: { min: d.min, p50: d.med, avg: d.avg, p90: d['p(90)'], p95: d['p(95)'], p99: d['p(99)'], p999: d['p(99.9)'], max: d.max },
  }
  const line = `rate ${RATE}/s: ${out.requests} requests, p50 ${fmt(d.med)} p99 ${fmt(d['p(99)'])} ms, failed ${(out.failed_rate * 100).toFixed(3)}%, dropped ${out.dropped}\n`
  return { [__ENV.SUMMARY]: JSON.stringify(out, null, 2), stdout: line }
}

function fmt(x) {
  return x === undefined ? '?' : x.toFixed(3)
}
