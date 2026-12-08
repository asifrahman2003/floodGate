// File: internal/metrics/metrics.go
// Author: Asifur Rahman
// Purpose: Prometheus counters and histograms for decisions, latency, client-IP fallbacks and errors.

// Package metrics defines what floodGate reports at /metrics. Each Metrics
// has its own registry, so tests and multiple gateways never collide.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Outcomes recorded in floodgate_requests_total.
const (
	OutcomeAllowed   = "allowed"   // under the limit, forwarded
	OutcomeLimited   = "limited"   // over the limit, answered 429
	OutcomeExempt    = "exempt"    // matched an exempt rule, forwarded
	OutcomeUnmatched = "unmatched" // matched no rule, forwarded
	OutcomeError     = "error"     // the limit could not be checked
)

// Metrics holds every metric the gateway records.
type Metrics struct {
	registry *prometheus.Registry

	// Requests counts requests by rule and outcome. The ratio of limited to
	// allowed per rule is what to watch when tuning limits.
	Requests *prometheus.CounterVec
	// CheckSeconds times Limiter.Allow alone, to show the limiter's cost
	// apart from the upstream's.
	CheckSeconds *prometheus.HistogramVec
	// RequestSeconds times whole requests through the gateway, by rule and
	// status class (2xx, 4xx...). Streams count until they end.
	RequestSeconds *prometheus.HistogramVec
	// ClientIPFallbacks counts requests where the trusted header could not
	// be used, by reason. A rise in "untrusted_peer" means someone is
	// sending the header directly, or trusted_proxies is wrong.
	ClientIPFallbacks *prometheus.CounterVec
	// LimiterErrors counts failed limit checks, by rule.
	LimiterErrors *prometheus.CounterVec
	// UpstreamErrors counts requests the upstream did not answer.
	UpstreamErrors prometheus.Counter
}

// New creates the metrics and registers them, with Go runtime and process
// metrics, on a fresh registry.
func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "floodgate_requests_total",
			Help: "Requests by matching rule and outcome (allowed, limited, exempt, unmatched, error).",
		}, []string{"rule", "outcome"}),
		CheckSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "floodgate_limiter_check_seconds",
			Help: "Time spent in the rate-limit check alone.",
			// An in-memory check takes well under a microsecond; Redis takes
			// a network round trip.
			Buckets: []float64{1e-7, 2.5e-7, 5e-7, 1e-6, 2.5e-6, 1e-5, 1e-4, 1e-3, 5e-3, 2.5e-2, 0.1},
		}, []string{"rule"}),
		RequestSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "floodgate_request_seconds",
			Help:    "Whole requests through the gateway, by rule and status class.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60},
		}, []string{"rule", "code"}),
		ClientIPFallbacks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "floodgate_client_ip_fallbacks_total",
			Help: "Requests keyed by the connection address because the trusted header was missing, invalid, repeated or sent by an untrusted peer.",
		}, []string{"reason"}),
		LimiterErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "floodgate_limiter_errors_total",
			Help: "Rate-limit checks that failed, by rule.",
		}, []string{"rule"}),
		UpstreamErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "floodgate_upstream_errors_total",
			Help: "Requests the upstream did not answer (answered 502).",
		}),
	}
	m.registry.MustRegister(
		m.Requests, m.CheckSeconds, m.RequestSeconds,
		m.ClientIPFallbacks, m.LimiterErrors, m.UpstreamErrors,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

// TrackKeys reports how many keys a rule's limiter holds, read at scrape
// time, as floodgate_tracked_keys{rule}.
func (m *Metrics) TrackKeys(rule string, count func() int) {
	m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        "floodgate_tracked_keys",
		Help:        "Callers currently held in memory, by rule.",
		ConstLabels: prometheus.Labels{"rule": rule},
	}, func() float64 { return float64(count()) }))
}

// Handler serves the metrics in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
