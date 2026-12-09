// File: bench/loadreport/main.go
// Author: Asifur Rahman
// Purpose: Turns the raw M5 k6 runs into median tables, a JSON summary and a latency-against-rate chart.

// Command loadreport reads bench/load.sh's raw output (runs.jsonl and one
// JSON summary per k6 run) and writes m5-load.md, m5-load.json and
// m5-load.svg.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"html"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
)

// run is one line of runs.jsonl joined with its k6 summary.
type run struct {
	Scenario string `json:"scenario"`
	Mode     string `json:"mode"`
	Rate     int    `json:"rate"`
	Run      int    `json:"run"`
	Phase    string `json:"phase"`
	File     string `json:"file"`

	Summary summary `json:"-"`
}

type summary struct {
	Requests      float64 `json:"requests"`
	AchievedRPS   float64 `json:"achieved_rps"`
	FailedRate    float64 `json:"failed_rate"`
	Dropped       float64 `json:"dropped"`
	LimiterErrors float64 `json:"limiter_errors"`
	MS            struct {
		P50, P90, P95, P99, P999, Max float64
	} `json:"ms"`
	Memory *struct {
		Before struct{ RSS, Heap float64 } `json:"before"`
		After  struct{ RSS, Heap float64 } `json:"after"`
		Keys   float64                     `json:"keys"`
	} `json:"memory"`
}

func (s summary) badShare() float64 {
	sent := s.Requests + s.Dropped
	if sent == 0 {
		return 1
	}
	return (s.FailedRate*s.Requests + s.Dropped + s.LimiterErrors) / sent
}

// Point is the median of the runs at one scenario, mode and rate.
type Point struct {
	Mode        string  `json:"mode"`
	Rate        int     `json:"rate"`
	Runs        int     `json:"runs"`
	P50         float64 `json:"p50_ms"`
	P95         float64 `json:"p95_ms"`
	P99         float64 `json:"p99_ms"`
	P999        float64 `json:"p999_ms"`
	AchievedRPS float64 `json:"achieved_rps"`
	BadShare    float64 `json:"bad_share"`
	Holds       bool    `json:"holds"`
}

// ManyKeys summarizes the million-caller runs.
type ManyKeys struct {
	Runs        int     `json:"runs"`
	Rate        int     `json:"rate"`
	Keys        float64 `json:"keys_held"`
	RSSGrowthMB float64 `json:"rss_growth_mb"`
	HeapGrowMB  float64 `json:"heap_growth_mb"`
	BytesPerKey float64 `json:"rss_bytes_per_key"`
	P50         float64 `json:"p50_ms"`
	P99         float64 `json:"p99_ms"`
	BadShare    float64 `json:"bad_share"`
}

// Report is the whole JSON summary.
type Report struct {
	P99TargetMS float64            `json:"p99_target_ms"`
	MaxFail     float64            `json:"max_fail_share"`
	Overhead    []Point            `json:"overhead"`
	Ceilings    map[string]*Point  `json:"ceilings"`
	Search      map[string][]Point `json:"search"`
	ManyKeys    *ManyKeys          `json:"many_keys,omitempty"`
}

var (
	modeOrder = []string{"direct", "memory", "redis"}
	modeLabel = map[string]string{"direct": "Upstream directly", "memory": "floodGate, memory", "redis": "floodGate, Redis"}
)

func main() {
	raw := flag.String("raw", "bench/results/m5-raw", "directory with runs.jsonl")
	out := flag.String("out", "bench/results", "where to write m5-load.*")
	p99 := flag.Float64("p99", 10, "p99 target in ms")
	maxFail := flag.Float64("max-fail", 0.001, "largest share of bad requests that still holds")
	note := flag.String("note", "", "a line under the chart")
	flag.Parse()

	runs, err := load(*raw)
	if err != nil {
		log.Fatal(err)
	}
	rep := build(runs, *p99, *maxFail)
	b, _ := json.MarshalIndent(rep, "", "  ")
	must(os.WriteFile(filepath.Join(*out, "m5-load.json"), append(b, '\n'), 0o644))
	must(os.WriteFile(filepath.Join(*out, "m5-load.md"), []byte(markdown(rep)), 0o644))
	must(os.WriteFile(filepath.Join(*out, "m5-load.svg"), []byte(chart(rep, *note)), 0o644))
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func load(dir string) ([]run, error) {
	f, err := os.Open(filepath.Join(dir, "runs.jsonl"))
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }() // read-only, so a close error loses nothing
	var runs []run
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var r run
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return nil, err
		}
		b, err := os.ReadFile(filepath.Join(dir, r.File))
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(b, &r.Summary); err != nil {
			return nil, fmt.Errorf("%s: %w", r.File, err)
		}
		runs = append(runs, r)
	}
	return runs, sc.Err()
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return math.NaN()
	}
	s := slices.Clone(xs)
	sort.Float64s(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

// point takes the median of each statistic across runs. Holds is decided
// run by run, as the search did: the point holds if most of its runs held.
func point(rs []run, p99, maxFail float64) Point {
	var p50s, p95s, p99s, p999s, rps, bad []float64
	held := 0
	for _, r := range rs {
		s := r.Summary
		p50s, p95s, p99s, p999s = append(p50s, s.MS.P50), append(p95s, s.MS.P95), append(p99s, s.MS.P99), append(p999s, s.MS.P999)
		rps, bad = append(rps, s.AchievedRPS), append(bad, s.badShare())
		if s.MS.P99 <= p99 && s.badShare() <= maxFail {
			held++
		}
	}
	return Point{
		Mode: rs[0].Mode, Rate: rs[0].Rate, Runs: len(rs),
		P50: median(p50s), P95: median(p95s), P99: median(p99s), P999: median(p999s),
		AchievedRPS: median(rps), BadShare: median(bad), Holds: held*2 > len(rs),
	}
}

func build(runs []run, p99, maxFail float64) Report {
	rep := Report{P99TargetMS: p99, MaxFail: maxFail, Ceilings: map[string]*Point{}, Search: map[string][]Point{}}
	group := func(scenario, mode string, rate int) []run {
		var out []run
		for _, r := range runs {
			if r.Scenario == scenario && r.Mode == mode && (rate == 0 || r.Rate == rate) {
				out = append(out, r)
			}
		}
		return out
	}

	for _, m := range modeOrder {
		if rs := group("overhead", m, 0); len(rs) > 0 {
			rep.Overhead = append(rep.Overhead, point(rs, p99, maxFail))
		}
		rates := map[int]bool{}
		for _, r := range group("ceiling", m, 0) {
			rates[r.Rate] = true
		}
		var sorted []int
		for r := range rates {
			sorted = append(sorted, r)
		}
		slices.Sort(sorted)
		for _, rate := range sorted {
			p := point(group("ceiling", m, rate), p99, maxFail)
			rep.Search[m] = append(rep.Search[m], p)
			if p.Holds && p.Runs > 1 {
				pc := p
				rep.Ceilings[m] = &pc
			}
		}
	}

	if rs := group("manykeys", "memory", 0); len(rs) > 0 {
		var keys, rss, heap, perKey []float64
		for _, r := range rs {
			if m := r.Summary.Memory; m != nil {
				keys = append(keys, m.Keys)
				rss = append(rss, (m.After.RSS-m.Before.RSS)/1e6)
				heap = append(heap, (m.After.Heap-m.Before.Heap)/1e6)
				perKey = append(perKey, (m.After.RSS-m.Before.RSS)/m.Keys)
			}
		}
		p := point(rs, p99, maxFail)
		rep.ManyKeys = &ManyKeys{
			Runs: len(rs), Rate: rs[0].Rate, Keys: median(keys),
			RSSGrowthMB: median(rss), HeapGrowMB: median(heap), BytesPerKey: median(perKey),
			P50: p.P50, P99: p.P99, BadShare: p.BadShare,
		}
	}
	return rep
}

func ms(x float64) string {
	switch {
	case math.IsNaN(x):
		return "n/a"
	case x < 10:
		return fmt.Sprintf("%.2f", x)
	default:
		return fmt.Sprintf("%.0f", x)
	}
}

func pct(x float64) string { return fmt.Sprintf("%.3f%%", x*100) }

func markdown(rep Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Latencies in milliseconds, median of the runs. A rate holds when p99 is at most %g ms and at most %s of requests failed, were not sent on time, or skipped the limit check.\n\n", rep.P99TargetMS, pct(rep.MaxFail))

	if len(rep.Overhead) > 0 {
		fmt.Fprintf(&b, "**Overhead** at %d requests/sec\n\n| Path | Runs | p50 | p95 | p99 | p99.9 | Bad |\n| --- | ---: | ---: | ---: | ---: | ---: | ---: |\n", rep.Overhead[0].Rate)
		for _, p := range rep.Overhead {
			fmt.Fprintf(&b, "| %s | %d | %s | %s | %s | %s | %s |\n", modeLabel[p.Mode], p.Runs, ms(p.P50), ms(p.P95), ms(p.P99), ms(p.P999), pct(p.BadShare))
		}
		b.WriteString("\n")
	}

	b.WriteString("**Throughput ceiling**: the highest rate that held\n\n| Path | Requests/sec | Runs | p50 | p99 | Bad |\n| --- | ---: | ---: | ---: | ---: | ---: |\n")
	for _, m := range modeOrder {
		if _, ok := rep.Search[m]; !ok {
			continue
		}
		if p := rep.Ceilings[m]; p != nil {
			fmt.Fprintf(&b, "| %s | %d | %d | %s | %s | %s |\n", modeLabel[m], p.Rate, p.Runs, ms(p.P50), ms(p.P99), pct(p.BadShare))
		} else {
			fmt.Fprintf(&b, "| %s | none held | | | | |\n", modeLabel[m])
		}
	}
	b.WriteString("\n**Every rate tried** (the search runs each rate once and stops at the first that fails)\n\n| Path | Requests/sec | Runs | p50 | p99 | Bad | Held |\n| --- | ---: | ---: | ---: | ---: | ---: | --- |\n")
	for _, m := range modeOrder {
		for _, p := range rep.Search[m] {
			held := "no"
			if p.Holds {
				held = "yes"
			}
			fmt.Fprintf(&b, "| %s | %d | %d | %s | %s | %s | %s |\n", modeLabel[m], p.Rate, p.Runs, ms(p.P50), ms(p.P99), pct(p.BadShare), held)
		}
	}

	if k := rep.ManyKeys; k != nil {
		fmt.Fprintf(&b, "\n**A million callers**: every request from a new caller, %d requests/sec, %d runs\n\n", k.Rate, k.Runs)
		b.WriteString("| Callers held | RSS growth | Heap growth | RSS per caller | p50 | p99 | Bad |\n| ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
		fmt.Fprintf(&b, "| %.0f | %.0f MB | %.0f MB | %.0f bytes | %s | %s | %s |\n", k.Keys, k.RSSGrowthMB, k.HeapGrowMB, k.BytesPerKey, ms(k.P50), ms(k.P99), pct(k.BadShare))
	}
	return b.String()
}

// chart plots p99 against the offered rate for each path, from the
// ceiling search. The y axis is logarithmic: p99 runs from tenths of a
// millisecond to hundreds once a path saturates. Hollow markers are runs
// that did not hold. Colors are the first three slots of the reference
// categorical palette; lines are also direct-labelled.
func chart(rep Report, note string) string {
	const (
		w, h                     = 760.0, 440.0
		left, right, top, bottom = 64.0, 150.0, 84.0, 64.0
	)
	pw, ph := w-left-right, h-top-bottom
	maxRate := 0
	for _, ps := range rep.Search {
		for _, p := range ps {
			maxRate = max(maxRate, p.Rate)
		}
	}
	xMax := math.Ceil(float64(maxRate)/10000) * 10000
	yMin, yMax := 0.1, 1000.0
	x := func(r float64) float64 { return left + r/xMax*pw }
	y := func(v float64) float64 {
		v = math.Min(math.Max(v, yMin), yMax)
		return top + ph - (math.Log10(v)-math.Log10(yMin))/(math.Log10(yMax)-math.Log10(yMin))*ph
	}

	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %.0f %.0f" width="%.0f" height="%.0f" font-family="system-ui, -apple-system, Segoe UI, sans-serif" role="img" aria-labelledby="t d">`, w, h, w, h)
	b.WriteString(`
<title id="t">p99 latency against request rate</title>
<desc id="d">p99 latency in milliseconds, on a log scale, for each offered request rate: the upstream directly, through floodGate in memory mode, and through floodGate in Redis mode. Hollow markers are rates that did not hold. The same numbers are in the table beside this chart.</desc>
<style>
  .bg{fill:#ffffff} .t1{fill:#191919} .t2{fill:#666666} .grid{stroke:#e6e6e6} .axis{stroke:#bdbdbd} .tgt{stroke:#666666}
  .ring{stroke:#ffffff} .hollow{fill:#ffffff}
  .s1{stroke:#257de0} .s2{stroke:#f47230} .s3{stroke:#00b894} .f1{fill:#257de0} .f2{fill:#f47230} .f3{fill:#00b894} .line{fill:none}
  @media (prefers-color-scheme: dark){
    .bg{fill:#191919} .t1{fill:#efefef} .t2{fill:#9c9c9c} .grid{stroke:#2e2e2e} .axis{stroke:#555555} .tgt{stroke:#9c9c9c}
    .ring{stroke:#191919} .hollow{fill:#191919}
    .s1{stroke:#338ced} .s2{stroke:#e76624} .s3{stroke:#00a888} .f1{fill:#338ced} .f2{fill:#e76624} .f3{fill:#00a888}
  }
  text{font-size:13px} .h{font-size:16px;font-weight:600} .small{font-size:12px}
</style>
`)
	fmt.Fprintf(&b, `<rect class="bg" width="%.0f" height="%.0f"/>`+"\n", w, h)
	fmt.Fprintf(&b, `<text class="t1 h" x="%.0f" y="26">p99 latency as the request rate rises (lower is better)</text>`+"\n", left)

	// Series: floodGate first, so it takes the first palette slots.
	series := []string{"memory", "redis", "direct"}
	lx := left
	for i, m := range series {
		if _, ok := rep.Search[m]; !ok {
			continue
		}
		fmt.Fprintf(&b, `<line class="s%d" x1="%.0f" y1="50" x2="%.0f" y2="50" stroke-width="2"/><circle class="f%d" cx="%.0f" cy="50" r="4"/>`, i+1, lx, lx+20, i+1, lx+10)
		fmt.Fprintf(&b, `<text class="t1" x="%.0f" y="54">%s</text>`+"\n", lx+26, html.EscapeString(modeLabel[m]))
		lx += 26 + float64(len(modeLabel[m]))*7.2 + 22
	}

	for _, v := range []float64{0.1, 1, 10, 100, 1000} {
		fmt.Fprintf(&b, `<line class="grid" x1="%.0f" y1="%.1f" x2="%.0f" y2="%.1f"/>`, left, y(v), left+pw, y(v))
		fmt.Fprintf(&b, `<text class="t2 small" x="%.0f" y="%.1f" text-anchor="end">%s</text>`+"\n", left-8, y(v)+4, strings.TrimSuffix(fmt.Sprintf("%g", v), ".0"))
	}
	ty := y(rep.P99TargetMS)
	fmt.Fprintf(&b, `<line class="tgt" x1="%.0f" y1="%.1f" x2="%.0f" y2="%.1f" stroke-dasharray="4 4"/>`, left, ty, left+pw, ty)
	fmt.Fprintf(&b, `<text class="t2 small" x="%.0f" y="%.1f">target: p99 %g ms</text>`+"\n", left+6, ty-6, rep.P99TargetMS)

	fmt.Fprintf(&b, `<line class="axis" x1="%.0f" y1="%.0f" x2="%.0f" y2="%.0f"/>`+"\n", left, top+ph, left+pw, top+ph)
	for r := 0.0; r <= xMax; r += 10000 {
		fmt.Fprintf(&b, `<text class="t2 small" x="%.1f" y="%.0f" text-anchor="middle">%gk</text>`, x(r), top+ph+18, r/1000)
	}
	fmt.Fprintf(&b, `<text class="t2 small" x="%.0f" y="%.0f" text-anchor="middle">offered requests per second</text>`+"\n", left+pw/2, top+ph+40)
	fmt.Fprintf(&b, `<text class="t2 small" transform="translate(16 %.0f) rotate(-90)" text-anchor="middle">p99 latency, ms (log scale)</text>`+"\n", top+ph/2)

	type endLabel struct {
		y    float64
		text string
	}
	var ends []endLabel
	for i, m := range series {
		ps := rep.Search[m]
		if len(ps) == 0 {
			continue
		}
		var coords []string
		for _, p := range ps {
			coords = append(coords, fmt.Sprintf("%.1f,%.1f", x(float64(p.Rate)), y(p.P99)))
		}
		fmt.Fprintf(&b, `<polyline class="s%d line" points="%s" stroke-width="2" stroke-linejoin="round"/>`+"\n", i+1, strings.Join(coords, " "))
		for _, p := range ps {
			fill := fmt.Sprintf("f%d", i+1)
			if !p.Holds {
				fill = "hollow"
			}
			fmt.Fprintf(&b, `<circle class="%s s%d" cx="%.1f" cy="%.1f" r="4" stroke-width="2"/>`, fill, i+1, x(float64(p.Rate)), y(p.P99))
		}
		b.WriteString("\n")
		last := ps[len(ps)-1]
		ends = append(ends, endLabel{y(last.P99), modeLabel[m]})
	}
	sort.Slice(ends, func(i, j int) bool { return ends[i].y < ends[j].y })
	for i := 1; i < len(ends); i++ {
		if ends[i].y-ends[i-1].y < 16 {
			ends[i].y = ends[i-1].y + 16
		}
	}
	for _, e := range ends {
		fmt.Fprintf(&b, `<text class="t1 small" x="%.0f" y="%.1f">%s</text>`+"\n", left+pw+10, e.y+4, html.EscapeString(e.text))
	}
	fmt.Fprintf(&b, `<text class="t2 small" x="%.0f" y="%.0f">Filled: the rate held. Hollow: it did not.</text>`+"\n", left, h-26)
	if note != "" {
		fmt.Fprintf(&b, `<text class="t2 small" x="%.0f" y="%.0f">%s</text>`+"\n", left, h-10, html.EscapeString(note))
	}
	b.WriteString("</svg>\n")
	return b.String()
}
