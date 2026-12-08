// File: bench/plot/main.go
// Author: Asifur Rahman
// Purpose: Turns raw BenchmarkStores output into a median table, a JSON summary and an SVG chart.

// Command plot reads BenchmarkStores and BenchmarkInserts output and writes, next
// to it, a markdown table, a JSON summary and an SVG line chart of
// throughput against cores, one line per store and one panel per scenario.
//
//	go run ./bench/plot -in bench/results/m2-stores.txt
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
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// A line of benchmark output, for example:
// BenchmarkStores/store=sharded/keys=many-keys-8  14584789  24.29 ns/op  0 B/op  0 allocs/op
var lineRE = regexp.MustCompile(`^Benchmark(?:Stores|Inserts)/store=(\w+)/keys=([\w-]+?)(?:-(\d+))?\s+\d+\s+([\d.]+) ns/op`)

type key struct {
	store, scenario string
	cpus            int
}

// Point is the summary of every run for one store, scenario and core count.
type Point struct {
	Store    string  `json:"store"`
	Scenario string  `json:"scenario"`
	CPUs     int     `json:"cpus"`
	Runs     int     `json:"runs"`
	MedianNs float64 `json:"median_ns_per_op"`
	MinNs    float64 `json:"min_ns_per_op"`
	MaxNs    float64 `json:"max_ns_per_op"`
	// Throughput is million Allow calls per second across all cores, from
	// the median: in a parallel benchmark ns/op is wall time per call.
	MopsPerSec float64 `json:"million_ops_per_sec"`
}

var (
	storeOrder    = []string{"global", "sharded", "syncmap"}
	scenarioOrder = []string{"hot-key", "many-keys", "new-keys"}
	storeLabel    = map[string]string{"global": "Global lock", "sharded": "Sharded (64)", "syncmap": "sync.Map"}
	scenarioLabel = map[string]string{"hot-key": "One hot key", "many-keys": "100,000 known keys", "new-keys": "A new key every request"}
)

func main() {
	in := flag.String("in", "bench/results/m2-stores.txt", "raw go test -bench output")
	note := flag.String("note", "", "one line under the chart, such as the machine")
	pCores := flag.Int("pcores", 0, "performance cores, marked on the chart if > 0")
	flag.Parse()

	points, err := summarize(*in)
	if err != nil {
		log.Fatal(err)
	}
	base := strings.TrimSuffix(*in, ".txt")
	must(writeJSON(base+".json", points))
	must(os.WriteFile(base+".md", []byte(table(points)), 0o644))
	must(os.WriteFile(base+".svg", []byte(chart(points, *note, *pCores)), 0o644))
	fmt.Printf("wrote %s.json, %s.md, %s.svg\n", base, base, base)
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func summarize(path string) ([]Point, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }() // read-only, so a close error loses nothing

	runs := map[key][]float64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		m := lineRE.FindStringSubmatch(sc.Text())
		if m == nil {
			continue
		}
		cpus := 1 // go test leaves off the -N suffix when GOMAXPROCS is 1
		if m[3] != "" {
			cpus, _ = strconv.Atoi(m[3])
		}
		ns, err := strconv.ParseFloat(m[4], 64)
		if err != nil {
			return nil, err
		}
		k := key{m[1], m[2], cpus}
		runs[k] = append(runs[k], ns)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return nil, fmt.Errorf("no BenchmarkStores lines in %s", path)
	}

	var points []Point
	for k, ns := range runs {
		sort.Float64s(ns)
		med := median(ns)
		points = append(points, Point{
			Store: k.store, Scenario: k.scenario, CPUs: k.cpus, Runs: len(ns),
			MedianNs: med, MinNs: ns[0], MaxNs: ns[len(ns)-1],
			MopsPerSec: 1e3 / med,
		})
	}
	sort.Slice(points, func(i, j int) bool {
		a, b := points[i], points[j]
		if a.Scenario != b.Scenario {
			return slices.Index(scenarioOrder, a.Scenario) < slices.Index(scenarioOrder, b.Scenario)
		}
		if a.Store != b.Store {
			return slices.Index(storeOrder, a.Store) < slices.Index(storeOrder, b.Store)
		}
		return a.CPUs < b.CPUs
	})
	return points, nil
}

func median(sorted []float64) float64 {
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func writeJSON(path string, points []Point) error {
	b, err := json.MarshalIndent(points, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// table renders one markdown table per scenario: rows are stores, columns
// are core counts, cells are median throughput with the ns/op range.
func table(points []Point) string {
	cpus := cpuList(points)
	var sb strings.Builder
	for _, scen := range scenarioOrder {
		if !slices.ContainsFunc(points, func(p Point) bool { return p.Scenario == scen }) {
			continue
		}
		fmt.Fprintf(&sb, "**%s** (million requests/sec, median; ns/op min to max below)\n\n", scenarioLabel[scen])
		sb.WriteString("| Store |")
		for _, c := range cpus {
			if c == 1 {
				sb.WriteString(" 1 core |")
			} else {
				fmt.Fprintf(&sb, " %d cores |", c)
			}
		}
		sb.WriteString("\n| --- |")
		for range cpus {
			sb.WriteString(" ---: |")
		}
		sb.WriteString("\n")
		for _, st := range storeOrder {
			fmt.Fprintf(&sb, "| %s |", storeLabel[st])
			for _, c := range cpus {
				p, ok := find(points, st, scen, c)
				if !ok {
					sb.WriteString(" |")
					continue
				}
				fmt.Fprintf(&sb, " **%.1f**<br>%.1f to %.1f ns |", p.MopsPerSec, p.MinNs, p.MaxNs)
			}
			sb.WriteString("\n")
		}
		sb.WriteString("\n")
	}
	return sb.String()
}

func find(points []Point, st, scen string, cpus int) (Point, bool) {
	for _, p := range points {
		if p.Store == st && p.Scenario == scen && p.CPUs == cpus {
			return p, true
		}
	}
	return Point{}, false
}

func cpuList(points []Point) []int {
	var cpus []int
	for _, p := range points {
		if !slices.Contains(cpus, p.CPUs) {
			cpus = append(cpus, p.CPUs)
		}
	}
	slices.Sort(cpus)
	return cpus
}

// chart draws one small multiple per scenario, side by side, each with its own y scale
// starting at zero (the scenarios differ several-fold, and a shared scale
// would flatten the hot-key panel). Colors are the first three slots of the
// reference categorical palette, which pass colorblind checks pairwise in
// light and dark. Lines are direct-labelled and there is a legend, so
// identity never rests on color alone.
func chart(points []Point, note string, pCores int) string {
	const (
		panelW, panelH = 340.0, 300.0
		labelW         = 104.0 // room right of each panel for its direct labels
		gap            = labelW + 48
		left, right    = 56.0, labelW
		top, bottom    = 92.0, 72.0
	)
	cpus := cpuList(points)
	maxCPU := float64(cpus[len(cpus)-1])
	panels := 0.0
	for _, scen := range scenarioOrder {
		if slices.ContainsFunc(points, func(p Point) bool { return p.Scenario == scen }) {
			panels++
		}
	}
	width := left + panels*panelW + (panels-1)*gap + right
	height := top + panelH + bottom

	var sb strings.Builder
	fmt.Fprintf(&sb, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %.0f %.0f" width="%.0f" height="%.0f" font-family="system-ui, -apple-system, Segoe UI, sans-serif" role="img" aria-labelledby="t d">`, width, height, width, height)
	sb.WriteString(`
<title id="t">Rate-limiter throughput against cores, per store</title>
<desc id="d">Million Allow calls per second, median of repeated runs, for the global-lock, sharded and sync.Map stores. Panels: every request for one key; requests spread over 100,000 existing keys; every request from a new key. The same numbers are in the table beside this chart.</desc>
<style>
  .bg{fill:#ffffff} .t1{fill:#191919} .t2{fill:#666666} .grid{stroke:#e6e6e6} .axis{stroke:#bdbdbd}
  .ring{stroke:#ffffff} .s1{stroke:#257de0} .s2{stroke:#f47230} .s3{stroke:#00b894}
  .f1{fill:#257de0} .f2{fill:#f47230} .f3{fill:#00b894} .line{fill:none}
  .band{fill:#f4f4f4}
  @media (prefers-color-scheme: dark){
    .bg{fill:#191919} .t1{fill:#efefef} .t2{fill:#9c9c9c} .grid{stroke:#2e2e2e} .axis{stroke:#555555}
    .ring{stroke:#191919} .s1{stroke:#338ced} .s2{stroke:#e76624} .s3{stroke:#00a888}
    .f1{fill:#338ced} .f2{fill:#e76624} .f3{fill:#00a888}
    .band{fill:#222222}
  }
  text{font-size:13px} .h{font-size:16px;font-weight:600} .ph{font-size:14px;font-weight:600} .small{font-size:12px}
</style>
`)
	fmt.Fprintf(&sb, `<rect class="bg" width="%.0f" height="%.0f"/>`+"\n", width, height)
	fmt.Fprintf(&sb, `<text class="t1 h" x="%.0f" y="26">Throughput as cores are added (higher is better)</text>`+"\n", left)

	// Legend, in series order.
	lx := left
	for i, st := range storeOrder {
		cls := fmt.Sprintf("s%d", i+1)
		fmt.Fprintf(&sb, `<line class="%s" x1="%.0f" y1="50" x2="%.0f" y2="50" stroke-width="2"/><circle class="f%d" cx="%.0f" cy="50" r="4"/>`, cls, lx, lx+20, i+1, lx+10)
		fmt.Fprintf(&sb, `<text class="t1" x="%.0f" y="54">%s</text>`+"\n", lx+26, html.EscapeString(storeLabel[st]))
		lx += 26 + float64(len(storeLabel[st]))*7.5 + 24
	}

	pi := -1
	for _, scen := range scenarioOrder {
		if !slices.ContainsFunc(points, func(p Point) bool { return p.Scenario == scen }) {
			continue
		}
		pi++
		x0 := left + float64(pi)*(panelW+gap)
		yMax := 0.0
		for _, p := range points {
			if p.Scenario == scen {
				yMax = math.Max(yMax, p.MopsPerSec)
			}
		}
		yTop, step := niceCeil(yMax)
		xPos := func(c float64) float64 { return x0 + (c-1)/(maxCPU-1)*panelW }
		yPos := func(v float64) float64 { return top + panelH - v/yTop*panelH }

		fmt.Fprintf(&sb, `<text class="t1 ph" x="%.0f" y="%.0f">%s</text>`+"\n", x0, top-14, scenarioLabel[scen])

		// Shade core counts past the performance cores: from there some
		// goroutines run on slower efficiency cores. The band starts halfway
		// to the next count, since pCores goroutines still fit on P cores.
		if pCores > 0 && float64(pCores) < maxCPU {
			bx := xPos(float64(pCores) + 0.5)
			fmt.Fprintf(&sb, `<rect class="band" x="%.1f" y="%.0f" width="%.1f" height="%.0f"/>`, bx, top, x0+panelW-bx, panelH)
			fmt.Fprintf(&sb, `<text class="t2 small" x="%.1f" y="%.0f">uses efficiency cores</text>`+"\n", bx+6, top+16)
		}

		for v := 0.0; v <= yTop+1e-9; v += step {
			y := yPos(v)
			fmt.Fprintf(&sb, `<line class="grid" x1="%.0f" y1="%.1f" x2="%.0f" y2="%.1f" stroke-width="1"/>`, x0, y, x0+panelW, y)
			fmt.Fprintf(&sb, `<text class="t2 small" x="%.0f" y="%.1f" text-anchor="end">%s</text>`+"\n", x0-8, y+4, trimFloat(v))
		}
		fmt.Fprintf(&sb, `<line class="axis" x1="%.0f" y1="%.0f" x2="%.0f" y2="%.0f" stroke-width="1"/>`+"\n", x0, top+panelH, x0+panelW, top+panelH)
		for _, c := range cpus {
			fmt.Fprintf(&sb, `<text class="t2 small" x="%.1f" y="%.0f" text-anchor="middle">%d</text>`, xPos(float64(c)), top+panelH+18, c)
		}
		fmt.Fprintf(&sb, `<text class="t2 small" x="%.0f" y="%.0f" text-anchor="middle">cores (GOMAXPROCS)</text>`+"\n", x0+panelW/2, top+panelH+38)
		if pi == 0 {
			fmt.Fprintf(&sb, `<text class="t2 small" transform="translate(16 %.0f) rotate(-90)" text-anchor="middle">million requests/sec</text>`+"\n", top+panelH/2)
		}

		type endLabel struct {
			y    float64
			text string
			cls  string
		}
		var ends []endLabel
		for i, st := range storeOrder {
			cls := fmt.Sprintf("s%d", i+1)
			var xs, ys []float64
			var coords []string
			var last Point
			for _, c := range cpus {
				p, ok := find(points, st, scen, c)
				if !ok {
					continue
				}
				x, y := xPos(float64(c)), yPos(p.MopsPerSec)
				xs, ys = append(xs, x), append(ys, y)
				coords = append(coords, fmt.Sprintf("%.1f,%.1f", x, y))
				last = p
			}
			fmt.Fprintf(&sb, `<polyline class="%s line" points="%s" stroke-width="2" stroke-linejoin="round"/>`+"\n", cls, strings.Join(coords, " "))
			for j := range xs {
				fmt.Fprintf(&sb, `<circle class="f%d ring" cx="%.1f" cy="%.1f" r="4" stroke-width="2"/>`, i+1, xs[j], ys[j])
			}
			sb.WriteString("\n")
			ends = append(ends, endLabel{yPos(last.MopsPerSec), fmt.Sprintf("%s %.1f", shortLabel(st), last.MopsPerSec), cls})
		}
		// Direct labels at the right end, nudged apart so they never overlap.
		sort.Slice(ends, func(i, j int) bool { return ends[i].y < ends[j].y })
		for i := 1; i < len(ends); i++ {
			if ends[i].y-ends[i-1].y < 16 {
				ends[i].y = ends[i-1].y + 16
			}
		}
		for _, e := range ends {
			fmt.Fprintf(&sb, `<text class="t1 small" x="%.0f" y="%.1f">%s</text>`+"\n", x0+panelW+10, e.y+4, html.EscapeString(e.text))
		}
	}

	if note != "" {
		fmt.Fprintf(&sb, `<text class="t2 small" x="%.0f" y="%.0f">%s</text>`+"\n", left, height-10, html.EscapeString(note))
	}
	sb.WriteString("</svg>\n")
	return sb.String()
}

func shortLabel(st string) string {
	switch st {
	case "global":
		return "global"
	case "sharded":
		return "sharded"
	default:
		return "sync.Map"
	}
}

// niceCeil rounds max up to a tidy axis top, with a gridline step of 1, 2 or
// 5 times a power of ten and at most 6 gridlines above zero.
func niceCeil(maxV float64) (top, step float64) {
	if maxV <= 0 {
		return 1, 0.2
	}
	mag := math.Pow(10, math.Floor(math.Log10(maxV))-1)
	for {
		for _, m := range []float64{1, 2, 5} {
			step = m * mag
			top = math.Ceil(maxV/step) * step
			if top/step <= 6 {
				return top, step
			}
		}
		mag *= 10
	}
}

func trimFloat(v float64) string {
	s := strconv.FormatFloat(v, 'f', 2, 64)
	s = strings.TrimRight(s, "0")
	return strings.TrimSuffix(s, ".")
}
