// Package detect notices which components are sick and since when (M6 task 3,
// docs/decisions/0010): it compares recent signals with their frozen baselines.
//
// Two checks:
//   - level: a signal at least Z spreads from its normal mean, for several buckets in a row
//     (one bucket isn't enough: calm Java services spike to ~100% CPU for a single 10 s bucket);
//   - trend: memory climbing in a steady straight line, too slowly to look "very high" yet (a
//     leak). Design section 5: a frozen baseline alone can miss slow leaks; a trend check catches
//     them. Memory is judged only this way: its level after a restart differs from a
//     long-running process's, so a level check would cry wolf after every redeploy.
//
// Every finding has Since, the moment it started: the root-cause walk (task 4) needs the cause
// to have turned abnormal before its effects.
//
// Pure functions, no I/O; the statistics are written by hand (design section 6).
package detect

import (
	"math"
	"slices"
	"strings"
	"time"

	"taproot/internal/baseline"
)

// Finding kinds.
const (
	KindLevel = "level"
	KindTrend = "trend"
)

// Finding is one sick signal.
type Finding struct {
	Component, Signal, Detail string
	Kind                      string
	Since                     time.Time // start of the first bucket of the abnormal run (level), or of the climb (trend)
	Until                     time.Time // end of the last abnormal bucket (level), or of the window (trend): an incident is over once this is old
	Peak                      float64   // the most extreme value while abnormal (level); the latest value (trend)
	Mean, StdDev              float64   // the frozen normal it was compared with
	Score                     float64   // level: spreads from the mean at the peak (negative when below); trend: growth in spreads
}

// Sick is one component with at least one finding. Since is its earliest finding's.
type Sick struct {
	Component string
	Since     time.Time
	Until     time.Time // latest Until of its findings
	Findings  []Finding
}

// Params are the detector's rules. Defaults gives the ones decision 0010 (task 3) explains.
type Params struct {
	Z           float64            // spreads from the mean that count as abnormal
	Persist     map[int]int        // bucket seconds -> abnormal buckets in a row needed
	MinSpread   map[string]float64 // signal -> smallest spread used, whatever the baseline says
	DownOnly    map[string]bool    // signals that are sick when they drop, not when they rise (traffic)
	TrendOnly   map[string]bool    // signals judged only by the trend check, never by level (memory)
	MinRequests int                // a minute's latency or error % is judged only with this many requests
	EpisodeGap  time.Duration      // this long back in range ends an episode; a level finding reports the latest

	TrendSignals  map[string]bool // signals the trend check looks at
	TrendMinR2    float64         // how straight the climb must be
	TrendMinGrow  float64         // smallest growth over the window, in the signal's unit
	TrendMinSDs   float64         // smallest growth over the window, in baseline spreads
	TrendMinShare float64         // smallest growth over the window, and smallest end above normal, as a share of the normal mean
	TrendMinPoint int             // fewest buckets to fit a line through
}

// Defaults returns the rules used live. The minimum spreads exist because some calm signals
// barely move (Kafka lag's calm spread was 0.15 messages), which would make a lag of 1 look
// like a fever.
func Defaults() Params {
	return Params{
		Z:       4,
		Persist: map[int]int{10: 3, 60: 2},
		MinSpread: map[string]float64{
			"cpu_percent": 5, "memory_anon_mb": 1, "latency_p95_ms": 50, "error_pct": 5,
			"requests_per_sec": 0.05, "consumer_lag": 5, "messages_in_per_sec": 0.05,
		},
		// More requests or messages is more demand arriving, not a broken component: the demo's
		// load generator moves between ~3 and ~13 requests a second on its own (decision 0010,
		// task 3). Traffic that drops is a fault: something stopped answering or sending.
		DownOnly: map[string]bool{"requests_per_sec": true, "messages_in_per_sec": true},
		// A process's memory level depends on how long it has run: after a restart, six
		// components settled flat at up to 2.4× the baseline learned on long-running ones
		// (decision 0010, task 3). A leak is memory growing, which the trend check sees.
		TrendOnly:   map[string]bool{"memory_anon_mb": true},
		MinRequests: 3,
		// As long as it takes to close an incident (incident.Defaults().ResolveAfter, checked by
		// a test in cmd/engine): a shorter dip is the same fever, a longer one a new episode.
		EpisodeGap:   5 * time.Minute,
		TrendSignals: map[string]bool{"memory_anon_mb": true},
		TrendMinR2:   0.8,
		TrendMinGrow: 2,
		TrendMinSDs:  5,
		// A climb must grow this share of normal and end this far above it. Healthy processes grow
		// too: flagd-ui drifted up 1.5%, the frontend dipped and came back to 3% above, email's
		// heap grew a step to 7% above and stayed. Injected leaks went past 19% within 8 minutes,
		// and were caught as early at 10% as at 5% (decision 0010, tasks 8 and 9).
		TrendMinShare: 0.10,
		TrendMinPoint: 30,
	}
}

func key(component, signal, detail string) string {
	return component + "\x00" + signal + "\x00" + detail
}

// Detect returns the sick components in series, compared with bs, ordered by Since and then
// name. A series without a baseline (a component that appeared after it was learned) is
// skipped.
func Detect(series []baseline.Series, bs []baseline.Baseline, p Params) []Sick {
	normal := make(map[string]baseline.Baseline, len(bs))
	for _, b := range bs {
		normal[key(b.Component, b.Signal, b.Detail)] = b
	}
	// Requests per bucket, for judging latency and error % only where there was traffic.
	requests := map[string]map[time.Time]float64{}
	for _, s := range series {
		if s.Signal != "requests_per_sec" {
			continue
		}
		m := map[time.Time]float64{}
		for i, v := range s.Values {
			if i < len(s.Times) {
				m[s.Times[i]] = math.Round(v * float64(s.BucketSeconds))
			}
		}
		requests[s.Component] = m
	}

	var findings []Finding
	for _, s := range series {
		b, ok := normal[key(s.Component, s.Signal, s.Detail)]
		if !ok || len(s.Times) != len(s.Values) {
			continue
		}
		var judge func(i int) bool
		if s.Signal == "latency_p95_ms" || s.Signal == "error_pct" {
			reqs := requests[s.Component]
			judge = func(i int) bool { return reqs[s.Times[i]] >= float64(p.MinRequests) }
		}
		if !p.TrendOnly[s.Signal] {
			if f, ok := level(s, b, p, judge); ok {
				findings = append(findings, f)
			}
		}
		if p.TrendSignals[s.Signal] {
			if f, ok := trend(s, b, p); ok {
				findings = append(findings, f)
			}
		}
	}
	return group(findings)
}

// level finds the latest episode of a signal's fever. A run is Persist[bucket] abnormal buckets
// in a row (a bucket that can't be judged, with too little traffic, breaks a run like a normal
// one). Runs less than EpisodeGap apart are one episode: a Kafka flood that dips for a minute is
// one fever, and the timing order needs its true start. A longer quiet spell starts a new
// episode, and the latest is reported whole: its start, peak and end. Reporting the window's
// first run instead once dated a new incident from an earlier, closed one (decision 0010, task 7).
func level(s baseline.Series, b baseline.Baseline, p Params, judge func(int) bool) (Finding, bool) {
	spread := math.Max(b.StdDev, p.MinSpread[s.Signal])
	if spread <= 0 {
		spread = math.SmallestNonzeroFloat64
	}
	need := p.Persist[s.BucketSeconds]
	if need < 1 {
		need = 1
	}
	bucket := time.Duration(s.BucketSeconds) * time.Second
	z := func(i int) float64 { return (s.Values[i] - b.Mean) / spread }
	abnormal := func(i int) bool {
		if judge != nil && !judge(i) {
			return false
		}
		if p.DownOnly[s.Signal] {
			return z(i) <= -p.Z
		}
		return z(i) >= p.Z
	}
	// start: the first bucket of the latest episode's first run. floor: the bucket after the
	// previous episode's end, which the backtrack below mustn't cross.
	start, floor, prevEnd, run := -1, 0, -1, 0
	for i := range s.Values {
		if !abnormal(i) {
			run = 0
			continue
		}
		run++
		if run < need {
			continue
		}
		if run == need { // a new run
			first := i - need + 1
			if start < 0 || s.Times[first].Sub(s.Times[prevEnd].Add(bucket)) >= p.EpisodeGap {
				start, floor = first, prevEnd+1
			}
		}
		prevEnd = i
	}
	if start < 0 {
		return Finding{}, false
	}
	// Since is where the signal left its normal range, not where it crossed the bar: something
	// that builds up (Kafka lag) crosses the bar minutes after it started, and the root-cause
	// walk compares onsets (decision 0010, task 4). Step back through the readings just before
	// the run while they're still outside normal: above the frozen p99, or for traffic below the
	// frozen min. A reading that can't be judged stops the step back.
	outside := func(i int) bool {
		if judge != nil && !judge(i) {
			return false
		}
		if p.DownOnly[s.Signal] {
			return s.Values[i] < b.Min
		}
		return s.Values[i] > b.P99
	}
	since := start
	for since > floor && outside(since-1) {
		since--
	}
	f := Finding{Component: s.Component, Signal: s.Signal, Detail: s.Detail, Kind: KindLevel,
		Since: s.Times[since], Mean: b.Mean, StdDev: b.StdDev}
	for i := start; i < len(s.Values); i++ { // the episode's most extreme abnormal value, and its last
		if !abnormal(i) {
			continue
		}
		f.Until = s.Times[i].Add(bucket)
		if math.Abs(z(i)) > math.Abs(f.Score) {
			f.Peak, f.Score = s.Values[i], z(i)
		}
	}
	return f, true
}

// trend flags a steady, sizeable climb that ends above the normal range. Since is the bucket
// after the last one still at or below the frozen p99: where the climb left normal. A process
// that settled above the baseline after a restart has no such bucket; then it's the bend, where
// a flat stretch turns into the climb.
func trend(s baseline.Series, b baseline.Baseline, p Params) (Finding, bool) {
	n := len(s.Values)
	if n < p.TrendMinPoint {
		return Finding{}, false
	}
	slope, r2 := fitLine(s.Times, s.Values)
	growth := slope * s.Times[n-1].Sub(s.Times[0]).Seconds()
	last := s.Values[n-1]
	if r2 < p.TrendMinR2 || growth < p.TrendMinGrow || growth < p.TrendMinSDs*b.StdDev || growth < p.TrendMinShare*b.Mean ||
		last <= b.P99 || last < b.Mean*(1+p.TrendMinShare) {
		return Finding{}, false
	}
	since := -1
	for i := n - 1; i >= 0; i-- {
		if s.Values[i] <= b.P99 {
			since = i + 1
			break
		}
	}
	if since < 0 {
		since = bend(s.Values)
	}
	score := math.Inf(1)
	if b.StdDev > 0 {
		score = growth / b.StdDev
	}
	return Finding{Component: s.Component, Signal: s.Signal, Detail: s.Detail, Kind: KindTrend,
		Since: s.Times[since], Until: s.Times[n-1].Add(time.Duration(s.BucketSeconds) * time.Second),
		Peak: last, Mean: b.Mean, StdDev: b.StdDev, Score: score}, true
}

// bend returns the index where values turn from flat to climbing: the k for which "level until k,
// then a straight line" fits best (least squares). 0 when they climb all the way.
func bend(vs []float64) int {
	n := float64(len(vs))
	best, bestErr := 0, math.Inf(1)
	for k := 0; k < len(vs)-1; k++ {
		var sx, sy, sxx, sxy, syy float64
		for i, y := range vs {
			x := math.Max(0, float64(i-k))
			sx, sy, sxx, sxy, syy = sx+x, sy+y, sxx+x*x, sxy+x*y, syy+y*y
		}
		dxx, dxy, dyy := sxx-sx*sx/n, sxy-sx*sy/n, syy-sy*sy/n
		if dxx <= 0 {
			continue
		}
		if e := dyy - dxy*dxy/dxx; e < bestErr-1e-9 {
			best, bestErr = k, e
		}
	}
	return best
}

// fitLine is ordinary least squares of values against seconds since the first time: the
// slope (units per second) and R², the share of the values' variation the line explains
// (1 = a perfect line; 0 for a flat series).
func fitLine(ts []time.Time, vs []float64) (slope, r2 float64) {
	n := float64(len(vs))
	var sx, sy float64
	for i := range vs {
		sx += ts[i].Sub(ts[0]).Seconds()
		sy += vs[i]
	}
	mx, my := sx/n, sy/n
	var sxx, sxy, syy float64
	for i := range vs {
		dx, dy := ts[i].Sub(ts[0]).Seconds()-mx, vs[i]-my
		sxx += dx * dx
		sxy += dx * dy
		syy += dy * dy
	}
	if sxx == 0 || syy == 0 {
		return 0, 0
	}
	return sxy / sxx, sxy * sxy / (sxx * syy)
}

func group(findings []Finding) []Sick {
	by := map[string]*Sick{}
	var order []string
	for _, f := range findings {
		s, ok := by[f.Component]
		if !ok {
			s = &Sick{Component: f.Component, Since: f.Since, Until: f.Until}
			by[f.Component] = s
			order = append(order, f.Component)
		}
		s.Findings = append(s.Findings, f)
		if f.Until.After(s.Until) {
			s.Until = f.Until
		}
		if f.Since.Before(s.Since) {
			s.Since = f.Since
		}
	}
	out := make([]Sick, 0, len(order))
	for _, c := range order {
		s := *by[c]
		slices.SortStableFunc(s.Findings, func(a, b Finding) int { return a.Since.Compare(b.Since) })
		out = append(out, s)
	}
	slices.SortStableFunc(out, func(a, b Sick) int {
		if c := a.Since.Compare(b.Since); c != 0 {
			return c
		}
		return strings.Compare(a.Component, b.Component)
	})
	return out
}
