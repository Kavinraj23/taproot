// Package baseline learns and keeps the engine's frozen baselines (M6 task 2,
// docs/decisions/0010): what "normal" looks like for every signal of every component, learned
// once from a calm window chosen by hand, and never updated after.
//
// Frozen, not learning as it goes: a baseline that keeps learning slowly absorbs a problem. A
// leak growing a megabyte a minute would become the new normal and never be flagged (design
// section 5, Analysis).
package baseline

import (
	"math"
	"slices"
	"time"
)

// Stats summarises one signal's bucket values. The engine's statistics are written by hand
// (design section 6): population standard deviation, nearest-rank percentiles.
type Stats struct {
	N             int // buckets with a value
	Mean, StdDev  float64
	P50, P95, P99 float64
	Min, Max      float64
}

// Compute returns the statistics of vs, which it doesn't modify. ok is false for no values.
func Compute(vs []float64) (Stats, bool) {
	if len(vs) == 0 {
		return Stats{}, false
	}
	sorted := slices.Clone(vs)
	slices.Sort(sorted)
	var sum float64
	for _, v := range sorted {
		sum += v
	}
	mean := sum / float64(len(sorted))
	var sq float64
	for _, v := range sorted {
		sq += (v - mean) * (v - mean)
	}
	return Stats{
		N:      len(sorted),
		Mean:   mean,
		StdDev: math.Sqrt(sq / float64(len(sorted))),
		P50:    rank(sorted, 50),
		P95:    rank(sorted, 95),
		P99:    rank(sorted, 99),
		Min:    sorted[0],
		Max:    sorted[len(sorted)-1],
	}, true
}

// rank is the nearest-rank percentile of sorted values: the smallest value with at least p%
// of the values at or below it.
func rank(sorted []float64, p float64) float64 {
	r := int(math.Ceil(p / 100 * float64(len(sorted))))
	return sorted[max(r, 1)-1]
}

// Series is one signal of one component over a window, one value per bucket that had data.
// Expected is how many buckets the window holds, so coverage = len(Values) / Expected.
type Series struct {
	Component     string // graph node name: ad, kafka, checkout, ...
	Signal        string // cpu_percent, latency_p95_ms, consumer_lag, ...
	Detail        string // narrows the signal where a component has several: a consumer group, a topic
	BucketSeconds int
	Values        []float64
	Times         []time.Time // start of each value's bucket, parallel to Values (detection needs it; learning doesn't)
	Expected      int
}

// Baseline is one signal's frozen normal.
type Baseline struct {
	Component, Signal, Detail string
	BucketSeconds             int
	Stats
}

// SuspiciousRatio: a p95 this many times the median suggests something was wrong for a good
// part of the window (an incident lasts minutes, so it lifts the p95), or that the signal is
// too noisy to trust, so the person learning the baseline should look first. The max isn't
// used: in a calm window, one 10 s garbage-collection spike or one slow request on an idle
// service already puts it there (docs/decisions/0010, task 2).
const SuspiciousRatio = 5

// Learn turns series into baselines, keeping their order. A series with values in fewer than
// minCoverage of its buckets is skipped (too little data to call it normal). Kept baselines
// whose p95 is over SuspiciousRatio × their median are also returned in suspicious; a median
// of 0 isn't judged (error_pct is usually 0, and any error at all would trip the ratio).
func Learn(series []Series, minCoverage float64) (kept []Baseline, skipped []Series, suspicious []Baseline) {
	for _, s := range series {
		st, ok := Compute(s.Values)
		if !ok || s.Expected <= 0 || float64(len(s.Values)) < minCoverage*float64(s.Expected) {
			skipped = append(skipped, s)
			continue
		}
		b := Baseline{Component: s.Component, Signal: s.Signal, Detail: s.Detail, BucketSeconds: s.BucketSeconds, Stats: st}
		kept = append(kept, b)
		if st.P50 > 0 && st.P95 > SuspiciousRatio*st.P50 {
			suspicious = append(suspicious, b)
		}
	}
	return kept, skipped, suspicious
}
