package baseline

import (
	"math"
	"reflect"
	"testing"
)

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// B1: 1..20. Population sd of 1..n is sqrt((n²-1)/12). Nearest rank: p50 = 10th value,
// p95 = 19th, p99 = 20th.
func TestCompute(t *testing.T) {
	var vs []float64
	for i := 20; i >= 1; i-- { // unsorted on purpose
		vs = append(vs, float64(i))
	}
	got, ok := Compute(vs)
	if !ok {
		t.Fatal("Compute returned not ok")
	}
	want := Stats{N: 20, Mean: 10.5, StdDev: math.Sqrt(399.0 / 12), P50: 10, P95: 19, P99: 20, Min: 1, Max: 20}
	if got.N != want.N || !near(got.Mean, want.Mean) || !near(got.StdDev, want.StdDev) ||
		got.P50 != want.P50 || got.P95 != want.P95 || got.P99 != want.P99 || got.Min != want.Min || got.Max != want.Max {
		t.Errorf("Compute = %+v, want %+v", got, want)
	}
	if vs[0] != 20 {
		t.Error("Compute reordered the caller's slice")
	}
}

// B2
func TestComputeEdges(t *testing.T) {
	if _, ok := Compute(nil); ok {
		t.Error("Compute(nil) ok, want not ok")
	}
	got, ok := Compute([]float64{7})
	want := Stats{N: 1, Mean: 7, StdDev: 0, P50: 7, P95: 7, P99: 7, Min: 7, Max: 7}
	if !ok || got != want {
		t.Errorf("Compute([7]) = %+v, %v; want %+v", got, ok, want)
	}
}

func series(signal string, expected int, vs ...float64) Series {
	return Series{Component: "ad", Signal: signal, BucketSeconds: 10, Values: vs, Expected: expected}
}

// B3, B4
func TestLearn(t *testing.T) {
	calm := series("cpu_percent", 4, 20, 25, 30, 22)        // kept
	thin := series("memory_anon_mb", 10, 38, 38, 39, 38)    // 4 of 10 buckets: skipped
	spiky := series("latency_p95_ms", 4, 100, 110, 105, 900) // p95 900 > 5 × p50 105: suspicious
	zeros := series("error_pct", 4, 0, 0, 0, 3)             // p50 0: not judged, kept, no panic

	kept, skipped, suspicious := Learn([]Series{calm, thin, spiky, zeros}, 0.5)

	var keptNames []string
	for _, b := range kept {
		keptNames = append(keptNames, b.Signal)
	}
	if want := []string{"cpu_percent", "latency_p95_ms", "error_pct"}; !reflect.DeepEqual(keptNames, want) {
		t.Errorf("kept %v, want %v", keptNames, want)
	}
	if len(skipped) != 1 || skipped[0].Signal != "memory_anon_mb" {
		t.Errorf("skipped %+v, want only memory_anon_mb", skipped)
	}
	if len(suspicious) != 1 || suspicious[0].Signal != "latency_p95_ms" {
		t.Errorf("suspicious %+v, want only latency_p95_ms", suspicious)
	}
	if kept[0].Component != "ad" || kept[0].BucketSeconds != 10 || kept[0].N != 4 || kept[0].Max != 30 {
		t.Errorf("kept[0] = %+v", kept[0])
	}
}

// One garbage-collection spike in a calm window isn't suspicious: it sets the max, not the p95.
// Seen live: ad's CPU had median 20.6 and one 10 s bucket at 105 (docs/decisions/0010, task 2).
func TestLearnOneSpikeIsNotSuspicious(t *testing.T) {
	vs := make([]float64, 0, 20)
	for i := 0; i < 19; i++ {
		vs = append(vs, 20+float64(i%5))
	}
	vs = append(vs, 105)
	_, _, suspicious := Learn([]Series{series("cpu_percent", 20, vs...)}, 0.5)
	if len(suspicious) != 0 {
		t.Errorf("one spike in 20 buckets flagged as suspicious: %+v", suspicious)
	}
}

// A series with no values at all is skipped, not kept with zero stats.
func TestLearnEmpty(t *testing.T) {
	kept, skipped, _ := Learn([]Series{series("cpu_percent", 0)}, 0.5)
	if len(kept) != 0 || len(skipped) != 1 {
		t.Errorf("kept %d, skipped %d; want 0, 1", len(kept), len(skipped))
	}
}
