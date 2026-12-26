package detect

import (
	"testing"
	"time"

	"taproot/internal/baseline"
)

// at makes a series starting at t0 + start, one value per bucket.
func at(component, signal string, bucket int, start time.Duration, vs ...float64) baseline.Series {
	s := baseline.Series{Component: component, Signal: signal, BucketSeconds: bucket, Values: vs}
	for i := range vs {
		s.Times = append(s.Times, t0.Add(start+time.Duration(i*bucket)*time.Second))
	}
	return s
}

// U1, U2: a component there from the window's start isn't warming up; one whose data starts
// 3 minutes in is, from its first bucket. requests_per_sec doesn't count: empty minutes are
// filled with 0 from the start, so it looks present before the service existed.
func TestWarmingUp(t *testing.T) {
	series := []baseline.Series{
		at("ad", "cpu_percent", 10, 0, 20, 20, 20),
		at("fraud-detection", "cpu_percent", 10, 3*time.Minute, 200, 200, 200),
		at("fraud-detection", "requests_per_sec", 60, 0, 0, 0, 0, 1),
	}
	warm := WarmingUp(series, t0)
	if _, ok := warm["ad"]; ok {
		t.Errorf("ad warming up: %v; want not", warm)
	}
	if first, ok := warm["fraud-detection"]; !ok || !first.Equal(t0.Add(3*time.Minute)) {
		t.Errorf("fraud-detection first seen %v, %v; want t0+3m", first, ok)
	}
	// A bucket's worth of lateness is just alignment, not a new component.
	if w := WarmingUp([]baseline.Series{at("ad", "cpu_percent", 10, 10*time.Second, 20)}, t0); len(w) != 0 {
		t.Errorf("one bucket late: %v; want nothing warming up", w)
	}
}

// W1: a warming-up component loses its first WarmUp of buckets from every signal, traffic
// included, before anything is judged. Others are untouched, and a series left with nothing
// stays in the list, empty, so its component is still counted as watched.
func TestTrimWarmingUp(t *testing.T) {
	first := t0.Add(3 * time.Minute)
	series := []baseline.Series{
		at("ad", "cpu_percent", 10, 0, 20, 20, 20),
		at("fraud-detection", "cpu_percent", 60, 3*time.Minute, 300, 300, 300, 300, 300, 10, 10), // t0+3m .. t0+9m
		at("fraud-detection", "requests_per_sec", 60, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1),              // t0 .. t0+8m
		at("fraud-detection", "latency_p95_ms", 60, 3*time.Minute, 900),                          // only in warm-up
	}
	got := TrimWarmingUp(series, map[string]time.Time{"fraud-detection": first}, 5*time.Minute)
	if len(got) != 4 {
		t.Fatalf("got %d series; want all 4 kept", len(got))
	}
	if len(got[0].Values) != 3 {
		t.Errorf("ad trimmed to %v; want untouched", got[0].Values)
	}
	cut := first.Add(5 * time.Minute)
	for _, s := range got[1:] {
		for _, ts := range s.Times {
			if ts.Before(cut) {
				t.Errorf("%s/%s kept bucket %v; want none before %v", s.Component, s.Signal, ts, cut)
			}
		}
	}
	if v := got[1].Values; len(v) != 2 || v[0] != 10 {
		t.Errorf("fraud-detection cpu = %v; want [10 10] (the burst cut)", v)
	}
	if v := got[2].Values; len(v) != 1 {
		t.Errorf("fraud-detection requests = %v; want only t0+8m", v)
	}
	if len(got[3].Values) != 0 || len(got[3].Times) != 0 {
		t.Errorf("fraud-detection latency = %v; want empty", got[3].Values)
	}
	if len(series[1].Values) != 7 {
		t.Errorf("input changed: %v", series[1].Values)
	}
}

// After a restart, memory isn't judged for MemoryWarmUp; other signals and components still are.
func TestTrimRestarted(t *testing.T) {
	mem, cpu := ser("email", "memory_anon_mb", "", 60, repeat(40, 30)...), ser("email", "cpu_percent", "", 60, repeat(1, 30)...)
	other := ser("ad", "memory_anon_mb", "", 60, repeat(200, 30)...)
	got := TrimRestarted([]baseline.Series{mem, cpu, other}, map[string]time.Time{"email": t0.Add(2 * time.Minute)})
	if n := len(got[0].Values); n != 8 || !got[0].Times[0].Equal(t0.Add(22*time.Minute)) {
		t.Errorf("email memory keeps %d buckets, want the 8 from 20 minutes after the restart", n)
	}
	if len(got[1].Values) != 30 || len(got[2].Values) != 30 {
		t.Errorf("CPU keeps %d and ad's memory %d, want all 30", len(got[1].Values), len(got[2].Values))
	}
	if len(mem.Values) != 30 {
		t.Error("the input was changed")
	}
}
