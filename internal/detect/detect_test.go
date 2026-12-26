package detect

import (
	"math"
	"testing"
	"time"

	"taproot/internal/baseline"
)

var t0 = time.Date(2026, 12, 2, 5, 0, 0, 0, time.UTC)

// ser builds a series whose i-th value is in the bucket starting t0 + i × bucket.
func ser(component, signal, detail string, bucket int, vs ...float64) baseline.Series {
	s := baseline.Series{Component: component, Signal: signal, Detail: detail, BucketSeconds: bucket, Values: vs, Expected: len(vs)}
	for i := range vs {
		s.Times = append(s.Times, t0.Add(time.Duration(i*bucket)*time.Second))
	}
	return s
}

func base(component, signal, detail string, bucket int, mean, sd, p99 float64) baseline.Baseline {
	return baseline.Baseline{Component: component, Signal: signal, Detail: detail, BucketSeconds: bucket,
		Stats: baseline.Stats{N: 180, Mean: mean, StdDev: sd, P50: mean, P95: p99, P99: p99, Min: 0, Max: p99}}
}

func repeat(v float64, n int) []float64 {
	out := make([]float64, n)
	for i := range out {
		out[i] = v
	}
	return out
}

// Values from the frozen baseline of 2026-12-02 (decision 0010, task 2).
var (
	adCPU      = base("ad", "cpu_percent", "", 10, 25.8, 17.6, 80)
	lagFraud   = base("kafka", "consumer_lag", "fraud-detection", 10, 0.09, 0.15, 0.6)
	feLatency  = base("frontend", "latency_p95_ms", "", 60, 1215, 331, 2200)
	feRequests = base("frontend", "requests_per_sec", "", 60, 3.0, 0.47, 3.9)
	emailMem   = base("email", "memory_anon_mb", "", 10, 51, 0.6, 52)
)

func one(t *testing.T, got []Sick, component, signal, kind string) Finding {
	t.Helper()
	for _, s := range got {
		if s.Component != component {
			continue
		}
		for _, f := range s.Findings {
			if f.Signal == signal && f.Kind == kind {
				return f
			}
		}
	}
	t.Fatalf("no %s %s finding for %s in %+v", kind, signal, component, got)
	return Finding{}
}

// D1: one abnormal bucket is noise; three in a row is a fever starting at the first.
func TestPersistence(t *testing.T) {
	p := Defaults()
	if got := Detect([]baseline.Series{ser("ad", "cpu_percent", "", 10, 20, 300, 20, 20, 30)}, []baseline.Baseline{adCPU}, p); len(got) != 0 {
		t.Errorf("one spike: got %+v, want nothing", got)
	}
	if got := Detect([]baseline.Series{ser("ad", "cpu_percent", "", 10, 300, 300, 20, 300, 300, 20)}, []baseline.Baseline{adCPU}, p); len(got) != 0 {
		t.Errorf("two, normal, two: got %+v, want nothing", got)
	}
	got := Detect([]baseline.Series{ser("ad", "cpu_percent", "", 10, 20, 30, 20, 300, 350, 435, 400)}, []baseline.Baseline{adCPU}, p)
	f := one(t, got, "ad", "cpu_percent", KindLevel)
	if !f.Since.Equal(t0.Add(30*time.Second)) || f.Peak != 435 || f.Score < 9 {
		t.Errorf("finding = %+v; want since +30s, peak 435, score ≥ 9", f)
	}
	if !got[0].Since.Equal(f.Since) {
		t.Errorf("component since %v, want %v", got[0].Since, f.Since)
	}
}

// D2: lag's calm spread is tiny; the minimum spread keeps a lag of 3 from looking like a fever.
func TestMinimumSpread(t *testing.T) {
	p := Defaults()
	if got := Detect([]baseline.Series{ser("kafka", "consumer_lag", "fraud-detection", 10, repeat(3, 6)...)}, []baseline.Baseline{lagFraud}, p); len(got) != 0 {
		t.Errorf("lag 3: got %+v, want nothing", got)
	}
	got := Detect([]baseline.Series{ser("kafka", "consumer_lag", "fraud-detection", 10, repeat(60, 6)...)}, []baseline.Baseline{lagFraud}, p)
	if f := one(t, got, "kafka", "consumer_lag", KindLevel); f.Detail != "fraud-detection" || !f.Since.Equal(t0) {
		t.Errorf("finding = %+v", f)
	}
}

// D3: latency is only judged in minutes with enough requests.
func TestLatencyNeedsRequests(t *testing.T) {
	p := Defaults()
	lat := ser("frontend", "latency_p95_ms", "", 60, 5000, 5000, 5000)
	few := ser("frontend", "requests_per_sec", "", 60, 2.0/60, 2.0/60, 2.0/60)
	feQuiet := feRequests
	feQuiet.Mean, feQuiet.StdDev = 2.0/60, 0.01 // so the request rate itself isn't flagged here
	if got := Detect([]baseline.Series{lat, few}, []baseline.Baseline{feLatency, feQuiet}, p); len(got) != 0 {
		t.Errorf("2 requests a minute: got %+v, want nothing", got)
	}
	enough := ser("frontend", "requests_per_sec", "", 60, 5.0/60, 5.0/60, 5.0/60)
	feQuiet.Mean = 5.0 / 60
	got := Detect([]baseline.Series{lat, enough}, []baseline.Baseline{feLatency, feQuiet}, p)
	if f := one(t, got, "frontend", "latency_p95_ms", KindLevel); !f.Since.Equal(t0) {
		t.Errorf("finding = %+v", f)
	}
}

// D4: traffic is sick when it drops (and only then); CPU when it rises.
func TestTwoSided(t *testing.T) {
	p := Defaults()
	got := Detect([]baseline.Series{ser("frontend", "requests_per_sec", "", 60, 0, 0, 0)}, []baseline.Baseline{feRequests}, p)
	if f := one(t, got, "frontend", "requests_per_sec", KindLevel); f.Peak != 0 || f.Score > -4 {
		t.Errorf("finding = %+v; want peak 0, score ≤ -4", f)
	}
	if got := Detect([]baseline.Series{ser("ad", "cpu_percent", "", 10, repeat(0, 6)...)}, []baseline.Baseline{adCPU}, p); len(got) != 0 {
		t.Errorf("CPU at 0: got %+v, want nothing", got)
	}
	// More traffic is more demand, not a broken component: the demo's load generator switched
	// from ~3 to ~13 requests a second on its own (decision 0010, task 3).
	if got := Detect([]baseline.Series{ser("frontend", "requests_per_sec", "", 60, 14, 14, 14)}, []baseline.Baseline{feRequests}, p); len(got) != 0 {
		t.Errorf("requests up: got %+v, want nothing", got)
	}
}

// D5: a steady climb is a trend fever from where it left the normal range; flat noise and
// a tiny climb aren't.
func TestTrend(t *testing.T) {
	p := Defaults()
	var climb []float64
	for i := 0; i < 72; i++ { // 12 minutes of 10 s buckets, +1 MB a minute
		climb = append(climb, 51+float64(i)/6)
	}
	got := Detect([]baseline.Series{ser("email", "memory_anon_mb", "", 10, climb...)}, []baseline.Baseline{emailMem}, p)
	f := one(t, got, "email", "memory_anon_mb", KindTrend)
	// 51 + i/6 ≤ 52 up to i = 6, so the climb leaves the normal range at bucket 7.
	if !f.Since.Equal(t0.Add(70*time.Second)) {
		t.Errorf("trend since %v, want %v", f.Since, t0.Add(70*time.Second))
	}
	if !got[0].Since.Equal(t0.Add(70 * time.Second)) {
		t.Errorf("component since %v, want the trend's", got[0].Since)
	}

	var flat []float64
	for i := 0; i < 72; i++ {
		flat = append(flat, 51+0.6*math.Sin(float64(i)))
	}
	if got := Detect([]baseline.Series{ser("email", "memory_anon_mb", "", 10, flat...)}, []baseline.Baseline{emailMem}, p); len(got) != 0 {
		t.Errorf("flat noise: got %+v, want nothing", got)
	}

	var tiny []float64
	for i := 0; i < 72; i++ {
		tiny = append(tiny, 51.9+float64(i)*0.1/72)
	}
	if got := Detect([]baseline.Series{ser("email", "memory_anon_mb", "", 10, tiny...)}, []baseline.Baseline{emailMem}, p); len(got) != 0 {
		t.Errorf("tiny climb: got %+v, want nothing", got)
	}
}

// D5a: a big service drifting by a percent or two isn't leaking. The numbers are flagd-ui's from
// 2026-12-25, which opened a false incident (decision 0010, task 8).
func TestTrendIgnoresSmallDriftOfBigService(t *testing.T) {
	flagdUI := base("flagd-ui", "memory_anon_mb", "", 10, 137.02, 0.28, 137.7)
	var drift []float64
	for i := 0; i < 72; i++ {
		drift = append(drift, 137.05+float64(i)*2.2/72)
	}
	if got := Detect([]baseline.Series{ser("flagd-ui", "memory_anon_mb", "", 10, drift...)}, []baseline.Baseline{flagdUI}, Defaults()); len(got) != 0 {
		t.Errorf("1.6%% drift: got %+v, want nothing", got)
	}
}

// D5c: a process that settled above its baseline and then leaks is dated from where the leak
// starts, not from the start of the window (incident #22: 450 s before the leak was switched on).
func TestTrendAboveBaselineDatedFromTheBend(t *testing.T) {
	var vs []float64
	for i := 0; i < 90; i++ { // 15 minutes: flat at 54 MB for 5, then +1.5 MB a minute
		vs = append(vs, 54+0.2*math.Sin(float64(i))+math.Max(0, float64(i-30))*0.25)
	}
	f := one(t, Detect([]baseline.Series{ser("email", "memory_anon_mb", "", 10, vs...)}, []baseline.Baseline{emailMem}, Defaults()),
		"email", "memory_anon_mb", KindTrend)
	if d := f.Since.Sub(t0.Add(300 * time.Second)); d < -30*time.Second || d > 30*time.Second {
		t.Errorf("trend since %v, want within 30s of %v", f.Since, t0.Add(300*time.Second))
	}
}

// D5d: memory that dips and comes back isn't leaking, though it grew from the bottom of the dip.
// The numbers are the frontend's from 2026-12-25 (incident #25, a false alarm): 85.3 MB, down to
// 84.3, then a step up to 88.5, 3% above normal, and flat.
func TestTrendIgnoresReboundFromADip(t *testing.T) {
	frontend := base("frontend", "memory_anon_mb", "", 10, 85.81, 0.24, 86.5)
	perMinute := []float64{84.88, 84.6, 84.25, 84.25, 84.89, 85.24, 85.64, 87.24, 88.47, 88.47, 88.55, 88.57, 88.76, 88.57, 88.57}
	var vs []float64
	for _, v := range perMinute {
		vs = append(vs, repeat(v, 6)...)
	}
	if got := Detect([]baseline.Series{ser("frontend", "memory_anon_mb", "", 10, vs...)}, []baseline.Baseline{frontend}, Defaults()); len(got) != 0 {
		t.Errorf("rebound: got %+v, want nothing", got)
	}
}

// D5e: a heap that grows a step and stays there isn't leaking. The numbers are email's from
// 2026-12-25, minute by minute (incident #32, a false alarm): 7% above normal, then flat for 25
// minutes. The injected leaks were 19% to 35% above normal when they were switched off.
func TestTrendIgnoresHeapStep(t *testing.T) {
	email := base("email", "memory_anon_mb", "", 10, 53.04, 0.19, 53.9)
	var vs []float64
	for _, v := range []float64{54.11, 54.08, 54.06, 53.97, 54.01, 54.18, 54.07, 54.35, 55.12, 56.25, 56.9, 56.93, 56.76, 56.84, 56.75} {
		vs = append(vs, repeat(v, 6)...)
	}
	if got := Detect([]baseline.Series{ser("email", "memory_anon_mb", "", 10, vs...)}, []baseline.Baseline{email}, Defaults()); len(got) != 0 {
		t.Errorf("heap step: got %+v, want nothing", got)
	}
}

// D5b: memory sitting flat above its baseline isn't a fever. After a restart, processes settle
// at a different memory level than the long-running ones the baseline was learned from
// (decision 0010, task 3: six components, up to 2.4× their normal, all flat). Only a climb is.
func TestMemoryLevelIgnored(t *testing.T) {
	flat := ser("email", "memory_anon_mb", "", 10, repeat(120, 72)...)
	if got := Detect([]baseline.Series{flat}, []baseline.Baseline{emailMem}, Defaults()); len(got) != 0 {
		t.Errorf("flat at 120 MB against normal 51: got %+v, want nothing", got)
	}
}

// D6: no baseline for a signal (a container started after it was learned): skipped.
func TestNoBaseline(t *testing.T) {
	got := Detect([]baseline.Series{ser("new-thing", "cpu_percent", "", 10, repeat(500, 6)...)}, []baseline.Baseline{adCPU}, Defaults())
	if len(got) != 0 {
		t.Errorf("got %+v, want nothing", got)
	}
}

// D7: findings group by component, which takes the earliest since; components come in order
// of since.
func TestGroupingAndOrder(t *testing.T) {
	adLater := ser("ad", "cpu_percent", "", 10, 20, 20, 20, 300, 300, 300)
	adGone := ser("ad", "requests_per_sec", "", 60, 0, 0) // stopped answering from t0
	lagEarly := ser("kafka", "consumer_lag", "fraud-detection", 10, 0, 60, 60, 60, 60, 60) // 0 is normal: Since stays at +10s
	got := Detect([]baseline.Series{adLater, adGone, lagEarly},
		[]baseline.Baseline{adCPU, base("ad", "requests_per_sec", "", 60, 1, 0.2, 1.5), lagFraud}, Defaults())
	if len(got) != 2 || got[0].Component != "ad" || got[1].Component != "kafka" {
		t.Fatalf("got %+v; want ad (since t0, requests) then kafka (since +10s)", got)
	}
	if len(got[0].Findings) != 2 || !got[0].Since.Equal(t0) || !got[1].Since.Equal(t0.Add(10*time.Second)) {
		t.Errorf("got %+v", got)
	}
}

// L1: a signal that builds up (Kafka lag) is sick from where it left its normal range, not
// from where it crossed the 4-spread bar. Live: kafkaQueueProblems at 07:19 UTC; the lag
// crossed the bar at 07:21:40, 2m40s after fraud-detection slowed (decision 0010, task 4).
func TestSinceIsWhereItLeftNormal(t *testing.T) {
	got := Detect([]baseline.Series{ser("kafka", "consumer_lag", "fraud-detection", 10, 0, 0, 2, 8, 15, 30, 60, 90)},
		[]baseline.Baseline{lagFraud}, Defaults())
	f := one(t, got, "kafka", "consumer_lag", KindLevel)
	// The bar is 0.09 + 4 × 5 ≈ 20: the run is 30, 60, 90 (from +50s). Above p99 (0.6) from 2 (+20s).
	if !f.Since.Equal(t0.Add(20*time.Second)) || f.Peak != 90 {
		t.Errorf("finding = %+v; want since +20s (where it left normal), peak 90", f)
	}
}

// L2: a normal reading just before the run stops the backtrack.
func TestBacktrackStopsAtNormal(t *testing.T) {
	got := Detect([]baseline.Series{ser("kafka", "consumer_lag", "fraud-detection", 10, 2, 8, 0.3, 30, 60, 90)},
		[]baseline.Baseline{lagFraud}, Defaults())
	if f := one(t, got, "kafka", "consumer_lag", KindLevel); !f.Since.Equal(t0.Add(30 * time.Second)) {
		t.Errorf("since %v; want +30s (0.3 before the run is normal)", f.Since)
	}
}

// L3: for traffic, which is sick when it drops, outside normal means below the frozen min.
func TestBacktrackDownOnly(t *testing.T) {
	b := feRequests
	b.Min = 2.2
	got := Detect([]baseline.Series{ser("frontend", "requests_per_sec", "", 60, 3, 2.9, 1.5, 0, 0)},
		[]baseline.Baseline{b}, Defaults())
	// The bar is 3 - 4 × 0.47 = 1.12: the run is 0, 0 (from +3m). 1.5 is under min 2.2 (from +2m).
	if f := one(t, got, "frontend", "requests_per_sec", KindLevel); !f.Since.Equal(t0.Add(2 * time.Minute)) {
		t.Errorf("since %v; want +2m (where it dropped below min)", f.Since)
	}
}

// Until is the end of the last abnormal bucket: a fever over by the end of the window still
// shows (the window looks back), but its Until says it's over (decision 0010, task 5).
func TestUntil(t *testing.T) {
	got := Detect([]baseline.Series{ser("kafka", "consumer_lag", "fraud-detection", 10, 0, 60, 60, 60, 60, 0, 0, 0)},
		[]baseline.Baseline{lagFraud}, Defaults())
	f := one(t, got, "kafka", "consumer_lag", KindLevel)
	if !f.Until.Equal(t0.Add(50*time.Second)) || !got[0].Until.Equal(f.Until) {
		t.Errorf("until %v (component %v); want +50s, the end of the last 60", f.Until, got[0].Until)
	}
	var climb []float64
	for i := 0; i < 72; i++ {
		climb = append(climb, 51+float64(i)/6)
	}
	got = Detect([]baseline.Series{ser("email", "memory_anon_mb", "", 10, climb...)}, []baseline.Baseline{emailMem}, Defaults())
	if f := one(t, got, "email", "memory_anon_mb", KindTrend); !f.Until.Equal(t0.Add(720 * time.Second)) {
		t.Errorf("trend until %v; want the end of the window, +12m", f.Until)
	}
}

// episodes builds an ad cpu series from (value, buckets) pieces, 10 s buckets.
func episodes(pieces ...[2]float64) baseline.Series {
	var vs []float64
	for _, p := range pieces {
		vs = append(vs, repeat(p[0], int(p[1]))...)
	}
	return ser("ad", "cpu_percent", "", 10, vs...)
}

// E1: two fevers with 5+ minutes of normal between them are two episodes; the finding is the
// latest one, whole: its start, its peak and its end. Live: the ad drill's incident #7 took the
// start (01:07:20) and peak of an earlier test episode, already closed as #6 (decision 0010, task 7).
func TestLatestEpisode(t *testing.T) {
	s := episodes([2]float64{400, 3}, [2]float64{20, 31}, [2]float64{300, 3}, [2]float64{20, 2}) // A at 0, B at +340s
	f := one(t, Detect([]baseline.Series{s}, []baseline.Baseline{adCPU}, Defaults()), "ad", "cpu_percent", KindLevel)
	if !f.Since.Equal(t0.Add(340*time.Second)) || f.Peak != 300 || !f.Until.Equal(t0.Add(370*time.Second)) {
		t.Errorf("finding = since %v peak %v until %v; want B: since +340s, peak 300, until +370s", f.Since, f.Peak, f.Until)
	}
}

// E2: a dip shorter than the gap doesn't split a fever: one episode from A's start to B's end,
// with the larger peak. The timing order needs a cause's true start (a Kafka flood can dip).
func TestDipKeepsOneEpisode(t *testing.T) {
	s := episodes([2]float64{450, 3}, [2]float64{20, 6}, [2]float64{300, 3}, [2]float64{20, 2}) // A at 0, B at +90s
	f := one(t, Detect([]baseline.Series{s}, []baseline.Baseline{adCPU}, Defaults()), "ad", "cpu_percent", KindLevel)
	if !f.Since.Equal(t0) || f.Peak != 450 || !f.Until.Equal(t0.Add(120*time.Second)) {
		t.Errorf("finding = since %v peak %v until %v; want since t0, peak 450, until +120s", f.Since, f.Peak, f.Until)
	}
}

// E3: A, a dip, B is one episode; 6 minutes later C is the next, and the one reported. Its
// backtrack doesn't reach back into B, even through readings above p99.
func TestThirdEpisodeAfterGap(t *testing.T) {
	s := episodes([2]float64{400, 3}, [2]float64{20, 3}, [2]float64{400, 3}, [2]float64{90, 36}, [2]float64{350, 3})
	// 90 is above p99 (80) but under the bar (25.8 + 4 × 17.6 = 96.2): outside normal, not abnormal.
	f := one(t, Detect([]baseline.Series{s}, []baseline.Baseline{adCPU}, Defaults()), "ad", "cpu_percent", KindLevel)
	cStart := t0.Add(300 * time.Second)
	if f.Since.Before(t0.Add(90*time.Second)) || f.Since.After(cStart) || f.Peak != 350 {
		t.Errorf("finding = since %v peak %v; want C (peak 350), since after B's end (+90s) and at or before +450s", f.Since, f.Peak)
	}
}

// E4: a single fever is reported as before (D1, L1-L3 and TestUntil cover the details).
func TestSingleEpisodeUnchanged(t *testing.T) {
	s := episodes([2]float64{20, 5}, [2]float64{300, 4}, [2]float64{20, 5})
	f := one(t, Detect([]baseline.Series{s}, []baseline.Baseline{adCPU}, Defaults()), "ad", "cpu_percent", KindLevel)
	if !f.Since.Equal(t0.Add(50*time.Second)) || !f.Until.Equal(t0.Add(90*time.Second)) || f.Peak != 300 {
		t.Errorf("finding = %+v; want since +50s, until +90s, peak 300", f)
	}
}
