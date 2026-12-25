package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"taproot/internal/baseline"
	"taproot/internal/detect"
	"taproot/internal/graph"
	"taproot/internal/incident"
	"taproot/internal/model"
)

var tickNow = time.Date(2026, 12, 2, 7, 25, 0, 0, time.UTC)

// fakeDeps: kafka lag high for the whole look-back (well past warm-up), fraud-detection's
// requests steady, and a graph saying fraud-detection reads from kafka.
func fakeDeps(applied *[]incident.Changes) tickDeps {
	from := tickNow.Add(-lookBack(15 * time.Minute))
	var lag baseline.Series
	lag = baseline.Series{Component: "kafka", Signal: "consumer_lag", Detail: "fraud-detection", BucketSeconds: 10}
	for t := from; t.Before(tickNow); t = t.Add(10 * time.Second) {
		v := 0.0
		if t.After(tickNow.Add(-5 * time.Minute)) {
			v = 900
		}
		lag.Values, lag.Times = append(lag.Values, v), append(lag.Times, t)
	}
	return tickDeps{
		complete: func(context.Context, time.Time) error { return nil },
		starts:   func(context.Context, time.Time, time.Time) (map[string]time.Time, error) { return nil, nil },
		baseline: func(context.Context) (baseline.Set, []baseline.Baseline, error) {
			return baseline.Set{ID: 4}, []baseline.Baseline{{Component: "kafka", Signal: "consumer_lag", Detail: "fraud-detection",
				BucketSeconds: 10, Stats: baseline.Stats{N: 100, Mean: 0.2, StdDev: 1.1, P50: 0, P95: 1, P99: 2, Max: 3}}}, nil
		},
		series: func(_ context.Context, f, to time.Time) ([]baseline.Series, error) {
			if !f.Equal(from) || !to.Equal(tickNow) {
				return nil, errors.New("asked for the wrong window")
			}
			return []baseline.Series{lag}, nil
		},
		edges: func(context.Context, time.Time) ([]graph.Edge, error) {
			return []graph.Edge{{Source: "kafka", Target: "fraud-detection", Via: graph.ViaConsume}}, nil
		},
		open: func(context.Context) ([]incident.Incident, error) { return nil, nil },
		apply: func(_ context.Context, ch incident.Changes) ([]int64, error) {
			*applied = append(*applied, ch)
			return []int64{1}, nil
		},
		example: func(_ context.Context, services []string, _, _ time.Time) (string, error) {
			return "trace-for-" + strings.Join(services, ","), nil // echoes what it was asked for
		},
		logs: func(_ context.Context, services []string, trace string, from, to time.Time) ([]model.LogEvidence, error) {
			return []model.LogEvidence{{Service: strings.Join(services, ","), TraceID: trace, First: from}}, nil
		},
	}
}

// T1: a cause opens an incident, with the example trace and the baseline filled in.
func TestTickOpens(t *testing.T) {
	var applied []incident.Changes
	ch, err := tick(context.Background(), fakeDeps(&applied), tickNow, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(applied) != 1 || len(ch.Open) != 1 {
		t.Fatalf("applied %+v; want one open", applied)
	}
	in := ch.Open[0]
	if in.Cause != "kafka" || in.BaselineSet != 4 || in.ExampleTrace != "trace-for-kafka" {
		t.Errorf("opened %+v; want kafka, baseline 4, example trace looked up for kafka (the cause; it explains nothing here)", in)
	}
}

// The incident keeps the matching logs, asked for by the services, trace and start it has. Kafka
// is the only sick component here, so its neighbour in the graph is asked as well. An
// update that finds none (raw logs are gone after 48 hours) keeps the ones it had.
func TestTickLogs(t *testing.T) {
	var applied []incident.Changes
	d := fakeDeps(&applied)
	ch, err := tick(context.Background(), d, tickNow, 15*time.Minute)
	if err != nil || len(ch.Open) != 1 {
		t.Fatalf("%+v, %v", ch, err)
	}
	in := ch.Open[0]
	if len(in.Logs) != 1 || in.Logs[0].Service != "kafka,fraud-detection" || in.Logs[0].TraceID != in.ExampleTrace || !in.Logs[0].First.Equal(in.StartedAt) {
		t.Errorf("logs %+v", in.Logs)
	}
	d.open = func(context.Context) ([]incident.Incident, error) { return []incident.Incident{in}, nil }
	d.logs = func(context.Context, []string, string, time.Time, time.Time) ([]model.LogEvidence, error) {
		return nil, nil
	}
	ch, err = tick(context.Background(), d, tickNow, 15*time.Minute)
	if err != nil || len(ch.Update) != 1 || len(ch.Update[0].Logs) != 1 {
		t.Errorf("after an empty lookup: %+v, %v; want the old line kept", ch.Update, err)
	}
	applied = nil
	d.logs = func(context.Context, []string, string, time.Time, time.Time) ([]model.LogEvidence, error) {
		return nil, errors.New("down")
	}
	if _, err := tick(context.Background(), d, tickNow, 15*time.Minute); err == nil || len(applied) != 0 {
		t.Errorf("logs down: err %v, applied %v", err, applied)
	}
}

// T2 and T3: nothing is stored when data or the baseline is missing; open incidents are
// left as they are, never closed for lack of data.
func TestTickFailures(t *testing.T) {
	var applied []incident.Changes
	d := fakeDeps(&applied)
	d.series = func(context.Context, time.Time, time.Time) ([]baseline.Series, error) {
		return nil, errors.New("clickhouse down")
	}
	if _, err := tick(context.Background(), d, tickNow, 15*time.Minute); err == nil || len(applied) != 0 {
		t.Errorf("clickhouse down: err %v, applied %v; want an error and nothing applied", err, applied)
	}
	d = fakeDeps(&applied)
	d.baseline = func(context.Context) (baseline.Set, []baseline.Baseline, error) {
		return baseline.Set{}, nil, baseline.ErrNoBaseline
	}
	if _, err := tick(context.Background(), d, tickNow, 15*time.Minute); !errors.Is(err, baseline.ErrNoBaseline) || len(applied) != 0 {
		t.Errorf("no baseline: err %v, applied %v", err, applied)
	}
	d = fakeDeps(&applied)
	d.edges = func(context.Context, time.Time) ([]graph.Edge, error) { return nil, errors.New("postgres down") }
	if _, err := tick(context.Background(), d, tickNow, 15*time.Minute); err == nil || len(applied) != 0 {
		t.Errorf("graph down: err %v, applied %v", err, applied)
	}
}

// Nothing sick and nothing open: no write at all.
func TestTickQuiet(t *testing.T) {
	var applied []incident.Changes
	d := fakeDeps(&applied)
	d.series = func(context.Context, time.Time, time.Time) ([]baseline.Series, error) { return nil, nil }
	if _, err := tick(context.Background(), d, tickNow, 15*time.Minute); err != nil || len(applied) != 0 {
		t.Errorf("quiet: err %v, applied %v; want no write", err, applied)
	}
}

// adStartup is ad's CPU over judge's look-back the way incident #5 saw it (decision 0010,
// task 6): ad starts 1 minute into the 15-minute window (6 into the look-back) with a 3-bucket
// start-up burst, calms down, and, if run is set, goes to 780% from 13 minutes into the
// look-back, after its warm-up (the adHighCpu flag).
func adStartup(run bool) (to time.Time, series []baseline.Series, normal []baseline.Baseline, runStart time.Time) {
	to = tickNow
	from := to.Add(-lookBack(15 * time.Minute))
	start, runStart := from.Add(6*time.Minute), from.Add(13*time.Minute)
	s := baseline.Series{Component: "ad", Signal: "cpu_percent", BucketSeconds: 10}
	for t := start; t.Before(to); t = t.Add(10 * time.Second) {
		v := 6.0
		switch {
		case t.Before(start.Add(30 * time.Second)):
			v = 300 // start-up burst, inside ad's first 5 minutes
		case run && !t.Before(runStart):
			v = 780
		}
		s.Values, s.Times = append(s.Values, v), append(s.Times, t)
	}
	normal = []baseline.Baseline{{Component: "ad", Signal: "cpu_percent", BucketSeconds: 10,
		Stats: baseline.Stats{N: 400, Mean: 19.2, StdDev: 18.1, P50: 15, P95: 60, P99: 98, Min: 1.2, Max: 250}}}
	return to, []baseline.Series{s}, normal, runStart
}

// W2: a start-up burst in ad's warm-up must not hide the real run 10 minutes later. Before the
// fix, the burst was the first abnormal run, was dropped as warm-up after detection, and the
// real run wasn't seen until the burst left the window (incident #5 opened 6.5 minutes late).
func TestJudgeStartupBurstThenRealRun(t *testing.T) {
	to, series, normal, runStart := adStartup(true)
	_, sick := judge(series, nil, normal, to, 15*time.Minute)
	if len(sick) != 1 || sick[0].Component != "ad" || len(sick[0].Findings) != 1 {
		t.Fatalf("sick = %+v; want ad with one finding", sick)
	}
	if f := sick[0].Findings[0]; f.Signal != "cpu_percent" || !f.Since.Equal(runStart) {
		t.Errorf("finding %s since %v; want cpu_percent since %v (the run, not the burst)", f.Signal, f.Since, runStart)
	}
}

// W3: the burst alone is still nothing.
func TestJudgeStartupBurstAlone(t *testing.T) {
	to, series, normal, _ := adStartup(false)
	if _, sick := judge(series, nil, normal, to, 15*time.Minute); len(sick) != 0 {
		t.Errorf("sick = %+v; want nothing (a start-up burst is warm-up)", sick)
	}
}

// W4: incident #7's shape. ad (there all along) had a test fever, was normal for 5+ minutes,
// then the drill's fever began: judge dates the drill's, not the earlier one (decision 0010, task 7).
func TestJudgeDatesTheCurrentEpisode(t *testing.T) {
	to := tickNow
	from := to.Add(-lookBack(15 * time.Minute))
	first, second := to.Add(-12*time.Minute), to.Add(-5*time.Minute)
	s := baseline.Series{Component: "ad", Signal: "cpu_percent", BucketSeconds: 10}
	for t := from; t.Before(to); t = t.Add(10 * time.Second) {
		v := 6.0
		if (!t.Before(first) && t.Before(first.Add(40*time.Second))) || !t.Before(second) {
			v = 400
		}
		s.Values, s.Times = append(s.Values, v), append(s.Times, t)
	}
	normal := []baseline.Baseline{{Component: "ad", Signal: "cpu_percent", BucketSeconds: 10,
		Stats: baseline.Stats{N: 400, Mean: 19.2, StdDev: 18.1, P50: 15, P95: 60, P99: 98, Min: 1.2, Max: 250}}}
	_, sick := judge([]baseline.Series{s}, nil, normal, to, 15*time.Minute)
	if len(sick) != 1 || !sick[0].Since.Equal(second) {
		t.Fatalf("sick = %+v; want ad since %v (the current episode)", sick, second)
	}
}

// An episode ends after as long a quiet spell as closes an incident, so the two can't drift.
func TestEpisodeGapMatchesResolveAfter(t *testing.T) {
	if g, r := detect.Defaults().EpisodeGap, incident.Defaults().ResolveAfter; g != r {
		t.Errorf("detect EpisodeGap %v, incident ResolveAfter %v; want equal", g, r)
	}
}

func TestAlertConfig(t *testing.T) {
	env := map[string]string{}
	get := func(k string) string { return env[k] }
	if _, on, err := alertConfig(get); on || err != nil {
		t.Errorf("nothing set: on %v, %v; want off", on, err)
	}
	env["TAPROOT_SMTP_ADDR"] = "mailpit:1025"
	if _, _, err := alertConfig(get); err == nil {
		t.Error("no recipient: want an error at start-up")
	}
	env["TAPROOT_ALERT_TO"] = "a@example.test, b@example.test"
	if e, on, err := alertConfig(get); !on || err != nil || len(e.To) != 2 {
		t.Errorf("got %+v, %v, %v", e, on, err)
	}
}
