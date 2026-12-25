//go:build integration

package store

import (
	"context"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"taproot/internal/baseline"
	"taproot/internal/model"
)

// openSignalStore opens a Store whose metrics and span tables both have unique names, so
// SignalSeries reads only this test's fixtures.
func openSignalStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	addr := os.Getenv("TAPROOT_CLICKHOUSE_ADDR")
	if addr == "" {
		t.Skip("TAPROOT_CLICKHOUSE_ADDR not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	n := time.Now().UnixNano()
	s, err := Open(ctx, Config{Addr: addr, User: "taproot", Password: "taproot", Database: "taproot",
		Table: fmt.Sprintf("metrics_sig_%d", n), SpanTable: fmt.Sprintf("spans_sig_%d", n)})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		for _, name := range []string{s.rollupView(), s.rollupTable(), s.table(),
			s.redView(), s.redTable(), s.traceIndexView(), s.traceIndexTable(), s.spanTable()} {
			if err := s.conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+name); err != nil {
				t.Errorf("drop %s: %v", name, err)
			}
		}
		s.Close()
	})
	if err := s.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	if err := s.EnsureSpanSchema(ctx); err != nil {
		t.Fatalf("EnsureSpanSchema: %v", err)
	}
	return s, ctx
}

// Minute-aligned, so bucket boundaries are predictable.
var sigBase = time.Now().UTC().Truncate(time.Minute).Add(-10 * time.Minute)

func at(offset time.Duration) time.Time { return sigBase.Add(offset) }

func metricPt(metric string, labels map[string]string, offset time.Duration, v float64) model.Point {
	return model.Point{Metric: metric, Labels: labels, Timestamp: at(offset), Value: v}
}

func seriesFor(t *testing.T, ss []baseline.Series, component, signal, detail string) baseline.Series {
	t.Helper()
	for _, s := range ss {
		if s.Component == component && s.Signal == signal && s.Detail == detail {
			return s
		}
	}
	t.Fatalf("no series %s/%s/%s among %d", component, signal, detail, len(ss))
	return baseline.Series{}
}

// sameTimes checks each value's bucket start, as offsets from sigBase.
func sameTimes(t *testing.T, name string, got baseline.Series, offsets ...time.Duration) {
	t.Helper()
	ok := len(got.Times) == len(offsets)
	for i := 0; ok && i < len(offsets); i++ {
		ok = got.Times[i].Equal(at(offsets[i]))
	}
	if !ok {
		t.Errorf("%s times = %v; want offsets %v from %v", name, got.Times, offsets, sigBase)
	}
}

func sameValues(t *testing.T, name string, got baseline.Series, wantBucket, wantExpected int, want ...float64) {
	t.Helper()
	ok := got.BucketSeconds == wantBucket && got.Expected == wantExpected && len(got.Values) == len(want)
	for i := 0; ok && i < len(want); i++ {
		ok = math.Abs(got.Values[i]-want[i]) < 1e-6
	}
	if !ok {
		t.Errorf("%s = bucket %ds, expected %d, values %v; want bucket %ds, expected %d, values %v",
			name, got.BucketSeconds, got.Expected, got.Values, wantBucket, wantExpected, want)
	}
}

// Q1 and Q3: 1-second metrics become 10 s buckets; Kafka lag adds up the group's topics first.
func TestSignalSeriesMetrics(t *testing.T) {
	s, ctx := openSignalStore(t)
	ad := map[string]string{"host": "docker-vm", "container": "ad"}
	lag := func(topic string) map[string]string {
		return map[string]string{"host": "docker-vm", "service": "kafka", "instance": "kafka", "group": "fraud-detection", "topic": topic}
	}
	if _, err := s.InsertNew(ctx, []model.Point{
		metricPt("container_cpu_percent", ad, 0, 10),
		metricPt("container_cpu_percent", ad, time.Second, 20), // bucket 0: avg 15
		metricPt("container_cpu_percent", ad, 25*time.Second, 30), // bucket 2: 30; buckets 1, 3-5 empty
		metricPt("container_memory_anon_bytes", ad, 0, 2*1048576), // 2 MB
		metricPt("container_cpu_percent", ad, 70*time.Second, 99),  // outside the window
		metricPt("kafka_consumergroup_lag", lag("orders"), 0, 4),
		metricPt("kafka_consumergroup_lag", lag("other"), 0, 2), // 6 at 0s
		metricPt("kafka_consumergroup_lag", lag("orders"), time.Second, 8), // 8 at 1s: bucket avg 7
		// More buckets, so the order they come back in is tested: the lag half of the Kafka
		// query once came back unsorted (decision 0010, task 4).
		metricPt("kafka_consumergroup_lag", lag("orders"), 10*time.Second, 20),
		metricPt("kafka_consumergroup_lag", lag("orders"), 20*time.Second, 30),
		metricPt("kafka_consumergroup_lag", lag("orders"), 30*time.Second, 40),
		metricPt("kafka_consumergroup_lag", lag("orders"), 40*time.Second, 50),
		metricPt("kafka_consumergroup_lag", lag("orders"), 50*time.Second, 60),
		metricPt("kafka_topic_messages_per_sec", map[string]string{"host": "docker-vm", "service": "kafka", "instance": "kafka", "topic": "orders"}, 0, 3),
	}); err != nil {
		t.Fatalf("InsertNew: %v", err)
	}
	ss, err := s.SignalSeries(ctx, sigBase, sigBase.Add(time.Minute))
	if err != nil {
		t.Fatalf("SignalSeries: %v", err)
	}
	sameValues(t, "ad cpu", seriesFor(t, ss, "ad", "cpu_percent", ""), 10, 6, 15, 30)
	sameTimes(t, "ad cpu", seriesFor(t, ss, "ad", "cpu_percent", ""), 0, 20*time.Second)
	sameTimes(t, "kafka lag", seriesFor(t, ss, "kafka", "consumer_lag", "fraud-detection"),
		0, 10*time.Second, 20*time.Second, 30*time.Second, 40*time.Second, 50*time.Second)
	sameValues(t, "ad anon", seriesFor(t, ss, "ad", "memory_anon_mb", ""), 10, 6, 2)
	sameValues(t, "kafka lag", seriesFor(t, ss, "kafka", "consumer_lag", "fraud-detection"), 10, 6, 7, 20, 30, 40, 50, 60)
	sameValues(t, "kafka in", seriesFor(t, ss, "kafka", "messages_in_per_sec", "orders"), 10, 6, 3)
}

// Q2: span signals per minute; an empty minute is 0 requests, but has no error % or latency.
func TestSignalSeriesSpans(t *testing.T) {
	s, ctx := openSignalStore(t)
	span := func(id, kind, status string, offset, dur time.Duration) model.Span {
		return model.Span{TraceID: "cccccccccccccccccccccccccccccccc", SpanID: id, Service: "checkout", Name: "op",
			Kind: kind, Start: at(offset), Duration: dur, Status: status}
	}
	if err := s.InsertSpans(ctx, []model.Span{
		span("0000000000000001", "server", "ok", 5*time.Second, 100*time.Millisecond),
		span("0000000000000002", "server", "error", 10*time.Second, 300*time.Millisecond), // minute 0: 2 requests, 1 error
		span("0000000000000003", "client", "ok", 12*time.Second, time.Second),             // not a request: left out
		span("0000000000000004", "consumer", "ok", 125*time.Second, 50*time.Millisecond),  // minute 2
	}); err != nil {
		t.Fatalf("InsertSpans: %v", err)
	}
	watch(t, s, ctx, 0, 180) // the agent measured all along, so the empty minute really was empty
	ss, err := s.SignalSeries(ctx, sigBase, sigBase.Add(3*time.Minute))
	if err != nil {
		t.Fatalf("SignalSeries: %v", err)
	}
	sameValues(t, "requests", seriesFor(t, ss, "checkout", "requests_per_sec", ""), 60, 3, 2.0/60, 0, 1.0/60)
	sameValues(t, "errors", seriesFor(t, ss, "checkout", "error_pct", ""), 60, 3, 50, 0)
	sameValues(t, "latency", seriesFor(t, ss, "checkout", "latency_p95_ms", ""), 60, 3, 300, 50)
	sameTimes(t, "requests", seriesFor(t, ss, "checkout", "requests_per_sec", ""), 0, time.Minute, 2*time.Minute)
	sameTimes(t, "latency", seriesFor(t, ss, "checkout", "latency_p95_ms", ""), 0, 2*time.Minute)
}

// watch stores one host metric a second, as a running agent does.
func watch(t *testing.T, s *Store, ctx context.Context, fromSec, toSec int) {
	t.Helper()
	var pts []model.Point
	for i := fromSec; i < toSec; i++ {
		pts = append(pts, metricPt("container_cpu_percent", map[string]string{"container": "x"}, time.Duration(i)*time.Second, 1))
	}
	if err := s.Insert(ctx, pts); err != nil {
		t.Fatalf("Insert: %v", err)
	}
}

// Q3: a minute the agent mostly didn't measure (the machine slept, the agent was down) says
// nothing about traffic: it's left out, not counted as 0 requests. The minute still running is
// kept, whatever it has so far.
func TestSignalSeriesUnwatchedMinutes(t *testing.T) {
	s, ctx := openSignalStore(t)
	var spans []model.Span
	for i, off := range []time.Duration{5 * time.Second, 65 * time.Second, 245 * time.Second} { // minutes 0, 1 and 4
		spans = append(spans, model.Span{TraceID: "cccccccccccccccccccccccccccccccc", SpanID: fmt.Sprintf("%016x", i+1), Service: "checkout",
			Name: "op", Kind: "server", Start: at(off), Duration: 100 * time.Millisecond, Status: "ok"})
	}
	if err := s.InsertSpans(ctx, spans); err != nil {
		t.Fatalf("InsertSpans: %v", err)
	}
	watch(t, s, ctx, 0, 80)    // minute 0 whole, 20 s of minute 1, then asleep through minute 2
	watch(t, s, ctx, 180, 250) // minute 3 whole and empty; minute 4 has just begun
	ss, err := s.SignalSeries(ctx, sigBase, sigBase.Add(250*time.Second))
	if err != nil {
		t.Fatalf("SignalSeries: %v", err)
	}
	reqs := seriesFor(t, ss, "checkout", "requests_per_sec", "")
	sameTimes(t, "requests", reqs, 0, 3*time.Minute, 4*time.Minute)
	sameValues(t, "requests", reqs, 60, 5, 1.0/60, 0, 1.0/60)
	sameTimes(t, "latency", seriesFor(t, ss, "checkout", "latency_p95_ms", ""), 0, 4*time.Minute)
}
