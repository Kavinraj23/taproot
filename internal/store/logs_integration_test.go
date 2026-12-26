//go:build integration

package store

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"taproot/internal/model"
)

func openLogStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	addr := os.Getenv("TAPROOT_CLICKHOUSE_ADDR")
	if addr == "" {
		t.Skip("TAPROOT_CLICKHOUSE_ADDR not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	s, err := Open(ctx, Config{Addr: addr, User: "taproot", Password: "taproot", Database: "taproot",
		Table: "metrics_unused", LogTable: fmt.Sprintf("logs_it_%d", time.Now().UnixNano())})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+s.logTable()); err != nil {
			t.Error(err)
		}
		s.Close()
	})
	for i := 0; i < 2; i++ { // safe to repeat
		if err := s.EnsureLogSchema(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return s, ctx
}

func line(service, body string, sev int32, at time.Time, trace string) model.Log {
	names := map[int32]string{9: "info", 13: "warn", 17: "error"}
	l := model.Log{Service: service, Body: body, Severity: names[sev], SeverityNumber: sev, Time: at, TraceID: trace}
	l.ID = model.LogID(l, 0)
	return l
}

// D1: a resent batch, whole or in part, stores nothing twice.
func TestInsertNewLogsSkipsStored(t *testing.T) {
	s, ctx := openLogStore(t)
	a, b, c := line("cart", "one", 9, spanBase, ""), line("cart", "two", 9, spanBase, ""), line("ad", "three", 17, spanBase.Add(time.Minute), "")
	for i, step := range []struct {
		in   []model.Log
		want int
	}{{[]model.Log{a, b, a}, 2}, {[]model.Log{a, b}, 0}, {[]model.Log{b, c}, 1}} {
		n, err := s.InsertNewLogs(ctx, step.in)
		if err != nil || n != step.want {
			t.Fatalf("step %d: stored %d, %v; want %d", i+1, n, err, step.want)
		}
	}
	var rows uint64
	if err := s.conn.QueryRow(ctx, "SELECT count() FROM "+s.logTable()).Scan(&rows); err != nil || rows != 3 {
		t.Errorf("%d rows, %v; want 3", rows, err)
	}
}

// D2: evidence is what the incident brought, worst first, grouped by shape, with ordinary lines
// only from the example request.
func TestLogEvidence(t *testing.T) {
	s, ctx := openLogStore(t)
	t0 := spanBase
	const trace = "11111111111111111111111111111111"
	logs := []model.Log{
		line("checkout", "always noisy 1", 17, t0.Add(-5*time.Minute), ""),
		line("checkout", "always noisy 2", 17, t0.Add(time.Second), ""),
		line("checkout", "failed order 7f3a9b2c-aaaa-bbbb after 30 ms", 17, t0.Add(2*time.Second), trace),
		line("checkout", "failed order 11223344-cccc-dddd after 9 ms", 17, t0.Add(3*time.Second), ""),
		line("kafka", "queue is long", 13, t0.Add(4*time.Second), ""),
		line("kafka", "ordinary", 9, t0.Add(4*time.Second), ""),          // info, not on the trace: left out
		line("frontend", "placing order", 9, t0.Add(time.Second), trace), // info, on the trace: kept
		line("cart", "unrelated", 17, t0.Add(time.Second), ""),           // not asked for
		line("kafka", "too late", 17, t0.Add(20*time.Minute), ""),
	}
	if err := s.InsertLogs(ctx, logs); err != nil {
		t.Fatal(err)
	}
	got, err := s.LogEvidence(ctx, []string{"kafka", "checkout"}, trace, t0, t0.Add(time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	want := []model.LogEvidence{
		{Service: "checkout", Severity: "error", Body: logs[2].Body, TraceID: trace, First: logs[2].Time, Count: 2, OnTrace: true},
		{Service: "kafka", Severity: "warn", Body: "queue is long", First: logs[4].Time, Count: 1},
		{Service: "frontend", Severity: "info", Body: "placing order", TraceID: trace, First: logs[6].Time, Count: 1, OnTrace: true},
		{Service: "checkout", Severity: "error", Body: "always noisy 2", First: logs[1].Time, Count: 1, Before: 1},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d kinds %+v\nwant %d", len(got), got, len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("kind %d\n got %+v\nwant %+v", i, got[i], want[i])
		}
	}
	if got, _ := s.LogEvidence(ctx, []string{"kafka", "checkout"}, "", t0, t0.Add(time.Minute), 1); len(got) != 1 {
		t.Errorf("limit 1 returned %d", len(got))
	}
	if got, err := s.LogEvidence(ctx, nil, "", t0, t0.Add(time.Minute), 10); err != nil || got != nil {
		t.Errorf("nothing asked for: %v, %v", got, err)
	}
}

// D3: a service can show trouble without a warning. A new kind of info line written many times
// is evidence; one it always writes, or a new one written a few times, isn't.
func TestLogEvidenceNewInfoFlood(t *testing.T) {
	s, ctx := openLogStore(t)
	t0 := spanBase
	logs := []model.Log{line("accounting", "order details", 9, t0.Add(-5*time.Minute), "")}
	for i := 0; i < 12; i++ {
		at := t0.Add(time.Duration(i) * time.Second)
		logs = append(logs, line("accounting", "order details", 9, at, ""), line("accounting", "duplicate order, skipping", 9, at, ""))
	}
	logs = append(logs, line("accounting", "rebalanced", 9, t0.Add(time.Second), ""))
	if err := s.InsertLogs(ctx, logs); err != nil {
		t.Fatal(err)
	}
	got, err := s.LogEvidence(ctx, []string{"accounting"}, "", t0, t0.Add(time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Body != "duplicate order, skipping" || got[0].Count != 12 {
		t.Errorf("got %+v, want only the 12 new duplicate-order lines", got)
	}
}
