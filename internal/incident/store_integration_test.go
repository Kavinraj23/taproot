//go:build integration

package incident

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"taproot/internal/detect"
	"taproot/internal/model"
	"taproot/internal/rootcause"
)

// openStore opens a Store on a uniquely named schema and drops it afterwards.
// Run with: TAPROOT_GRAPH_DB_URL=postgres://taproot:taproot@localhost:5433/taproot go test -tags integration ./internal/incident/
func openStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	url := os.Getenv("TAPROOT_GRAPH_DB_URL")
	if url == "" {
		t.Skip("TAPROOT_GRAPH_DB_URL not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	s, err := OpenStore(ctx, Config{URL: url, Schema: fmt.Sprintf("incident_it_%d", time.Now().UnixNano())})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	t.Cleanup(func() {
		if _, err := s.pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+s.ident()+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		s.Close()
	})
	for i := 0; i < 2; i++ {
		if err := s.EnsureSchema(ctx); err != nil {
			t.Fatalf("EnsureSchema #%d: %v", i+1, err)
		}
	}
	return s, ctx
}

func full() Incident {
	since := t0.Add(-30 * time.Second)
	return Incident{
		Cause: "kafka", StartedAt: since, LastSeen: t0, Confidence: rootcause.Medium,
		Reasons: []string{"fraud-detection turned sick within 30s of kafka: too close to call which came first"},
		Explains: []rootcause.Effect{{Component: "fraud-detection", Since: since.Add(-30 * time.Second),
			Path: []string{"fraud-detection", "kafka"}, Timing: rootcause.TooClose}},
		Findings: []detect.Finding{{Component: "kafka", Signal: "consumer_lag", Detail: "fraud-detection", Kind: detect.KindLevel,
			Since: since, Peak: 2121, Mean: 0.2, StdDev: 1.1, Score: 424.2}},
		ExampleTrace: "4bf92f3577b34da6a3ce929d0e0e4736",
		BaselineSet:  4,
		Logs: []model.LogEvidence{{Service: "checkout", Severity: "error", Body: "order \"7\" failed", TraceID: "abc",
			First: t0, Count: 3, Before: 1, OnTrace: true}},
	}
}

func mustApply(t *testing.T, s *Store, ctx context.Context, ch Changes) []int64 {
	t.Helper()
	ids, err := s.Apply(ctx, ch)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	return ids
}

func mustList(t *testing.T, s *Store, ctx context.Context, all bool) []Incident {
	t.Helper()
	ins, err := s.List(ctx, all)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	return ins
}

// P1: every field round-trips, the JSON ones included.
func TestOpenAndList(t *testing.T) {
	s, ctx := openStore(t)
	ids := mustApply(t, s, ctx, Changes{Open: []Incident{full()}})
	got := mustList(t, s, ctx, false)
	if len(ids) != 1 || len(got) != 1 {
		t.Fatalf("ids %v, listed %d; want 1 and 1", ids, len(got))
	}
	want := full()
	want.ID = ids[0]
	if !reflect.DeepEqual(got[0], want) {
		t.Errorf("listed\n %+v\nwant\n %+v", got[0], want)
	}
}

// P2 and P3: an update keeps the id; a close ends it and drops it from the open list.
func TestUpdateAndClose(t *testing.T) {
	s, ctx := openStore(t)
	id := mustApply(t, s, ctx, Changes{Open: []Incident{full()}})[0]
	in := mustList(t, s, ctx, false)[0]
	in.LastSeen, in.Confidence = t0.Add(time.Minute), rootcause.High
	mustApply(t, s, ctx, Changes{Update: []Incident{in}})
	got := mustList(t, s, ctx, false)
	if len(got) != 1 || got[0].ID != id || got[0].Confidence != rootcause.High || !got[0].LastSeen.Equal(t0.Add(time.Minute)) {
		t.Fatalf("after update %+v", got)
	}
	ended := got[0].LastSeen
	got[0].EndedAt = &ended
	mustApply(t, s, ctx, Changes{Close: []Incident{got[0]}})
	if open := mustList(t, s, ctx, false); len(open) != 0 {
		t.Errorf("open after close: %+v", open)
	}
	all := mustList(t, s, ctx, true)
	if len(all) != 1 || all[0].EndedAt == nil || !all[0].EndedAt.Equal(ended) {
		t.Errorf("all after close: %+v", all)
	}
	// A new episode of the same cause can open once the last one is closed.
	mustApply(t, s, ctx, Changes{Open: []Incident{full()}})
	if all := mustList(t, s, ctx, true); len(all) != 2 || all[0].ID == all[1].ID {
		t.Errorf("after reopening: %+v", all)
	}
}

// P4: two open incidents for one cause can't exist, even if two engines race.
func TestOneOpenPerCause(t *testing.T) {
	s, ctx := openStore(t)
	mustApply(t, s, ctx, Changes{Open: []Incident{full()}})
	if _, err := s.Apply(ctx, Changes{Open: []Incident{full()}}); err == nil {
		t.Error("second open incident for kafka stored; want an error")
	}
	if n := len(mustList(t, s, ctx, true)); n != 1 {
		t.Errorf("%d incidents stored; want 1 (the failed Apply changes nothing)", n)
	}
}
