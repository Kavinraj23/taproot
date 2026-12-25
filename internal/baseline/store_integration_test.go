//go:build integration

package baseline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"
)

// openStore opens a Store on a uniquely named schema and drops it afterwards.
// Run with: TAPROOT_GRAPH_DB_URL=postgres://taproot:taproot@localhost:5433/taproot go test -tags integration ./internal/baseline/
func openStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	url := os.Getenv("TAPROOT_GRAPH_DB_URL")
	if url == "" {
		t.Skip("TAPROOT_GRAPH_DB_URL not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	s, err := Open(ctx, Config{URL: url, Schema: fmt.Sprintf("baseline_it_%d", time.Now().UnixNano())})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if _, err := s.pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+s.ident()+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		s.Close()
	})
	if err := s.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	if err := s.EnsureSchema(ctx); err != nil {
		t.Fatalf("second EnsureSchema: %v", err)
	}
	return s, ctx
}

var from = time.Date(2026, 12, 2, 4, 20, 0, 0, time.UTC)

func sample() []Baseline {
	return []Baseline{
		{Component: "ad", Signal: "cpu_percent", BucketSeconds: 10,
			Stats: Stats{N: 180, Mean: 24.1, StdDev: 11.3, P50: 22, P95: 43, P99: 51.5, Min: 3, Max: 60}},
		{Component: "kafka", Signal: "consumer_lag", Detail: "fraud-detection", BucketSeconds: 10,
			Stats: Stats{N: 180, Mean: 3.2, StdDev: 2.1, P50: 3, P95: 7, P99: 9, Min: 0, Max: 11}},
	}
}

// P1: what's saved comes back the same, sorted by component, signal, detail.
func TestSaveAndActive(t *testing.T) {
	s, ctx := openStore(t)
	id, err := s.SaveSet(ctx, from, from.Add(30*time.Minute), "first calm baseline", sample())
	if err != nil {
		t.Fatalf("SaveSet: %v", err)
	}
	set, bs, err := s.Active(ctx)
	if err != nil {
		t.Fatalf("Active: %v", err)
	}
	if set.ID != id || !set.From.Equal(from) || !set.To.Equal(from.Add(30*time.Minute)) ||
		set.Note != "first calm baseline" || !set.Active || set.Created.IsZero() {
		t.Errorf("set = %+v (id %d)", set, id)
	}
	if !reflect.DeepEqual(bs, sample()) {
		t.Errorf("baselines:\n got  %+v\n want %+v", bs, sample())
	}
}

// P2: learning again freezes a new set; the old one is kept, no longer active.
func TestSecondSetBecomesActive(t *testing.T) {
	s, ctx := openStore(t)
	first, _ := s.SaveSet(ctx, from, from.Add(30*time.Minute), "one", sample())
	second, err := s.SaveSet(ctx, from.Add(time.Hour), from.Add(90*time.Minute), "two", sample()[:1])
	if err != nil {
		t.Fatalf("SaveSet: %v", err)
	}
	set, bs, err := s.Active(ctx)
	if err != nil || set.ID != second || len(bs) != 1 {
		t.Errorf("Active = %+v, %d baselines, %v; want set %d with 1", set, len(bs), err, second)
	}
	sets, err := s.Sets(ctx)
	if err != nil || len(sets) != 2 || sets[0].ID != second || sets[1].ID != first || sets[1].Active {
		t.Errorf("Sets = %+v, %v; want newest first, only the newest active", sets, err)
	}
}

// P3
func TestNoBaselineYet(t *testing.T) {
	s, ctx := openStore(t)
	if _, _, err := s.Active(ctx); !errors.Is(err, ErrNoBaseline) {
		t.Errorf("Active on an empty store = %v, want ErrNoBaseline", err)
	}
}
