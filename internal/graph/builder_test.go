package graph

import (
	"context"
	"errors"
	"testing"
	"time"
)

type window struct{ from, to time.Time }

// fakeBuilder returns a Builder whose clock is advanced by hand, a record of every window it
// read, and switches to make reading or writing fail.
func fakeBuilder() (*Builder, *time.Time, *[]window, *error, *error, *[][]Edge) {
	now := t0
	var reads []window
	var readErr, writeErr error
	var written [][]Edge
	b := &Builder{
		Read: func(_ context.Context, from, to time.Time) ([]Edge, error) {
			reads = append(reads, window{from, to})
			if readErr != nil {
				return nil, readErr
			}
			return []Edge{{Source: "a", Target: "b", FirstSeen: from, LastSeen: to}}, nil
		},
		Write: func(_ context.Context, es []Edge) error {
			if writeErr != nil {
				return writeErr
			}
			written = append(written, es)
			return nil
		},
		Now:      func() time.Time { return now },
		Overlap:  2 * time.Minute,
		Backfill: time.Hour,
	}
	return b, &now, &reads, &readErr, &writeErr, &written
}

var t0 = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

// The first tick looks back Backfill; later ticks start Overlap before the last good one ended.
func TestBuilderWindows(t *testing.T) {
	b, now, reads, _, _, written := fakeBuilder()
	ctx := context.Background()

	if err := b.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(30 * time.Second)
	if err := b.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	want := []window{
		{t0.Add(-time.Hour), t0},
		{t0.Add(-2 * time.Minute), t0.Add(30 * time.Second)},
	}
	if len(*reads) != len(want) {
		t.Fatalf("reads = %v, want %v", *reads, want)
	}
	for i := range want {
		if !(*reads)[i].from.Equal(want[i].from) || !(*reads)[i].to.Equal(want[i].to) {
			t.Errorf("read %d = %v, want %v", i, (*reads)[i], want[i])
		}
	}
	if len(*written) != 2 {
		t.Errorf("wrote %d times, want 2", len(*written))
	}
}

// L1: a failed write doesn't move the start forward, so the next tick re-reads the same spans.
func TestBuilderRetriesAfterWriteFailure(t *testing.T) {
	b, now, reads, _, writeErr, _ := fakeBuilder()
	ctx := context.Background()

	if err := b.Tick(ctx); err != nil { // good tick ending at t0
		t.Fatal(err)
	}
	*writeErr = errors.New("postgres down")
	*now = now.Add(30 * time.Second)
	if err := b.Tick(ctx); err == nil {
		t.Fatal("tick with failing write returned nil")
	}
	*now = now.Add(5 * time.Minute)
	if err := b.Tick(ctx); err == nil {
		t.Fatal("tick with failing write returned nil")
	}
	*writeErr = nil
	*now = now.Add(30 * time.Second)
	if err := b.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	last := (*reads)[len(*reads)-1]
	if wantFrom := t0.Add(-2 * time.Minute); !last.from.Equal(wantFrom) {
		t.Errorf("after recovery read from %v, want %v (Overlap before the last good tick)", last.from, wantFrom)
	}
}

// A failed read is retried the same way.
func TestBuilderRetriesAfterReadFailure(t *testing.T) {
	b, now, reads, readErr, _, written := fakeBuilder()
	ctx := context.Background()

	*readErr = errors.New("clickhouse down")
	if err := b.Tick(ctx); err == nil {
		t.Fatal("tick with failing read returned nil")
	}
	*readErr = nil
	*now = now.Add(30 * time.Second)
	if err := b.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	last := (*reads)[len(*reads)-1]
	if wantFrom := now.Add(-time.Hour); !last.from.Equal(wantFrom) {
		t.Errorf("read from %v, want backfill start %v", last.from, wantFrom)
	}
	if len(*written) != 1 {
		t.Errorf("wrote %d times, want 1", len(*written))
	}
}

// No edges in the window means no write at all (Postgres isn't touched for nothing), and the
// tick still counts as good.
func TestBuilderNoEdges(t *testing.T) {
	b, now, reads, _, _, written := fakeBuilder()
	b.Read = func(_ context.Context, from, to time.Time) ([]Edge, error) {
		*reads = append(*reads, window{from, to})
		return nil, nil
	}
	ctx := context.Background()
	if err := b.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(30 * time.Second)
	if err := b.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if len(*written) != 0 {
		t.Errorf("wrote %d times, want 0", len(*written))
	}
	if from := (*reads)[1].from; !from.Equal(t0.Add(-2 * time.Minute)) {
		t.Errorf("second read from %v, want %v", from, t0.Add(-2*time.Minute))
	}
}
