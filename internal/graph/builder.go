package graph

import (
	"context"
	"fmt"
	"time"
)

// Builder keeps the graph up to date: every tick it reads the edges seen in recent spans and
// writes them to the graph.
//
// Each read starts Overlap before the end of the last tick that was written. Spans arrive late
// (the agent's buffer, the processor's batches), and a parent and its child can land seconds
// apart, so re-reading a little is how late ones get counted. Re-reading costs nothing in the
// graph: Upsert only widens an edge's seen range.
//
// A tick that fails (ClickHouse or Postgres down) doesn't move the start forward, so the next
// good tick covers the whole gap. The graph is frozen meanwhile, not lost: readers keep the last
// known graph (design section 5, "Postgres down").
type Builder struct {
	Read     func(ctx context.Context, from, to time.Time) ([]Edge, error)
	Write    func(ctx context.Context, edges []Edge) error
	Now      func() time.Time
	Overlap  time.Duration // how far each read reaches back before the last written one ended
	Backfill time.Duration // how far the first read reaches back

	written time.Time // end of the last window that was written; zero before the first
}

// Tick reads one window and writes its edges.
func (b *Builder) Tick(ctx context.Context) error {
	to := b.Now()
	from := to.Add(-b.Backfill)
	if !b.written.IsZero() {
		from = b.written.Add(-b.Overlap)
	}
	edges, err := b.Read(ctx, from, to)
	if err != nil {
		return fmt.Errorf("read edges %s..%s: %w", from.Format(time.RFC3339), to.Format(time.RFC3339), err)
	}
	if len(edges) > 0 {
		if err := b.Write(ctx, edges); err != nil {
			return fmt.Errorf("write %d edges: %w", len(edges), err)
		}
	}
	b.written = to
	return nil
}

// Run ticks now and then every interval until ctx is done, logging failed ticks.
func (b *Builder) Run(ctx context.Context, every time.Duration, logf func(string, ...any)) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := b.Tick(ctx); err != nil && ctx.Err() == nil {
			logf("graph: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
