// Command graph keeps the dependency graph in Postgres up to date from the spans in ClickHouse
// and the agent's open-connection points (M5, docs/decisions/0009). Every 30 seconds it reads
// the edges seen recently and upserts them; see graph.Builder for the window rules.
//
//	graph                                         # the service
//	graph -once -schema m5_proof_1 -backfill 30m  # one pass into a separate schema, then exit
//
// The one-pass form is how scripts/check-graph.sh proves the graph is learned, not entered:
// a blank schema, built from the data alone, must show the same arrows as the live one.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"taproot/internal/graph"
	"taproot/internal/store"
)

type options struct {
	once     bool          // one tick, then exit
	schema   string        // Postgres schema for the graph tables; "" means public
	backfill time.Duration // how far the first read looks back
}

func parseOptions(args []string) (options, error) {
	var o options
	fs := flag.NewFlagSet("graph", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.BoolVar(&o.once, "once", false, "read one window, write it, and exit")
	fs.StringVar(&o.schema, "schema", "", "Postgres schema for the graph tables (default public)")
	fs.DurationVar(&o.backfill, "backfill", time.Hour, "how far the first read looks back")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	if o.backfill < 0 {
		return o, errors.New("-backfill must not be negative")
	}
	return o, nil
}

func main() {
	o, err := parseOptions(os.Args[1:])
	if err != nil {
		log.Fatalf("usage: graph [-once] [-schema NAME] [-backfill DURATION]: %v", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	openCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	spans, err := store.Open(openCtx, store.Config{
		Addr:     envOr("TAPROOT_CLICKHOUSE_ADDR", "localhost:9000"),
		User:     envOr("TAPROOT_CLICKHOUSE_USER", "taproot"),
		Password: envOr("TAPROOT_CLICKHOUSE_PASSWORD", "taproot"),
		Database: "taproot",
		Table:    "metrics", // where the agent's tcp_connections points land
	})
	if err != nil {
		log.Fatalf("%v", err)
	}
	defer spans.Close()

	g, err := graph.Open(openCtx, graph.Config{
		URL:    envOr("TAPROOT_GRAPH_DB_URL", "postgres://taproot:taproot@localhost:5433/taproot"),
		Schema: o.schema,
	})
	if err != nil {
		log.Fatalf("%v", err)
	}
	defer g.Close()
	if err := g.EnsureSchema(openCtx); err != nil {
		log.Fatalf("%v", err)
	}

	b := &graph.Builder{
		Read:     readEdges(spans),
		Write:    g.Upsert,
		Now:      time.Now,
		Overlap:  2 * time.Minute,
		Backfill: o.backfill,
	}
	if o.once {
		if err := b.Tick(ctx); err != nil {
			log.Fatalf("graph: %v", err)
		}
		log.Printf("graph: one pass over the last %v done", o.backfill)
		return
	}
	log.Printf("graph: reading spans every 30s into Postgres (first read looks back %v)", b.Backfill)
	b.Run(ctx, 30*time.Second, log.Printf)
	log.Printf("graph stopped")
}

// readEdges reads both sources: spans (primary) and the agent's open-connection points (gaps).
// Either failing fails the tick, so the builder re-reads the whole window next time.
func readEdges(s *store.Store) func(ctx context.Context, from, to time.Time) ([]graph.Edge, error) {
	return func(ctx context.Context, from, to time.Time) ([]graph.Edge, error) {
		es, err := s.SpanEdges(ctx, from, to)
		if err != nil {
			return nil, err
		}
		cs, err := s.ConnectionEdges(ctx, from, to)
		if err != nil {
			return nil, err
		}
		return append(es, cs...), nil
	}
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
