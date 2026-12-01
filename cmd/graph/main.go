// Command graph keeps the dependency graph in Postgres up to date from the spans in ClickHouse
// (M5, docs/decisions/0009). Every 30 seconds it reads the edges seen in recent spans and
// upserts them; see graph.Builder for the window rules.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"taproot/internal/graph"
	"taproot/internal/store"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	openCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	spans, err := store.Open(openCtx, store.Config{
		Addr:     envOr("TAPROOT_CLICKHOUSE_ADDR", "localhost:9000"),
		User:     envOr("TAPROOT_CLICKHOUSE_USER", "taproot"),
		Password: envOr("TAPROOT_CLICKHOUSE_PASSWORD", "taproot"),
		Database: "taproot",
	})
	if err != nil {
		log.Fatalf("%v", err)
	}
	defer spans.Close()

	g, err := graph.Open(openCtx, graph.Config{
		URL: envOr("TAPROOT_GRAPH_DB_URL", "postgres://taproot:taproot@localhost:5433/taproot"),
	})
	if err != nil {
		log.Fatalf("%v", err)
	}
	defer g.Close()
	if err := g.EnsureSchema(openCtx); err != nil {
		log.Fatalf("%v", err)
	}

	b := &graph.Builder{
		Read:     spans.SpanEdges,
		Write:    g.Upsert,
		Now:      time.Now,
		Overlap:  2 * time.Minute,
		Backfill: time.Hour,
	}
	log.Printf("graph: reading spans every 30s into Postgres (first read looks back %v)", b.Backfill)
	b.Run(ctx, 30*time.Second, log.Printf)
	log.Printf("graph stopped")
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
