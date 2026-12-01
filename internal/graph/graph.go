// Package graph keeps Taproot's dependency graph in Postgres: which components talk to which,
// learned from what they do, never entered by hand (design section 5, Relationships; decision
// docs/decisions/0009).
//
// The graph is small and only says that an arrow exists and when it was seen. How busy, slow or
// failing a component is stays in ClickHouse (spans, RED rollups), where the root-cause engine
// reads it.
package graph

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Node kinds.
const (
	KindService  = "service"  // something that runs code and emits spans
	KindQueue    = "queue"    // a message broker, e.g. kafka
	KindDatabase = "database" // e.g. postgresql
	KindCache    = "cache"    // e.g. redis / valkey
)

// How the source talks to the target.
const (
	ViaCall    = "call"    // a request, e.g. HTTP or gRPC
	ViaPublish = "publish" // sends messages to a queue
	ViaConsume = "consume" // reads messages from a queue (the arrow points at the reader)
	ViaDB      = "db"      // queries a database or cache
	ViaTCP     = "tcp"     // has TCP connections open to it (detail: the port)
)

// Where an edge was learned.
const (
	OriginSpan       = "span"       // from stored spans (primary)
	OriginConnection = "connection" // from open network connections in /proc (gaps)
)

// Node is one component in the graph.
type Node struct {
	Name      string
	Kind      string
	FirstSeen time.Time
	LastSeen  time.Time
}

// Edge is one arrow: Source talks to Target, Via some way, seen between FirstSeen and LastSeen.
// Detail narrows Via where one pair can talk several ways (the topic, for publish and consume).
// The node kinds travel with the edge, so writing an edge also creates or updates its nodes.
type Edge struct {
	Source, SourceKind string
	Target, TargetKind string
	Via                string
	Detail             string
	Origin             string
	FirstSeen          time.Time
	LastSeen           time.Time
}

// Config says where the graph lives. Schema defaults to "public"; tests use their own.
type Config struct {
	URL    string // e.g. postgres://taproot:taproot@postgres:5432/taproot
	Schema string
}

// Store is a Postgres connection pool bound to one schema.
type Store struct {
	pool   *pgxpool.Pool
	schema string
}

// Open connects and checks the connection.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	pool, err := pgxpool.New(ctx, cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("postgres open: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres ping: %w", err)
	}
	schema := cfg.Schema
	if schema == "" {
		schema = "public"
	}
	return &Store{pool: pool, schema: schema}, nil
}

// Close releases the pool.
func (s *Store) Close() { s.pool.Close() }

func (s *Store) ident() string            { return pgx.Identifier{s.schema}.Sanitize() }
func (s *Store) table(name string) string { return pgx.Identifier{s.schema, name}.Sanitize() }

// EnsureSchema creates the schema and both tables. Safe to run on every start.
func (s *Store) EnsureSchema(ctx context.Context) error {
	ddl := []string{
		`CREATE SCHEMA IF NOT EXISTS ` + s.ident(),
		`CREATE TABLE IF NOT EXISTS ` + s.table("nodes") + ` (
    name       text PRIMARY KEY,
    kind       text NOT NULL,
    first_seen timestamptz NOT NULL,
    last_seen  timestamptz NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS ` + s.table("edges") + ` (
    source     text NOT NULL REFERENCES ` + s.table("nodes") + `(name),
    target     text NOT NULL REFERENCES ` + s.table("nodes") + `(name),
    via        text NOT NULL,
    detail     text NOT NULL DEFAULT '',
    origin     text NOT NULL,
    first_seen timestamptz NOT NULL,
    last_seen  timestamptz NOT NULL,
    PRIMARY KEY (source, target, via, detail, origin))`,
	}
	for _, q := range ddl {
		if _, err := s.pool.Exec(ctx, q); err != nil {
			return fmt.Errorf("graph schema: %w", err)
		}
	}
	return nil
}

// Upsert records edges and their nodes in one transaction. Writing what is already there only
// widens its seen range, so the same edge can be written any number of times (overlapping
// reads, restarts, late spans) without changing the graph.
//
// A node's kind only moves away from "service": a name first seen as a call target, then as a
// cache, becomes a cache, and stays one.
func (s *Store) Upsert(ctx context.Context, edges []Edge) error {
	if len(edges) == 0 {
		return nil
	}
	nodeSQL := `INSERT INTO ` + s.table("nodes") + ` AS n (name, kind, first_seen, last_seen)
VALUES ($1, $2, $3, $4)
ON CONFLICT (name) DO UPDATE SET
    kind       = CASE WHEN n.kind = '` + KindService + `' THEN EXCLUDED.kind ELSE n.kind END,
    first_seen = LEAST(n.first_seen, EXCLUDED.first_seen),
    last_seen  = GREATEST(n.last_seen, EXCLUDED.last_seen)`
	edgeSQL := `INSERT INTO ` + s.table("edges") + ` AS e
    (source, target, via, detail, origin, first_seen, last_seen)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (source, target, via, detail, origin) DO UPDATE SET
    first_seen = LEAST(e.first_seen, EXCLUDED.first_seen),
    last_seen  = GREATEST(e.last_seen, EXCLUDED.last_seen)`

	b := &pgx.Batch{}
	for _, e := range edges { // nodes first: edges reference them
		b.Queue(nodeSQL, e.Source, orService(e.SourceKind), e.FirstSeen, e.LastSeen)
		b.Queue(nodeSQL, e.Target, orService(e.TargetKind), e.FirstSeen, e.LastSeen)
	}
	for _, e := range edges {
		b.Queue(edgeSQL, e.Source, e.Target, e.Via, e.Detail, e.Origin, e.FirstSeen, e.LastSeen)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("graph upsert: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after Commit
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return fmt.Errorf("graph upsert: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("graph upsert: %w", err)
	}
	return nil
}

func orService(kind string) string {
	if kind == "" {
		return KindService
	}
	return kind
}

// Edges returns every edge seen at or after since, with its nodes' kinds, sorted by source,
// target, via, detail and origin. A zero since returns them all.
func (s *Store) Edges(ctx context.Context, since time.Time) ([]Edge, error) {
	rows, err := s.pool.Query(ctx, `
SELECT e.source, src.kind, e.target, dst.kind, e.via, e.detail, e.origin, e.first_seen, e.last_seen
FROM `+s.table("edges")+` e
JOIN `+s.table("nodes")+` src ON src.name = e.source
JOIN `+s.table("nodes")+` dst ON dst.name = e.target
WHERE e.last_seen >= $1
ORDER BY e.source, e.target, e.via, e.detail, e.origin`, since)
	if err != nil {
		return nil, fmt.Errorf("graph edges: %w", err)
	}
	es, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Edge, error) {
		var e Edge
		err := r.Scan(&e.Source, &e.SourceKind, &e.Target, &e.TargetKind, &e.Via, &e.Detail,
			&e.Origin, &e.FirstSeen, &e.LastSeen)
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("graph edges: %w", err)
	}
	for i := range es {
		es[i].FirstSeen, es[i].LastSeen = es[i].FirstSeen.UTC(), es[i].LastSeen.UTC()
	}
	return es, nil
}

// Nodes returns every node, sorted by name.
func (s *Store) Nodes(ctx context.Context) ([]Node, error) {
	rows, err := s.pool.Query(ctx, `SELECT name, kind, first_seen, last_seen FROM `+s.table("nodes")+` ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("graph nodes: %w", err)
	}
	ns, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Node, error) {
		var n Node
		err := r.Scan(&n.Name, &n.Kind, &n.FirstSeen, &n.LastSeen)
		n.FirstSeen, n.LastSeen = n.FirstSeen.UTC(), n.LastSeen.UTC()
		return n, err
	})
	if err != nil {
		return nil, fmt.Errorf("graph nodes: %w", err)
	}
	return ns, nil
}
