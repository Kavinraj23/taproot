package baseline

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNoBaseline means no baseline has been learned yet.
var ErrNoBaseline = errors.New("no baseline learned yet: run `engine baseline -last 30m` over a calm window")

// Config says where baselines live: the same Postgres as the graph. Schema defaults to public.
type Config struct {
	URL    string
	Schema string
}

// Store keeps baseline sets in Postgres. A set is every baseline learned from one window; the
// newest set is the active one, and sets are never changed after they're saved.
type Store struct {
	pool   *pgxpool.Pool
	schema string
}

// Set describes one learned set.
type Set struct {
	ID       int64
	Created  time.Time
	From, To time.Time // the calm window it was learned from
	Note     string
	Active   bool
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

// EnsureSchema creates the schema and tables. Safe on every start.
func (s *Store) EnsureSchema(ctx context.Context) error {
	for _, q := range []string{
		`CREATE SCHEMA IF NOT EXISTS ` + s.ident(),
		`CREATE TABLE IF NOT EXISTS ` + s.table("baseline_sets") + ` (
    id          bigserial PRIMARY KEY,
    created_at  timestamptz NOT NULL DEFAULT now(),
    window_from timestamptz NOT NULL,
    window_to   timestamptz NOT NULL,
    note        text NOT NULL DEFAULT '',
    active      boolean NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS ` + s.table("baselines") + ` (
    set_id         bigint NOT NULL REFERENCES ` + s.table("baseline_sets") + `(id),
    component      text NOT NULL,
    signal         text NOT NULL,
    detail         text NOT NULL DEFAULT '',
    bucket_seconds int NOT NULL,
    n              int NOT NULL,
    mean           double precision NOT NULL,
    stddev         double precision NOT NULL,
    p50            double precision NOT NULL,
    p95            double precision NOT NULL,
    p99            double precision NOT NULL,
    min            double precision NOT NULL,
    max            double precision NOT NULL,
    PRIMARY KEY (set_id, component, signal, detail))`,
	} {
		if _, err := s.pool.Exec(ctx, q); err != nil {
			return fmt.Errorf("baseline schema: %w", err)
		}
	}
	return nil
}

// SaveSet freezes bs as a new set learned from [from, to] and makes it the only active one,
// in one transaction. It returns the new set's ID.
func (s *Store) SaveSet(ctx context.Context, from, to time.Time, note string, bs []Baseline) (int64, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("save baseline: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after Commit
	if _, err := tx.Exec(ctx, `UPDATE `+s.table("baseline_sets")+` SET active = false WHERE active`); err != nil {
		return 0, fmt.Errorf("save baseline: %w", err)
	}
	var id int64
	if err := tx.QueryRow(ctx, `INSERT INTO `+s.table("baseline_sets")+
		` (window_from, window_to, note, active) VALUES ($1, $2, $3, true) RETURNING id`,
		from, to, note).Scan(&id); err != nil {
		return 0, fmt.Errorf("save baseline: %w", err)
	}
	b := &pgx.Batch{}
	for _, x := range bs {
		b.Queue(`INSERT INTO `+s.table("baselines")+
			` (set_id, component, signal, detail, bucket_seconds, n, mean, stddev, p50, p95, p99, min, max)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
			id, x.Component, x.Signal, x.Detail, x.BucketSeconds, x.N, x.Mean, x.StdDev, x.P50, x.P95, x.P99, x.Min, x.Max)
	}
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return 0, fmt.Errorf("save baseline: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("save baseline: %w", err)
	}
	return id, nil
}

// Active returns the active set and its baselines, sorted by component, signal and detail, or
// ErrNoBaseline.
func (s *Store) Active(ctx context.Context) (Set, []Baseline, error) {
	var set Set
	err := s.pool.QueryRow(ctx, `SELECT id, created_at, window_from, window_to, note, active FROM `+
		s.table("baseline_sets")+` WHERE active`).Scan(&set.ID, &set.Created, &set.From, &set.To, &set.Note, &set.Active)
	if errors.Is(err, pgx.ErrNoRows) {
		return Set{}, nil, ErrNoBaseline
	}
	if err != nil {
		return Set{}, nil, fmt.Errorf("active baseline: %w", err)
	}
	set.Created, set.From, set.To = set.Created.UTC(), set.From.UTC(), set.To.UTC()
	rows, err := s.pool.Query(ctx, `SELECT component, signal, detail, bucket_seconds, n, mean, stddev, p50, p95, p99, min, max FROM `+
		s.table("baselines")+` WHERE set_id = $1 ORDER BY component, signal, detail`, set.ID)
	if err != nil {
		return Set{}, nil, fmt.Errorf("active baseline: %w", err)
	}
	bs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Baseline, error) {
		var b Baseline
		err := r.Scan(&b.Component, &b.Signal, &b.Detail, &b.BucketSeconds, &b.N, &b.Mean, &b.StdDev,
			&b.P50, &b.P95, &b.P99, &b.Min, &b.Max)
		return b, err
	})
	if err != nil {
		return Set{}, nil, fmt.Errorf("active baseline: %w", err)
	}
	return set, bs, nil
}

// Sets lists every set, newest first.
func (s *Store) Sets(ctx context.Context) ([]Set, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, created_at, window_from, window_to, note, active FROM `+
		s.table("baseline_sets")+` ORDER BY id DESC`)
	if err != nil {
		return nil, fmt.Errorf("baseline sets: %w", err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Set, error) {
		var x Set
		err := r.Scan(&x.ID, &x.Created, &x.From, &x.To, &x.Note, &x.Active)
		x.Created, x.From, x.To = x.Created.UTC(), x.From.UTC(), x.To.UTC()
		return x, err
	})
}
