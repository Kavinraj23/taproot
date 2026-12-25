package incident

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"taproot/internal/detect"
	"taproot/internal/rootcause"
)

// Config says where incidents live: the same Postgres as the graph and baselines.
type Config struct {
	URL    string
	Schema string // default public; tests use their own
}

// Store keeps incidents in Postgres.
type Store struct {
	pool   *pgxpool.Pool
	schema string
}

// OpenStore connects and checks the connection.
func OpenStore(ctx context.Context, cfg Config) (*Store, error) {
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

func (s *Store) ident() string { return pgx.Identifier{s.schema}.Sanitize() }
func (s *Store) table() string { return pgx.Identifier{s.schema, "incidents"}.Sanitize() }

// EnsureSchema creates the schema and table. Safe on every start. The partial unique index
// allows one open incident per cause: two engines racing can't open two.
func (s *Store) EnsureSchema(ctx context.Context) error {
	for _, q := range []string{
		`CREATE SCHEMA IF NOT EXISTS ` + s.ident(),
		`CREATE TABLE IF NOT EXISTS ` + s.table() + ` (
    id            bigserial PRIMARY KEY,
    cause         text NOT NULL,
    started_at    timestamptz NOT NULL,
    last_seen     timestamptz NOT NULL,
    ended_at      timestamptz,
    confidence    text NOT NULL,
    reasons       jsonb NOT NULL,
    explains      jsonb NOT NULL,
    findings      jsonb NOT NULL,
    example_trace text NOT NULL DEFAULT '',
    baseline_set  bigint NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now())`,
		// M8: a table made before logs existed gets the column too.
		`ALTER TABLE ` + s.table() + ` ADD COLUMN IF NOT EXISTS logs jsonb NOT NULL DEFAULT '[]'`,
		`CREATE UNIQUE INDEX IF NOT EXISTS ` + pgx.Identifier{"incidents_one_open_per_cause"}.Sanitize() +
			` ON ` + s.table() + ` (cause) WHERE ended_at IS NULL`,
	} {
		if _, err := s.pool.Exec(ctx, q); err != nil {
			return fmt.Errorf("incident schema: %w", err)
		}
	}
	return nil
}

// Apply stores one check's changes in a single transaction and returns the new incidents' IDs,
// in order. Nothing is stored if any part fails.
func (s *Store) Apply(ctx context.Context, ch Changes) ([]int64, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("apply incidents: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after Commit
	var ids []int64
	for _, in := range ch.Open {
		r, e, f, l, err := encode(in)
		if err != nil {
			return nil, err
		}
		var id int64
		if err := tx.QueryRow(ctx, `INSERT INTO `+s.table()+
			` (cause, started_at, last_seen, confidence, reasons, explains, findings, example_trace, baseline_set, logs)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING id`,
			in.Cause, in.StartedAt, in.LastSeen, in.Confidence, r, e, f, in.ExampleTrace, in.BaselineSet, l).Scan(&id); err != nil {
			return nil, fmt.Errorf("open incident for %s: %w", in.Cause, err)
		}
		ids = append(ids, id)
	}
	for _, in := range ch.Update {
		r, e, f, l, err := encode(in)
		if err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, `UPDATE `+s.table()+` SET started_at = $2, last_seen = $3, confidence = $4,
    reasons = $5, explains = $6, findings = $7, example_trace = $8, baseline_set = $9, logs = $10, updated_at = now()
WHERE id = $1 AND ended_at IS NULL`,
			in.ID, in.StartedAt, in.LastSeen, in.Confidence, r, e, f, in.ExampleTrace, in.BaselineSet, l); err != nil {
			return nil, fmt.Errorf("update incident %d: %w", in.ID, err)
		}
	}
	for _, in := range ch.Close {
		if _, err := tx.Exec(ctx, `UPDATE `+s.table()+` SET ended_at = $2, updated_at = now() WHERE id = $1 AND ended_at IS NULL`,
			in.ID, in.EndedAt); err != nil {
			return nil, fmt.Errorf("close incident %d: %w", in.ID, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("apply incidents: %w", err)
	}
	return ids, nil
}

func encode(in Incident) (reasons, explains, findings, logs []byte, err error) {
	if reasons, err = json.Marshal(nonNil(in.Reasons)); err != nil {
		return nil, nil, nil, nil, err
	}
	if explains, err = json.Marshal(nonNil(in.Explains)); err != nil {
		return nil, nil, nil, nil, err
	}
	if findings, err = json.Marshal(nonNil(in.Findings)); err != nil {
		return nil, nil, nil, nil, err
	}
	if logs, err = json.Marshal(nonNil(in.Logs)); err != nil {
		return nil, nil, nil, nil, err
	}
	return reasons, explains, findings, logs, nil
}

func nonNil[T any](xs []T) []T {
	if xs == nil {
		return []T{}
	}
	return xs
}

// List returns the open incidents (all of them with all), newest first.
func (s *Store) List(ctx context.Context, all bool) ([]Incident, error) {
	where := " WHERE ended_at IS NULL"
	if all {
		where = ""
	}
	rows, err := s.pool.Query(ctx, `SELECT id, cause, started_at, last_seen, ended_at, confidence, reasons, explains,
    findings, example_trace, baseline_set, logs FROM `+s.table()+where+` ORDER BY started_at DESC, id DESC`)
	if err != nil {
		return nil, fmt.Errorf("list incidents: %w", err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Incident, error) {
		var in Incident
		var ended *time.Time
		var reasons, explains, findings, logs []byte
		if err := r.Scan(&in.ID, &in.Cause, &in.StartedAt, &in.LastSeen, &ended, &in.Confidence, &reasons, &explains,
			&findings, &in.ExampleTrace, &in.BaselineSet, &logs); err != nil {
			return in, err
		}
		in.StartedAt, in.LastSeen = in.StartedAt.UTC(), in.LastSeen.UTC()
		if ended != nil {
			e := ended.UTC()
			in.EndedAt = &e
		}
		if err := json.Unmarshal(reasons, &in.Reasons); err != nil {
			return in, err
		}
		if err := json.Unmarshal(explains, &in.Explains); err != nil {
			return in, err
		}
		if err := json.Unmarshal(findings, &in.Findings); err != nil {
			return in, err
		}
		if err := json.Unmarshal(logs, &in.Logs); err != nil {
			return in, err
		}
		in.Explains = utcEffects(in.Explains)
		in.Findings = utcFindings(in.Findings)
		return in, nil
	})
}

func utcEffects(es []rootcause.Effect) []rootcause.Effect {
	for i := range es {
		es[i].Since = es[i].Since.UTC()
	}
	return es
}

func utcFindings(fs []detect.Finding) []detect.Finding {
	for i := range fs {
		fs[i].Since = fs[i].Since.UTC()
	}
	return fs
}
