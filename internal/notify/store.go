package notify

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"taproot/internal/incident"
)

// maxAge: an incident older than this is history, not an alert. Long enough to outlast a
// night's mail outage.
const maxAge = 24 * time.Hour

// Store is Log in Postgres: one row per message sent.
type Store struct {
	pool      *pgxpool.Pool
	schema    string
	incidents *incident.Store
}

// OpenStore connects. incidents must have its schema already.
func OpenStore(ctx context.Context, cfg incident.Config, incidents *incident.Store) (*Store, error) {
	pool, err := pgxpool.New(ctx, cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("postgres open: %w", err)
	}
	schema := cfg.Schema
	if schema == "" {
		schema = "public"
	}
	return &Store{pool: pool, schema: schema, incidents: incidents}, nil
}

// Close releases the pool.
func (s *Store) Close() { s.pool.Close() }

func (s *Store) table(name string) string { return pgx.Identifier{s.schema, name}.Sanitize() }

// EnsureSchema creates the table. The first time, incidents already recorded are marked as
// told, so turning alerts on doesn't mail out the past.
func (s *Store) EnsureSchema(ctx context.Context) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("alert schema: %w", err)
	}
	defer tx.Rollback(ctx)
	var exists bool
	if err := tx.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", s.table("alerts_sent")).Scan(&exists); err != nil {
		return fmt.Errorf("alert schema: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE `+s.table("alerts_sent")+` (
    incident_id bigint NOT NULL,
    kind        text NOT NULL,
    sent_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (incident_id, kind))`); err != nil {
		return fmt.Errorf("alert schema: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO `+s.table("alerts_sent")+` (incident_id, kind)
SELECT id, k FROM `+s.table("incidents")+`, (VALUES ('opened'), ('resolved')) v(k)
WHERE k = 'opened' OR ended_at IS NOT NULL`); err != nil {
		return fmt.Errorf("alert schema: %w", err)
	}
	return tx.Commit(ctx)
}

// Due implements Log.
func (s *Store) Due(ctx context.Context, hold time.Duration) ([]Due, error) {
	rows, err := s.pool.Query(ctx, `SELECT i.id, 'opened' AS kind FROM `+s.table("incidents")+` i
WHERE i.created_at <= now() - make_interval(secs => $1) AND i.created_at > now() - make_interval(secs => $2)
  AND NOT EXISTS (SELECT 1 FROM `+s.table("alerts_sent")+` a WHERE a.incident_id = i.id AND a.kind = 'opened')
UNION ALL
SELECT i.id, 'resolved' FROM `+s.table("incidents")+` i
WHERE i.ended_at IS NOT NULL
  AND EXISTS (SELECT 1 FROM `+s.table("alerts_sent")+` a WHERE a.incident_id = i.id AND a.kind = 'opened')
  AND NOT EXISTS (SELECT 1 FROM `+s.table("alerts_sent")+` a WHERE a.incident_id = i.id AND a.kind = 'resolved')
ORDER BY 1, 2`, hold.Seconds(), maxAge.Seconds())
	if err != nil {
		return nil, fmt.Errorf("alerts due: %w", err)
	}
	type key struct {
		ID   int64
		Kind string
	}
	keys, err := pgx.CollectRows(rows, pgx.RowToStructByPos[key])
	if err != nil {
		return nil, fmt.Errorf("alerts due: %w", err)
	}
	if len(keys) == 0 {
		return nil, nil
	}
	all, err := s.incidents.List(ctx, true)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]incident.Incident, len(all))
	for _, in := range all {
		byID[in.ID] = in
	}
	var out []Due
	for _, k := range keys {
		if in, ok := byID[k.ID]; ok {
			out = append(out, Due{Incident: in, Kind: k.Kind})
		}
	}
	return out, nil
}

// Sent implements Log.
func (s *Store) Sent(ctx context.Context, incidentID int64, kind string) error {
	if _, err := s.pool.Exec(ctx, `INSERT INTO `+s.table("alerts_sent")+` (incident_id, kind) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		incidentID, kind); err != nil {
		return fmt.Errorf("note alert sent: %w", err)
	}
	return nil
}
