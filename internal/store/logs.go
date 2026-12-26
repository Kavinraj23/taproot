package store

import (
	"context"
	"fmt"
	"slices"
	"time"

	"taproot/internal/model"
)

func (s *Store) logTableName() string {
	if s.cfg.LogTable == "" {
		return "logs"
	}
	return s.cfg.LogTable
}
func (s *Store) logTable() string { return s.name(s.logTableName()) }

// EnsureLogSchema creates the logs table (M8, docs/decisions/0012), kept 48 hours like raw
// spans. Safe to run on every start.
//
// Sorted by (service, ts), like spans: an incident asks for a few services over a time range.
// Finding one trace's lines goes against that order, so trace_id has a bloom filter index: a
// small "might be in here" note per block, which lets ClickHouse skip most of them. A second
// lookup table like the spans' isn't needed: the trace index already gives the time range.
func (s *Store) EnsureLogSchema(ctx context.Context) error {
	if err := s.conn.Exec(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", s.cfg.Database)); err != nil {
		return fmt.Errorf("create database: %w", err)
	}
	q := `CREATE TABLE IF NOT EXISTS ` + s.logTable() + ` (
    id              String,
    service         LowCardinality(String),
    ts              DateTime64(9, 'UTC'),
    severity        LowCardinality(String),
    severity_number UInt8,
    body            String,
    trace_id        String,
    span_id         String,
    attributes      Map(LowCardinality(String), String),
    resource        Map(LowCardinality(String), String),
    INDEX by_trace trace_id TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (service, ts)
` + fmt.Sprintf("TTL toDateTime(ts) + INTERVAL %d HOUR", RawRetentionHours)
	if err := s.conn.Exec(ctx, q); err != nil {
		return fmt.Errorf("create logs table: %w", err)
	}
	return nil
}

// InsertLogs writes log lines as one batch.
func (s *Store) InsertLogs(ctx context.Context, logs []model.Log) error {
	batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO "+s.logTable()+
		" (id, service, ts, severity, severity_number, body, trace_id, span_id, attributes, resource)")
	if err != nil {
		return fmt.Errorf("prepare log insert: %w", err)
	}
	defer batch.Abort() // no-op once sent
	for _, l := range logs {
		if err := batch.Append(l.ID, l.Service, l.Time, l.Severity, uint8(l.SeverityNumber), l.Body,
			l.TraceID, l.SpanID, orEmpty(l.Attributes), orEmpty(l.Resource)); err != nil {
			return fmt.Errorf("append log: %w", err)
		}
	}
	if err := batch.Send(); err != nil {
		return fmt.Errorf("send log batch: %w", err)
	}
	return nil
}

// InsertNewLogs writes the lines that aren't stored yet, and returns how many it wrote: the
// same rule as InsertNewSpans, with the ID the agent gave each line (model.LogID).
func (s *Store) InsertNewLogs(ctx context.Context, logs []model.Log) (int, error) {
	if len(logs) == 0 {
		return 0, nil
	}
	seen := make(map[string]bool, len(logs))
	fresh := make([]model.Log, 0, len(logs))
	var services []string
	times := make([]time.Time, 0, len(logs))
	for _, l := range logs {
		if seen[l.ID] {
			continue
		}
		seen[l.ID] = true
		fresh = append(fresh, l)
		if !slices.Contains(services, l.Service) {
			services = append(services, l.Service)
		}
		times = append(times, l.Time)
	}
	// Only the batch's own seconds, and below only its own IDs, as in storedKeys.
	secs, lo, hi := batchSeconds(times)
	rows, err := s.conn.Query(ctx, "SELECT id FROM "+s.logTable()+
		" WHERE service IN ? AND ts >= ? AND ts < ? AND toUnixTimestamp(ts) IN ?", services, lo, hi, secs)
	if err != nil {
		return 0, fmt.Errorf("look up stored logs: %w", err)
	}
	defer rows.Close()
	stored := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return 0, fmt.Errorf("scan stored log: %w", err)
		}
		if seen[id] {
			stored[id] = true
		}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("look up stored logs: %w", err)
	}
	fresh = slices.DeleteFunc(fresh, func(l model.Log) bool { return stored[l.ID] })
	if len(fresh) == 0 {
		return 0, nil
	}
	return len(fresh), s.InsertLogs(ctx, fresh)
}

// logsBefore is how far before an incident LogEvidence looks, to tell a line the incident
// brought from one that's always there.
const logsBefore = 10 * time.Minute

// newKindMin is how often a line below warn must be written during an incident to count as
// evidence, if it wasn't written at all before it. In the Kafka drill no service warned about
// anything; the sign was accounting's info line "Duplicate order received, skipping", 300 times.
const newKindMin = 10

// LogEvidence returns the log lines that best match an incident (M8: "an incident finding
// shows the matching logs as evidence"): from services, written in [from, to), and either warn
// or worse, written by trace, the incident's example request, at any severity, or a new kind written at least
// newKindMin times.
//
// Lines that differ only in numbers and IDs are one kind, shown once with a count. Best first:
// kinds unseen in the 10 minutes before, then warn or worse ahead of the example request's
// ordinary lines, then the worst severity, then the most frequent.
func (s *Store) LogEvidence(ctx context.Context, services []string, trace string, from, to time.Time, limit int) ([]model.LogEvidence, error) {
	if len(services) == 0 && trace == "" {
		return nil, nil
	}
	start := from.UTC().Truncate(time.Second)
	rows, err := s.conn.Query(ctx, `SELECT service, severity, argMinIf(body, ts, during), argMinIf(trace_id, ts, during AND trace_id != ''),
  minIf(ts, during) AS first, countIf(during) AS n, countIf(NOT during) AS before, countIf(during AND on_trace) > 0 AS traced
FROM (
  SELECT service, severity, severity_number, body, trace_id, ts, ts >= ? AS during, trace_id = ? AND trace_id != '' AS on_trace,
    replaceRegexpAll(substring(body, 1, 300), '[0-9a-fA-F]{8,}(-[0-9a-fA-F]{4,})*|[0-9]+', '#') AS shape
  FROM `+s.logTable()+`
  WHERE ts >= ? AND ts < ? AND (service IN ? OR (trace_id = ? AND trace_id != ''))
)
GROUP BY service, severity, shape
HAVING n > 0 AND (max(severity_number) >= ? OR traced OR (before = 0 AND n >= ?))
ORDER BY before = 0 DESC, max(severity_number) >= ? DESC, max(severity_number) DESC, n DESC, service, shape
LIMIT ?`, start, trace, start.Add(-logsBefore), to.UTC().Truncate(time.Second).Add(time.Second),
		append([]string{""}, services...), trace, model.SeverityWarn, newKindMin, model.SeverityWarn, limit)
	if err != nil {
		return nil, fmt.Errorf("log evidence: %w", err)
	}
	defer rows.Close()
	var out []model.LogEvidence
	for rows.Next() {
		var e model.LogEvidence
		if err := rows.Scan(&e.Service, &e.Severity, &e.Body, &e.TraceID, &e.First, &e.Count, &e.Before, &e.OnTrace); err != nil {
			return nil, fmt.Errorf("scan log evidence: %w", err)
		}
		e.First = e.First.UTC()
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("log evidence: %w", err)
	}
	return out, nil
}
