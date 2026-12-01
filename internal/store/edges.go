package store

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"taproot/internal/graph"
)

// ParentLookback is how long before a window's start a parent span may have started and still
// pair with a child inside the window. A request's own downstream calls start within its
// lifetime, and the demo's requests last well under a minute.
const ParentLookback = time.Minute

// SpanEdges returns the dependency graph edges seen in spans that started in [from, to],
// one per (source, target, via, detail), sorted. Three rules, one query each:
//
//   - call: a span whose parent is in another service. The parent's service calls the child's.
//     Consumer spans are left out, even when their parent is the producer (Taproot's own order
//     workers): a message goes through the queue, so it's the publish and consume edges below.
//   - publish / consume: producer and consumer spans name their messaging system (kafka) and
//     topic. The demo's Kafka consumers start a new trace, so the parent rule never links them
//     to the sender; going through the queue node does (checkout → kafka → fraud-detection).
//   - db: a client span naming a database system and the server it talks to (server.address,
//     e.g. valkey-cart). Without an address there's nothing to name the node, so no edge.
//
// An edge's first and last seen are the earliest and latest start of the spans that showed it
// (the child's, for a call). Bounds are widened to whole seconds: clickhouse-go binds a
// time.Time at second precision.
func (s *Store) SpanEdges(ctx context.Context, from, to time.Time) ([]graph.Edge, error) {
	lo := from.UTC().Truncate(time.Second)
	hi := to.UTC().Truncate(time.Second).Add(time.Second)
	merged := map[edgeKey]*graph.Edge{}
	add := func(e graph.Edge) {
		k := edgeKey{e.Source, e.Target, e.Via, e.Detail}
		if old, ok := merged[k]; ok {
			if e.FirstSeen.Before(old.FirstSeen) {
				old.FirstSeen = e.FirstSeen
			}
			if e.LastSeen.After(old.LastSeen) {
				old.LastSeen = e.LastSeen
			}
			return
		}
		merged[k] = &e
	}

	if err := s.callEdges(ctx, lo, hi, add); err != nil {
		return nil, err
	}
	if err := s.messagingEdges(ctx, lo, hi, add); err != nil {
		return nil, err
	}
	if err := s.dbEdges(ctx, lo, hi, add); err != nil {
		return nil, err
	}

	out := make([]graph.Edge, 0, len(merged))
	for _, e := range merged {
		out = append(out, *e)
	}
	slices.SortFunc(out, func(a, b graph.Edge) int {
		return strings.Compare(a.Source+"\x00"+a.Target+"\x00"+a.Via+"\x00"+a.Detail,
			b.Source+"\x00"+b.Target+"\x00"+b.Via+"\x00"+b.Detail)
	})
	return out, nil
}

type edgeKey struct{ source, target, via, detail string }

func (s *Store) callEdges(ctx context.Context, lo, hi time.Time, add func(graph.Edge)) error {
	q := `
SELECT p.service, c.service, min(c.start), max(c.start)
FROM (
    SELECT trace_id, parent_span_id, service, start FROM ` + s.spanTable() + `
    WHERE start >= ? AND start < ? AND parent_span_id != '' AND kind != 'consumer'
) AS c
INNER JOIN (
    SELECT trace_id, span_id, service FROM ` + s.spanTable() + `
    WHERE start >= ? AND start < ?
) AS p ON c.trace_id = p.trace_id AND c.parent_span_id = p.span_id
WHERE p.service != c.service
GROUP BY p.service, c.service`
	rows, err := s.conn.Query(ctx, q, lo, hi, lo.Add(-ParentLookback), hi)
	if err != nil {
		return fmt.Errorf("call edges: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var e graph.Edge
		if err := rows.Scan(&e.Source, &e.Target, &e.FirstSeen, &e.LastSeen); err != nil {
			return fmt.Errorf("call edges: %w", err)
		}
		e.SourceKind, e.TargetKind, e.Via, e.Origin = graph.KindService, graph.KindService, graph.ViaCall, graph.OriginSpan
		add(utc(e))
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("call edges: %w", err)
	}
	return nil
}

func (s *Store) messagingEdges(ctx context.Context, lo, hi time.Time, add func(graph.Edge)) error {
	q := `
SELECT service, kind, attributes['messaging.system'] AS sys,
       attributes['messaging.destination.name'] AS dest, min(start), max(start)
FROM ` + s.spanTable() + `
WHERE start >= ? AND start < ? AND kind IN ('producer', 'consumer') AND sys != ''
GROUP BY service, kind, sys, dest`
	rows, err := s.conn.Query(ctx, q, lo, hi)
	if err != nil {
		return fmt.Errorf("messaging edges: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var service, kind, system string
		e := graph.Edge{Origin: graph.OriginSpan}
		if err := rows.Scan(&service, &kind, &system, &e.Detail, &e.FirstSeen, &e.LastSeen); err != nil {
			return fmt.Errorf("messaging edges: %w", err)
		}
		if kind == "producer" {
			e.Source, e.SourceKind, e.Target, e.TargetKind, e.Via = service, graph.KindService, system, graph.KindQueue, graph.ViaPublish
		} else {
			e.Source, e.SourceKind, e.Target, e.TargetKind, e.Via = system, graph.KindQueue, service, graph.KindService, graph.ViaConsume
		}
		add(utc(e))
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("messaging edges: %w", err)
	}
	return nil
}

func (s *Store) dbEdges(ctx context.Context, lo, hi time.Time, add func(graph.Edge)) error {
	// db.system.name is the current semantic convention; db.system the older one, still sent by
	// some of the demo's libraries.
	q := `
SELECT service,
       if(attributes['db.system.name'] != '', attributes['db.system.name'], attributes['db.system']) AS sys,
       attributes['server.address'] AS addr, min(start), max(start)
FROM ` + s.spanTable() + `
WHERE start >= ? AND start < ? AND kind = 'client' AND sys != '' AND addr != ''
GROUP BY service, sys, addr`
	rows, err := s.conn.Query(ctx, q, lo, hi)
	if err != nil {
		return fmt.Errorf("db edges: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var system string
		e := graph.Edge{SourceKind: graph.KindService, Via: graph.ViaDB, Origin: graph.OriginSpan}
		if err := rows.Scan(&e.Source, &system, &e.Target, &e.FirstSeen, &e.LastSeen); err != nil {
			return fmt.Errorf("db edges: %w", err)
		}
		e.TargetKind = dbKind(system)
		add(utc(e))
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("db edges: %w", err)
	}
	return nil
}

// ConnectionEdges returns the edges seen in the agent's tcp_connections points (one per scan per
// client, server and port; see discovery.ConnectionPoints) between from and to, sorted. Each is
// source → target via tcp with the port as detail. First and last seen are the first and last
// scan that saw the connection open.
func (s *Store) ConnectionEdges(ctx context.Context, from, to time.Time) ([]graph.Edge, error) {
	lo := from.UTC().Truncate(time.Second)
	hi := to.UTC().Truncate(time.Second).Add(time.Second)
	q := `
SELECT labels['source'] AS source, labels['target'] AS target, labels['port'] AS port,
       labels['target_kind'] AS kind, min(ts), max(ts)
FROM ` + s.table() + `
WHERE metric = 'tcp_connections' AND ts >= ? AND ts < ? AND source != '' AND target != ''
GROUP BY source, target, port, kind
ORDER BY source, target, port`
	rows, err := s.conn.Query(ctx, q, lo, hi)
	if err != nil {
		return nil, fmt.Errorf("connection edges: %w", err)
	}
	defer rows.Close()
	var out []graph.Edge
	for rows.Next() {
		e := graph.Edge{SourceKind: graph.KindService, Via: graph.ViaTCP, Origin: graph.OriginConnection}
		if err := rows.Scan(&e.Source, &e.Target, &e.Detail, &e.TargetKind, &e.FirstSeen, &e.LastSeen); err != nil {
			return nil, fmt.Errorf("connection edges: %w", err)
		}
		out = append(out, utc(e))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("connection edges: %w", err)
	}
	return out, nil
}

// dbKind tells caches from databases by the db system the span names.
func dbKind(system string) string {
	switch strings.ToLower(system) {
	case "redis", "valkey", "memcached":
		return graph.KindCache
	}
	return graph.KindDatabase
}

func utc(e graph.Edge) graph.Edge {
	e.FirstSeen, e.LastSeen = e.FirstSeen.UTC(), e.LastSeen.UTC()
	return e
}
