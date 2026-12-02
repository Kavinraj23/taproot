//go:build integration

package graph

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// openStore opens a Store on a uniquely named schema, runs EnsureSchema, and drops the schema
// afterwards.
// Run with: TAPROOT_GRAPH_DB_URL=postgres://taproot:taproot@localhost:5433/taproot go test -tags integration ./internal/graph/
func openStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	url := os.Getenv("TAPROOT_GRAPH_DB_URL")
	if url == "" {
		t.Skip("TAPROOT_GRAPH_DB_URL not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	s, err := Open(ctx, Config{URL: url, Schema: fmt.Sprintf("graph_it_%d", time.Now().UnixNano())})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if _, err := s.pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+s.ident()+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		s.Close()
	})
	if err := s.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	return s, ctx
}

var base = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

func at(sec int) time.Time { return base.Add(time.Duration(sec) * time.Second) }

func call(src, dst string, first, last int) Edge {
	return Edge{Source: src, SourceKind: KindService, Target: dst, TargetKind: KindService,
		Via: ViaCall, Origin: OriginSpan, FirstSeen: at(first), LastSeen: at(last)}
}

func publish(src, topic string, first, last int) Edge {
	return Edge{Source: src, SourceKind: KindService, Target: "kafka", TargetKind: KindQueue,
		Via: ViaPublish, Detail: topic, Origin: OriginSpan, FirstSeen: at(first), LastSeen: at(last)}
}

func dbEdge(src, dst, kind string, first, last int) Edge {
	return Edge{Source: src, SourceKind: KindService, Target: dst, TargetKind: kind,
		Via: ViaDB, Origin: OriginSpan, FirstSeen: at(first), LastSeen: at(last)}
}

func mustUpsert(t *testing.T, s *Store, ctx context.Context, es ...Edge) {
	t.Helper()
	if err := s.Upsert(ctx, es); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
}

func mustEdges(t *testing.T, s *Store, ctx context.Context, since time.Time) []Edge {
	t.Helper()
	es, err := s.Edges(ctx, since)
	if err != nil {
		t.Fatalf("Edges: %v", err)
	}
	return es
}

func mustNodes(t *testing.T, s *Store, ctx context.Context) map[string]Node {
	t.Helper()
	ns, err := s.Nodes(ctx)
	if err != nil {
		t.Fatalf("Nodes: %v", err)
	}
	m := map[string]Node{}
	for _, n := range ns {
		m[n.Name] = n
	}
	return m
}

func sameTime(a, b time.Time) bool { return a.Equal(b) }

// G1: edges come back as written, and their endpoints become nodes of the right kind.
func TestUpsertAndRead(t *testing.T) {
	s, ctx := openStore(t)
	mustUpsert(t, s, ctx,
		call("frontend", "cart", 0, 10),
		publish("checkout", "orders", 0, 10),
		dbEdge("cart", "valkey-cart", KindCache, 0, 10),
	)
	es := mustEdges(t, s, ctx, time.Time{})
	if len(es) != 3 {
		t.Fatalf("got %d edges, want 3: %+v", len(es), es)
	}
	// Sorted by source, target, via, detail.
	want := []string{"cart>valkey-cart", "checkout>kafka", "frontend>cart"}
	for i, e := range es {
		if got := e.Source + ">" + e.Target; got != want[i] {
			t.Errorf("edge %d = %s, want %s", i, got, want[i])
		}
	}
	if es[1].Detail != "orders" || es[1].Via != ViaPublish || es[1].TargetKind != KindQueue {
		t.Errorf("publish edge = %+v", es[1])
	}
	ns := mustNodes(t, s, ctx)
	wantKinds := map[string]string{"frontend": KindService, "cart": KindService, "checkout": KindService,
		"kafka": KindQueue, "valkey-cart": KindCache}
	if len(ns) != len(wantKinds) {
		t.Errorf("got %d nodes, want %d: %+v", len(ns), len(wantKinds), ns)
	}
	for name, kind := range wantKinds {
		if ns[name].Kind != kind {
			t.Errorf("node %s kind = %q, want %q", name, ns[name].Kind, kind)
		}
	}
}

// G2: the same edge seen again is one row whose time range stretches.
func TestUpsertSameEdgeStretches(t *testing.T) {
	s, ctx := openStore(t)
	mustUpsert(t, s, ctx, call("frontend", "cart", 10, 20))
	mustUpsert(t, s, ctx, call("frontend", "cart", 15, 40))
	mustUpsert(t, s, ctx, call("frontend", "cart", 5, 25))
	es := mustEdges(t, s, ctx, time.Time{})
	if len(es) != 1 {
		t.Fatalf("got %d edges, want 1", len(es))
	}
	if !sameTime(es[0].FirstSeen, at(5)) || !sameTime(es[0].LastSeen, at(40)) {
		t.Errorf("range = %v..%v, want %v..%v", es[0].FirstSeen, es[0].LastSeen, at(5), at(40))
	}
	n := mustNodes(t, s, ctx)["cart"]
	if !sameTime(n.FirstSeen, at(5)) || !sameTime(n.LastSeen, at(40)) {
		t.Errorf("node cart range = %v..%v, want %v..%v", n.FirstSeen, n.LastSeen, at(5), at(40))
	}
}

// G3: an older observation arriving late never moves last_seen backwards.
func TestUpsertOlderDoesNotRewind(t *testing.T) {
	s, ctx := openStore(t)
	mustUpsert(t, s, ctx, call("frontend", "cart", 100, 200))
	mustUpsert(t, s, ctx, call("frontend", "cart", 110, 120))
	es := mustEdges(t, s, ctx, time.Time{})
	if !sameTime(es[0].FirstSeen, at(100)) || !sameTime(es[0].LastSeen, at(200)) {
		t.Errorf("range = %v..%v, want %v..%v", es[0].FirstSeen, es[0].LastSeen, at(100), at(200))
	}
}

// G4: a different topic or a different way of talking is a different edge.
func TestDistinctEdges(t *testing.T) {
	s, ctx := openStore(t)
	mustUpsert(t, s, ctx,
		publish("order-auditor", "orders", 0, 1),
		publish("order-auditor", "orders.audited", 0, 1),
	)
	e := call("order-auditor", "kafka", 0, 1)
	e.TargetKind = KindQueue
	mustUpsert(t, s, ctx, e)
	if es := mustEdges(t, s, ctx, time.Time{}); len(es) != 3 {
		t.Errorf("got %d edges, want 3: %+v", len(es), es)
	}
}

// G5: once a node is known to be a cache, seeing it as a plain service doesn't demote it.
func TestNodeKindNotDowngraded(t *testing.T) {
	s, ctx := openStore(t)
	mustUpsert(t, s, ctx, dbEdge("cart", "valkey-cart", KindCache, 0, 1))
	mustUpsert(t, s, ctx, call("valkey-cart", "something", 2, 3))
	if k := mustNodes(t, s, ctx)["valkey-cart"].Kind; k != KindCache {
		t.Errorf("valkey-cart kind = %q, want %q", k, KindCache)
	}
	// And the other way round: a node first seen as a service is upgraded when its real kind shows.
	mustUpsert(t, s, ctx, call("cart", "astronomy-db", 0, 1))
	mustUpsert(t, s, ctx, dbEdge("accounting", "astronomy-db", KindDatabase, 2, 3))
	if k := mustNodes(t, s, ctx)["astronomy-db"].Kind; k != KindDatabase {
		t.Errorf("astronomy-db kind = %q, want %q", k, KindDatabase)
	}
}

// G6: Edges(since) leaves out edges not seen since then.
func TestEdgesSince(t *testing.T) {
	s, ctx := openStore(t)
	mustUpsert(t, s, ctx, call("a", "old", 0, 10), call("a", "new", 0, 100))
	es := mustEdges(t, s, ctx, at(50))
	if len(es) != 1 || es[0].Target != "new" {
		t.Errorf("got %+v, want only a>new", es)
	}
}

// G7: EnsureSchema is safe on every start.
func TestEnsureSchemaTwice(t *testing.T) {
	s, ctx := openStore(t)
	if err := s.EnsureSchema(ctx); err != nil {
		t.Fatalf("second EnsureSchema: %v", err)
	}
}

// Nothing to write is not an error.
func TestUpsertEmpty(t *testing.T) {
	s, ctx := openStore(t)
	mustUpsert(t, s, ctx)
}
