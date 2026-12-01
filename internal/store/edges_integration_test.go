//go:build integration

package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"taproot/internal/graph"
	"taproot/internal/model"
)

const (
	traceA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa1"
	traceB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb2"
)

// Fixtures start at edgeBase; queries ask for the window [edgeBase, edgeBase+1m] unless a test
// says otherwise.
var edgeBase = time.Now().UTC().Truncate(time.Second).Add(-10 * time.Minute)

func sp(trace, id, parent, service, kind string, offset time.Duration, attrs map[string]string) model.Span {
	return model.Span{TraceID: trace, SpanID: id, ParentSpanID: parent, Service: service,
		Name: "op", Kind: kind, Start: edgeBase.Add(offset), Duration: time.Millisecond,
		Status: "unset", Attributes: attrs}
}

func insertSpans(t *testing.T, s *Store, ctx context.Context, spans ...model.Span) {
	t.Helper()
	if err := s.InsertSpans(ctx, spans); err != nil {
		t.Fatalf("InsertSpans: %v", err)
	}
}

func spanEdges(t *testing.T, s *Store, ctx context.Context, from, to time.Time) []graph.Edge {
	t.Helper()
	es, err := s.SpanEdges(ctx, from, to)
	if err != nil {
		t.Fatalf("SpanEdges: %v", err)
	}
	return es
}

// edgeStrings renders edges as "source>target via detail [sourceKind>targetKind]", in the
// order SpanEdges returns them.
func edgeStrings(es []graph.Edge) []string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.Source + ">" + e.Target + " " + e.Via + " " + e.Detail + " [" + e.SourceKind + ">" + e.TargetKind + "]"
		if e.Origin != graph.OriginSpan {
			out[i] += " origin=" + e.Origin
		}
	}
	return out
}

func wantEdges(t *testing.T, got []graph.Edge, want ...string) {
	t.Helper()
	g := edgeStrings(got)
	if strings.Join(g, "\n") != strings.Join(want, "\n") {
		t.Errorf("edges:\n  got  %q\n  want %q", g, want)
	}
}

func window() (time.Time, time.Time) { return edgeBase, edgeBase.Add(time.Minute) }

// S1: a call across services is one edge; a span calling inside its own service is none.
func TestSpanEdgesCall(t *testing.T) {
	s, ctx := openSpanStore(t)
	insertSpans(t, s, ctx,
		sp(traceA, "0000000000000001", "", "frontend", "server", 0, nil),
		sp(traceA, "0000000000000002", "0000000000000001", "frontend", "client", time.Millisecond, nil),
		sp(traceA, "0000000000000003", "0000000000000002", "cart", "server", 2*time.Millisecond, nil),
	)
	from, to := window()
	wantEdges(t, spanEdges(t, s, ctx, from, to), "frontend>cart call  [service>service]")
}

// S2: the demo's Kafka consumers start a new trace, so the edge goes through the kafka node.
func TestSpanEdgesMessagingAcrossTraces(t *testing.T) {
	s, ctx := openSpanStore(t)
	kafka := func(topic string) map[string]string {
		return map[string]string{"messaging.system": "kafka", "messaging.destination.name": topic}
	}
	insertSpans(t, s, ctx,
		sp(traceA, "0000000000000001", "", "checkout", "producer", 0, kafka("orders")),
		sp(traceB, "0000000000000001", "", "fraud-detection", "consumer", time.Second, kafka("orders")),
	)
	from, to := window()
	wantEdges(t, spanEdges(t, s, ctx, from, to),
		"checkout>kafka publish orders [service>queue]",
		"kafka>fraud-detection consume orders [queue>service]",
	)
}

// S3: our workers' consumer span is the producer's child; that is messaging, not a direct call.
func TestSpanEdgesConsumerChildIsNotACall(t *testing.T) {
	s, ctx := openSpanStore(t)
	kafka := map[string]string{"messaging.system": "kafka", "messaging.destination.name": "orders"}
	insertSpans(t, s, ctx,
		sp(traceA, "0000000000000001", "", "checkout", "producer", 0, kafka),
		sp(traceA, "0000000000000002", "0000000000000001", "order-auditor", "consumer", time.Second, kafka),
	)
	from, to := window()
	wantEdges(t, spanEdges(t, s, ctx, from, to),
		"checkout>kafka publish orders [service>queue]",
		"kafka>order-auditor consume orders [queue>service]",
	)
}

// S4 and S5: database and cache calls, named by server.address; no address, no edge.
func TestSpanEdgesDatabase(t *testing.T) {
	s, ctx := openSpanStore(t)
	insertSpans(t, s, ctx,
		sp(traceA, "0000000000000001", "", "cart", "client", 0,
			map[string]string{"db.system.name": "redis", "server.address": "valkey-cart"}),
		// Older semantic conventions: db.system instead of db.system.name.
		sp(traceA, "0000000000000002", "", "accounting", "client", 0,
			map[string]string{"db.system": "postgresql", "server.address": "astronomy-db"}),
		sp(traceA, "0000000000000003", "", "product-catalog", "client", 0,
			map[string]string{"db.system.name": "mysql", "server.address": "catalog-db"}),
		// S5: nothing names the other end.
		sp(traceA, "0000000000000004", "", "quote", "client", 0,
			map[string]string{"db.system.name": "sqlite"}),
	)
	from, to := window()
	wantEdges(t, spanEdges(t, s, ctx, from, to),
		"accounting>astronomy-db db  [service>database]",
		"cart>valkey-cart db  [service>cache]",
		"product-catalog>catalog-db db  [service>database]",
	)
}

// S6: spans outside the window are ignored, but a child in the window still finds a parent
// that started up to a minute before it.
func TestSpanEdgesWindow(t *testing.T) {
	s, ctx := openSpanStore(t)
	insertSpans(t, s, ctx,
		// Parent 30s before the window, child inside it.
		sp(traceA, "0000000000000001", "", "frontend", "client", 0, nil),
		sp(traceA, "0000000000000002", "0000000000000001", "cart", "server", 40*time.Second, nil),
		// A pair entirely before the window.
		sp(traceB, "0000000000000001", "", "frontend", "client", 0, nil),
		sp(traceB, "0000000000000002", "0000000000000001", "ad", "server", time.Second, nil),
	)
	from := edgeBase.Add(30 * time.Second)
	wantEdges(t, spanEdges(t, s, ctx, from, from.Add(time.Minute)), "frontend>cart call  [service>service]")
}

// S7: first and last seen are the earliest and latest child span start for the edge.
func TestSpanEdgesSeenRange(t *testing.T) {
	s, ctx := openSpanStore(t)
	redis := map[string]string{"db.system.name": "redis", "server.address": "valkey-cart"}
	insertSpans(t, s, ctx,
		sp(traceA, "0000000000000001", "", "cart", "client", 5*time.Second, redis),
		sp(traceA, "0000000000000002", "", "cart", "client", 20*time.Second, redis),
		sp(traceA, "0000000000000003", "", "cart", "client", 12*time.Second, redis),
		sp(traceA, "0000000000000004", "", "frontend", "client", 3*time.Second, nil),
		sp(traceA, "0000000000000005", "0000000000000004", "cart", "server", 4*time.Second, nil),
		sp(traceB, "0000000000000005", "", "frontend", "client", 30*time.Second, nil),
		sp(traceB, "0000000000000006", "0000000000000005", "cart", "server", 31*time.Second, nil),
	)
	from, to := window()
	es := spanEdges(t, s, ctx, from, to)
	if len(es) != 2 {
		t.Fatalf("got %q, want 2 edges", edgeStrings(es))
	}
	check := func(e graph.Edge, first, last time.Duration) {
		t.Helper()
		if !e.FirstSeen.Equal(edgeBase.Add(first)) || !e.LastSeen.Equal(edgeBase.Add(last)) {
			t.Errorf("%s>%s seen %v..%v, want %v..%v", e.Source, e.Target,
				e.FirstSeen, e.LastSeen, edgeBase.Add(first), edgeBase.Add(last))
		}
	}
	check(es[0], 5*time.Second, 20*time.Second)  // cart>valkey-cart
	check(es[1], 4*time.Second, 31*time.Second) // frontend>cart
}

func connPoint(source, target, port, kind string, offset time.Duration, n float64) model.Point {
	return model.Point{Metric: "tcp_connections", Timestamp: edgeBase.Add(offset), Value: n,
		Labels: map[string]string{"host": "docker-vm", "source": source, "target": target, "port": port, "target_kind": kind}}
}

// E1: tcp_connections points become connection edges; first and last seen are the earliest and
// latest scan that saw them.
func TestConnectionEdges(t *testing.T) {
	s, ctx := openTestStore(t)
	if err := s.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	if _, err := s.InsertNew(ctx, []model.Point{
		connPoint("fraud-detection", "kafka", "9092", "queue", 0, 2),
		connPoint("fraud-detection", "kafka", "9092", "queue", 15*time.Second, 1),
		connPoint("fraud-detection", "kafka", "9092", "queue", 30*time.Second, 2),
		connPoint("accounting", "astronomy-db", "5432", "database", 15*time.Second, 1),
		// E2: another metric, and a scan outside the window.
		{Metric: "host_cpu_usage_percent", Timestamp: edgeBase, Value: 5, Labels: map[string]string{"host": "docker-vm"}},
		connPoint("frontend-proxy", "frontend", "8080", "service", 5*time.Minute, 4),
	}); err != nil {
		t.Fatalf("InsertNew: %v", err)
	}
	from, to := window()
	es, err := s.ConnectionEdges(ctx, from, to)
	if err != nil {
		t.Fatalf("ConnectionEdges: %v", err)
	}
	wantEdges(t, es,
		"accounting>astronomy-db tcp 5432 [service>database] origin=connection",
		"fraud-detection>kafka tcp 9092 [service>queue] origin=connection",
	)
	if len(es) == 2 {
		if !es[1].FirstSeen.Equal(edgeBase) || !es[1].LastSeen.Equal(edgeBase.Add(30*time.Second)) {
			t.Errorf("fraud-detection>kafka seen %v..%v, want %v..%v", es[1].FirstSeen, es[1].LastSeen,
				edgeBase, edgeBase.Add(30*time.Second))
		}
	}
}
