package rootcause

import (
	"slices"
	"strings"
	"testing"
	"time"

	"taproot/internal/detect"
	"taproot/internal/graph"
)

var t0 = time.Date(2026, 12, 2, 7, 0, 0, 0, time.UTC)

// sick makes a sick component that turned abnormal at t0 + after.
func sick(component string, after time.Duration) detect.Sick {
	since := t0.Add(after)
	return detect.Sick{Component: component, Since: since, Findings: []detect.Finding{
		{Component: component, Signal: "cpu_percent", Kind: detect.KindLevel, Since: since},
	}}
}

// edge makes one arrow as the graph stores it: source --via--> target.
func edge(source, via, target string) graph.Edge {
	return graph.Edge{Source: source, Target: target, Via: via, Origin: graph.OriginSpan}
}

func names(es []Effect) []string {
	var out []string
	for _, e := range es {
		out = append(out, e.Component)
	}
	return out
}

func causeNames(cs []Cause) []string {
	var out []string
	for _, c := range cs {
		out = append(out, c.Component)
	}
	return out
}

func hasReason(c Cause, parts ...string) bool {
	for _, r := range c.Reasons {
		ok := true
		for _, p := range parts {
			ok = ok && strings.Contains(r, p)
		}
		if ok {
			return true
		}
	}
	return false
}

// W1: every way of talking means "source depends on target", except consume, whose arrow
// follows the data (kafka → reader), so the reader depends on kafka (decision 0009, task 2).
func TestDirection(t *testing.T) {
	for _, via := range []string{graph.ViaCall, graph.ViaDB, graph.ViaPublish, graph.ViaTCP} {
		got := Walk([]detect.Sick{sick("b", 0), sick("a", time.Minute)}, []graph.Edge{edge("a", via, "b")}, Defaults())
		if len(got) != 1 || got[0].Component != "b" || !slices.Equal(names(got[0].Explains), []string{"a"}) {
			t.Errorf("a --%s--> b: got %+v; want cause b explaining a", via, got)
		}
	}
	got := Walk([]detect.Sick{sick("kafka", 0), sick("fraud-detection", time.Minute)},
		[]graph.Edge{edge("kafka", graph.ViaConsume, "fraud-detection")}, Defaults())
	if len(got) != 1 || got[0].Component != "kafka" || !slices.Equal(names(got[0].Explains), []string{"fraud-detection"}) {
		t.Errorf("kafka --consume--> fraud-detection: got %+v; want cause kafka explaining fraud-detection", got)
	}
}

// W2: the Kafka scenario. One shared sick dependency that turned sick first.
func TestKafkaScenario(t *testing.T) {
	got := Walk(
		[]detect.Sick{sick("fraud-detection", 40*time.Second), sick("kafka", 0), sick("checkout", 30*time.Second)},
		[]graph.Edge{
			edge("checkout", graph.ViaPublish, "kafka"),
			edge("kafka", graph.ViaConsume, "fraud-detection"),
			edge("frontend", graph.ViaCall, "checkout"), // healthy, not sick: ignored
		}, Defaults())
	if len(got) != 1 {
		t.Fatalf("got %d causes %v; want 1", len(got), causeNames(got))
	}
	c := got[0]
	if c.Component != "kafka" || !c.Since.Equal(t0) || c.Confidence != High {
		t.Errorf("cause = %s since %v, %s; want kafka since t0, high", c.Component, c.Since, c.Confidence)
	}
	if !slices.Equal(names(c.Explains), []string{"checkout", "fraud-detection"}) {
		t.Errorf("explains %v; want checkout, fraud-detection (in order of since)", names(c.Explains))
	}
	for _, e := range c.Explains {
		if e.Timing != After {
			t.Errorf("%s timing %q; want %q", e.Component, e.Timing, After)
		}
	}
	if len(c.Findings) != 1 || c.Findings[0].Component != "kafka" {
		t.Errorf("findings %+v; want kafka's own", c.Findings)
	}
}

// W3: a chain. The bottom wins, and the path names every hop.
func TestChain(t *testing.T) {
	got := Walk(
		[]detect.Sick{sick("frontend", 2*time.Minute), sick("checkout", time.Minute), sick("payment", 0)},
		[]graph.Edge{edge("frontend", graph.ViaCall, "checkout"), edge("checkout", graph.ViaCall, "payment")}, Defaults())
	if len(got) != 1 || got[0].Component != "payment" {
		t.Fatalf("got %v; want payment", causeNames(got))
	}
	for _, e := range got[0].Explains {
		if e.Component == "frontend" && !slices.Equal(e.Path, []string{"frontend", "checkout", "payment"}) {
			t.Errorf("frontend path %v; want frontend, checkout, payment", e.Path)
		}
		if e.Component == "checkout" && !slices.Equal(e.Path, []string{"checkout", "payment"}) {
			t.Errorf("checkout path %v; want checkout, payment", e.Path)
		}
	}
	if got[0].Confidence != High {
		t.Errorf("confidence %s; want high", got[0].Confidence)
	}
}

// W4: one sick component. It's the cause, but there's nothing to cross-check it with.
func TestAlone(t *testing.T) {
	got := Walk([]detect.Sick{sick("ad", 0)}, []graph.Edge{edge("frontend", graph.ViaCall, "ad")}, Defaults())
	if len(got) != 1 || got[0].Component != "ad" || len(got[0].Explains) != 0 || got[0].Confidence != Medium {
		t.Fatalf("got %+v; want ad alone, medium", got)
	}
	if !hasReason(got[0], "only sick component") {
		t.Errorf("reasons %q; want one saying it's the only sick component", got[0].Reasons)
	}
}

// W5: structure says kafka, but checkout turned sick 5 minutes earlier. Still kafka, low.
func TestTimingDisagrees(t *testing.T) {
	got := Walk([]detect.Sick{sick("checkout", 0), sick("kafka", 5*time.Minute)},
		[]graph.Edge{edge("checkout", graph.ViaPublish, "kafka")}, Defaults())
	if len(got) != 1 || got[0].Component != "kafka" || got[0].Confidence != Low {
		t.Fatalf("got %+v; want kafka, low", got)
	}
	if got[0].Explains[0].Timing != Before {
		t.Errorf("checkout timing %q; want %q", got[0].Explains[0].Timing, Before)
	}
	if !hasReason(got[0], "checkout", "5m0s earlier") {
		t.Errorf("reasons %q; want one naming checkout, 5m0s earlier", got[0].Reasons)
	}
}

// W6: an effect 30 s "before" the cause is within a 1-minute bucket's rounding: too close.
func TestTooClose(t *testing.T) {
	got := Walk([]detect.Sick{sick("frontend", 0), sick("ad", 30*time.Second)},
		[]graph.Edge{edge("frontend", graph.ViaCall, "ad")}, Defaults())
	if len(got) != 1 || got[0].Component != "ad" || got[0].Confidence != Medium || got[0].Explains[0].Timing != TooClose {
		t.Fatalf("got %+v; want ad, medium, frontend too close", got)
	}
	if !hasReason(got[0], "too close to call") {
		t.Errorf("reasons %q; want one saying too close to call", got[0].Reasons)
	}
}

// W7: two unrelated problems are two causes, the one explaining more first.
func TestTwoIncidents(t *testing.T) {
	got := Walk(
		[]detect.Sick{sick("ad", 0), sick("kafka", time.Minute), sick("checkout", 2*time.Minute), sick("accounting", 2*time.Minute)},
		[]graph.Edge{
			edge("checkout", graph.ViaPublish, "kafka"),
			edge("kafka", graph.ViaConsume, "accounting"),
			edge("frontend", graph.ViaCall, "ad"),
		}, Defaults())
	if !slices.Equal(causeNames(got), []string{"kafka", "ad"}) {
		t.Fatalf("causes %v; want kafka, ad", causeNames(got))
	}
	if !slices.Equal(names(got[0].Explains), []string{"accounting", "checkout"}) {
		t.Errorf("kafka explains %v; want accounting, checkout", names(got[0].Explains))
	}
}

// W8: a healthy hop in the middle breaks the link: the data doesn't show the symptom passing
// through, so it isn't claimed.
func TestHealthyMiddle(t *testing.T) {
	got := Walk([]detect.Sick{sick("payment", 0), sick("frontend", time.Minute)},
		[]graph.Edge{edge("frontend", graph.ViaCall, "checkout"), edge("checkout", graph.ViaCall, "payment")}, Defaults())
	if len(got) != 2 || len(got[0].Explains) != 0 || len(got[1].Explains) != 0 {
		t.Fatalf("got %+v; want two separate causes", got)
	}
}

// W9: a cycle ends, and the one that turned sick first wins the tie.
func TestCycle(t *testing.T) {
	got := Walk([]detect.Sick{sick("a", time.Minute), sick("b", 0)},
		[]graph.Edge{edge("a", graph.ViaCall, "b"), edge("b", graph.ViaCall, "a")}, Defaults())
	if len(got) != 1 || got[0].Component != "b" || !slices.Equal(names(got[0].Explains), []string{"a"}) {
		t.Fatalf("got %+v; want b explaining a", got)
	}
}

// W10: a sick component the graph doesn't know is its own cause.
func TestNotInGraph(t *testing.T) {
	got := Walk([]detect.Sick{sick("flagd-ui", 0)}, nil, Defaults())
	if len(got) != 1 || got[0].Component != "flagd-ui" || got[0].Confidence != Medium {
		t.Fatalf("got %+v; want flagd-ui alone, medium", got)
	}
}

// W11: two sick dependencies explain the same one; the earlier wins it, the other stands alone.
func TestTie(t *testing.T) {
	got := Walk([]detect.Sick{sick("frontend", 2*time.Minute), sick("cart", time.Minute), sick("ad", 0)},
		[]graph.Edge{edge("frontend", graph.ViaCall, "ad"), edge("frontend", graph.ViaCall, "cart")}, Defaults())
	if !slices.Equal(causeNames(got), []string{"ad", "cart"}) {
		t.Fatalf("causes %v; want ad, cart", causeNames(got))
	}
	if !slices.Equal(names(got[0].Explains), []string{"frontend"}) || len(got[1].Explains) != 0 {
		t.Errorf("got %+v; want ad explaining frontend, cart alone", got)
	}
}

// W12: the same pair seen several ways (span and connection, two topics) is one link.
func TestDuplicates(t *testing.T) {
	conn := edge("fraud-detection", graph.ViaTCP, "kafka")
	conn.Origin, conn.Detail = graph.OriginConnection, "9092"
	orders := edge("kafka", graph.ViaConsume, "fraud-detection")
	orders.Detail = "orders"
	other := orders
	other.Detail = "orders.audited"
	got := Walk([]detect.Sick{sick("kafka", 0), sick("fraud-detection", time.Minute)},
		[]graph.Edge{conn, orders, other}, Defaults())
	if len(got) != 1 || !slices.Equal(names(got[0].Explains), []string{"fraud-detection"}) {
		t.Fatalf("got %+v; want kafka explaining fraud-detection once", got)
	}
}

func TestNothingSick(t *testing.T) {
	if got := Walk(nil, []graph.Edge{edge("a", graph.ViaCall, "b")}, Defaults()); len(got) != 0 {
		t.Errorf("got %+v; want no causes", got)
	}
}
