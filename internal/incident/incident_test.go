package incident

import (
	"testing"
	"time"

	"taproot/internal/detect"
	"taproot/internal/rootcause"
)

var t0 = time.Date(2026, 12, 2, 7, 20, 0, 0, time.UTC)

func cause(component string, since time.Time, conf string) rootcause.Cause {
	return rootcause.Cause{Component: component, Since: since, Confidence: conf,
		Reasons:  []string{conf + " because"},
		Findings: []detect.Finding{{Component: component, Signal: "consumer_lag", Since: since, Until: t0, Peak: 909}}, // abnormal until now
		Explains: []rootcause.Effect{{Component: "fraud-detection", Since: since, Path: []string{"fraud-detection", component}, Timing: rootcause.TooClose}},
	}
}

func open(id int64, component string, started, lastSeen time.Time) Incident {
	return Incident{ID: id, Cause: component, StartedAt: started, LastSeen: lastSeen, Confidence: rootcause.Medium}
}

// I1
func TestPlanOpensNew(t *testing.T) {
	ch := Plan(nil, []rootcause.Cause{cause("kafka", t0.Add(-30*time.Second), rootcause.Medium)}, t0, Defaults())
	if len(ch.Open) != 1 || len(ch.Update) != 0 || len(ch.Close) != 0 {
		t.Fatalf("changes = %+v; want one open", ch)
	}
	in := ch.Open[0]
	if in.ID != 0 || in.Cause != "kafka" || !in.StartedAt.Equal(t0.Add(-30*time.Second)) || !in.LastSeen.Equal(t0) ||
		in.Confidence != rootcause.Medium || len(in.Explains) != 1 || len(in.Findings) != 1 || len(in.Reasons) != 1 || in.EndedAt != nil {
		t.Errorf("opened %+v", in)
	}
}

// I2
func TestPlanUpdatesOpen(t *testing.T) {
	was := open(7, "kafka", t0.Add(-time.Minute), t0.Add(-30*time.Second))
	ch := Plan([]Incident{was}, []rootcause.Cause{cause("kafka", t0.Add(-20*time.Second), rootcause.High)}, t0, Defaults())
	if len(ch.Open) != 0 || len(ch.Update) != 1 || len(ch.Close) != 0 {
		t.Fatalf("changes = %+v; want one update", ch)
	}
	in := ch.Update[0]
	if in.ID != 7 || !in.StartedAt.Equal(t0.Add(-time.Minute)) || !in.LastSeen.Equal(t0) || in.Confidence != rootcause.High {
		t.Errorf("updated %+v; want id 7, started kept at -1m, last seen now, high", in)
	}
	// A later look can date the start earlier (more data before it in the window): keep the earliest.
	ch = Plan([]Incident{was}, []rootcause.Cause{cause("kafka", t0.Add(-2*time.Minute), rootcause.High)}, t0, Defaults())
	if !ch.Update[0].StartedAt.Equal(t0.Add(-2 * time.Minute)) {
		t.Errorf("started %v; want the earlier -2m", ch.Update[0].StartedAt)
	}
}

// I3 and I4
func TestPlanCloses(t *testing.T) {
	recent := open(1, "kafka", t0.Add(-10*time.Minute), t0.Add(-2*time.Minute))
	if ch := Plan([]Incident{recent}, nil, t0, Defaults()); len(ch.Open)+len(ch.Update)+len(ch.Close) != 0 {
		t.Errorf("gone 2 min: changes %+v; want none", ch)
	}
	old := open(2, "ad", t0.Add(-20*time.Minute), t0.Add(-5*time.Minute))
	ch := Plan([]Incident{old}, nil, t0, Defaults())
	if len(ch.Close) != 1 || ch.Close[0].ID != 2 || ch.Close[0].EndedAt == nil || !ch.Close[0].EndedAt.Equal(t0.Add(-5*time.Minute)) {
		t.Errorf("gone 5 min: changes %+v; want #2 closed, ended at its last seen", ch)
	}
}

// I5, and I6: a cause back after its incident was closed has no open incident, so it's new.
func TestPlanSeveral(t *testing.T) {
	ch := Plan([]Incident{open(3, "kafka", t0.Add(-time.Minute), t0.Add(-30*time.Second))},
		[]rootcause.Cause{cause("kafka", t0, rootcause.Medium), cause("email", t0, rootcause.Medium), cause("ad", t0, rootcause.Medium)},
		t0, Defaults())
	if len(ch.Update) != 1 || ch.Update[0].ID != 3 || len(ch.Open) != 2 || ch.Open[0].Cause != "email" || ch.Open[1].Cause != "ad" {
		t.Errorf("changes %+v; want kafka #3 updated, email and ad opened in cause order", ch)
	}
}

// stale is a cause still in the window (its run hasn't left the look-back yet) but no longer
// abnormal since until.
func stale(component string, until time.Time) rootcause.Cause {
	c := cause(component, until.Add(-5*time.Minute), rootcause.Medium)
	c.Findings[0].Until = until
	return c
}

// I7: the fever ended 6 minutes ago although it's still in the window: the incident closes,
// ending when the cause was last abnormal, and nothing new opens.
func TestPlanClosesWhenOverButInWindow(t *testing.T) {
	was := open(1, "kafka", t0.Add(-15*time.Minute), t0.Add(-6*time.Minute))
	ch := Plan([]Incident{was}, []rootcause.Cause{stale("kafka", t0.Add(-6*time.Minute))}, t0, Defaults())
	if len(ch.Open) != 0 || len(ch.Update) != 0 || len(ch.Close) != 1 || !ch.Close[0].EndedAt.Equal(t0.Add(-6*time.Minute)) {
		t.Errorf("changes %+v; want #1 closed at -6m, nothing opened", ch)
	}
}

// I8: an old fever with no open incident (closed already) doesn't open a duplicate.
func TestPlanNoDuplicateFromOldFever(t *testing.T) {
	if ch := Plan(nil, []rootcause.Cause{stale("kafka", t0.Add(-6*time.Minute))}, t0, Defaults()); len(ch.Open) != 0 {
		t.Errorf("opened %+v; want nothing (the fever ended 6 minutes ago)", ch.Open)
	}
}

// I9: over for 2 minutes only: still open; last seen is when it was last abnormal, not now.
func TestPlanLastSeenIsLastAbnormal(t *testing.T) {
	was := open(1, "kafka", t0.Add(-15*time.Minute), t0.Add(-3*time.Minute))
	ch := Plan([]Incident{was}, []rootcause.Cause{stale("kafka", t0.Add(-2*time.Minute))}, t0, Defaults())
	if len(ch.Update) != 1 || len(ch.Close) != 0 || !ch.Update[0].LastSeen.Equal(t0.Add(-2*time.Minute)) {
		t.Errorf("changes %+v; want #1 updated, last seen -2m", ch)
	}
}
