// Package incident keeps the engine's incident records (M6 task 5, docs/decisions/0010): one
// record per episode of a likely cause, written while it lasts and kept for good (design
// section 5, Storage: "an incident record per root-cause finding (cause, time window, trace
// IDs used, key metric values), kept permanently").
//
// The engine is stateless (design section 5): every check starts from the open incidents in
// Postgres, so a restarted engine carries on with the same records instead of opening new ones.
package incident

import (
	"time"

	"taproot/internal/detect"
	"taproot/internal/model"
	"taproot/internal/rootcause"
)

// Incident is one episode of one likely cause.
type Incident struct {
	ID           int64 // 0 until stored
	Cause        string
	StartedAt    time.Time  // the cause's Since; the earliest any check has dated it
	LastSeen     time.Time  // the last time its cause was abnormal (its findings' latest Until)
	EndedAt      *time.Time // nil while open; LastSeen once closed
	Confidence   string
	Reasons      []string
	Explains     []rootcause.Effect
	Findings     []detect.Finding    // the cause's own sick signals, with their numbers against normal
	Logs         []model.LogEvidence // the log lines that match it (M8), kept past the raw logs' 48 hours
	ExampleTrace string              // one request through the sick services (the slowest), or ""
	BaselineSet  int64               // the baseline it was judged against
}

// Open reports whether the incident is still going.
func (in Incident) Open() bool { return in.EndedAt == nil }

// Params are the matching rules.
type Params struct {
	// ResolveAfter: an incident whose cause hasn't been abnormal for this long is over. Long
	// enough that a quiet spell (a few buckets back in range during an incident) doesn't split
	// it in two.
	ResolveAfter time.Duration
}

// Defaults: 5 minutes.
func Defaults() Params { return Params{ResolveAfter: 5 * time.Minute} }

// Changes is what one check does to the records.
type Changes struct {
	Open   []Incident // new, ID 0
	Update []Incident // still going, refreshed
	Close  []Incident // ended
}

// Plan matches this check's causes against the open incidents, by cause component. A cause is
// "fresh" if it was abnormal within ResolveAfter of now (its findings' latest Until): the
// window looks back 15 minutes, so a fever that's over can still be named for a while.
//   - a fresh cause with an open incident updates it: the start keeps the earliest date, last
//     seen becomes when the cause was last abnormal, and confidence, reasons, effects and
//     findings become the latest;
//   - a fresh cause without one opens a new incident (including a cause back after its last
//     incident was closed: a new episode);
//   - an open incident whose cause hasn't been abnormal for ResolveAfter is closed, ending when
//     it was last abnormal. A cause that's named but over doesn't open a duplicate.
//
// Example trace and baseline are filled in by the caller.
func Plan(open []Incident, causes []rootcause.Cause, now time.Time, p Params) Changes {
	byCause := make(map[string]Incident, len(open))
	for _, in := range open {
		byCause[in.Cause] = in
	}
	var ch Changes
	fresh := map[string]bool{}
	for _, c := range causes {
		seen := lastAbnormal(c, now)
		in, ok := byCause[c.Component]
		if ok && seen.After(in.LastSeen) {
			in.LastSeen = seen
			byCause[c.Component] = in // so a close below ends at the latest
		}
		if now.Sub(seen) >= p.ResolveAfter {
			continue // over: closes below if it had an incident, opens nothing
		}
		fresh[c.Component] = true
		if !ok {
			in = Incident{Cause: c.Component, StartedAt: c.Since, LastSeen: seen}
		}
		if c.Since.Before(in.StartedAt) {
			in.StartedAt = c.Since
		}
		in.Confidence, in.Reasons, in.Explains, in.Findings = c.Confidence, c.Reasons, c.Explains, c.Findings
		if ok {
			ch.Update = append(ch.Update, in)
		} else {
			ch.Open = append(ch.Open, in)
		}
	}
	for _, was := range open {
		in := byCause[was.Cause]
		if fresh[in.Cause] || now.Sub(in.LastSeen) < p.ResolveAfter {
			continue
		}
		ended := in.LastSeen
		in.EndedAt = &ended
		ch.Close = append(ch.Close, in)
	}
	return ch
}

// lastAbnormal is the latest Until of the cause's findings, or now if none says.
func lastAbnormal(c rootcause.Cause, now time.Time) time.Time {
	var t time.Time
	for _, f := range c.Findings {
		if f.Until.After(t) {
			t = f.Until
		}
	}
	if t.IsZero() {
		return now
	}
	return t
}
