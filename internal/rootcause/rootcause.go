// Package rootcause names the likely cause among the sick components (M6 task 4, design
// section 5, Analysis; docs/decisions/0010): "walk the dependency graph from the flagged
// services to a shared flagged dependency, and confirm it turned abnormal first".
//
// Two kinds of evidence:
//   - structure: the dependency graph (M5). A sick component that other sick components
//     depend on explains their symptoms;
//   - timing: task 3's Since. A cause turns abnormal before its effects.
//
// When both agree the answer is confident; when they disagree the cause is still named, but
// with low confidence and the reason why.
//
// Pure functions, no I/O. This is hand-written piece 3 in CLAUDE.md, written by Claude at the
// user's request (2026-12-02).
package rootcause

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"taproot/internal/detect"
	"taproot/internal/graph"
)

// Confidence levels.
const (
	High   = "high"   // explains other sick components, and turned sick before all of them
	Medium = "medium" // alone (nothing to cross-check), or some timing too close to call
	Low    = "low"    // structure and timing disagree: something it explains turned sick clearly earlier
)

// Timing of one effect against its cause.
const (
	After    = "after"     // the effect turned sick at least AgreeGap after the cause
	TooClose = "too close" // within the buckets' rounding of each other
	Before   = "before"    // the effect turned sick at least ContradictGap before the cause
)

// Params are the timing rules.
type Params struct {
	AgreeGap      time.Duration // the cause must be sick at least this long before an effect for "after"
	ContradictGap time.Duration // an effect sick at least this long before the cause is "before"
}

// Defaults: AgreeGap is one fine bucket (10 s), so the same bucket doesn't count as "first".
// ContradictGap is one coarse bucket (1 min): a span signal's Since is the start of its
// minute, so an effect can look up to a minute earlier than it really turned sick.
func Defaults() Params {
	return Params{AgreeGap: 10 * time.Second, ContradictGap: time.Minute}
}

// Effect is one sick component a cause explains.
type Effect struct {
	Component string
	Since     time.Time
	Path      []string // effect → … → cause, every hop sick
	Timing    string   // After, TooClose or Before
}

// Cause is one likely root cause.
type Cause struct {
	Component  string
	Since      time.Time
	Findings   []detect.Finding // why the cause itself is sick
	Explains   []Effect         // the sick components whose symptoms it explains, by Since
	Confidence string
	Reasons    []string // plain sentences behind the confidence
}

// Walk returns the likely causes among sick, using edges as the dependency graph. Every sick
// component ends up either as a cause or explained by exactly one. Causes come out in order of
// how much they explain.
func Walk(sick []detect.Sick, edges []graph.Edge, p Params) []Cause {
	byName := make(map[string]detect.Sick, len(sick))
	for _, s := range sick {
		byName[s.Component] = s
	}
	deps := dependsOn(edges)

	// reach[c][x] is the path from x down to c through sick components: "c explains x".
	reach := map[string]map[string][]string{}
	for _, s := range sick {
		for c, path := range walkDown(s.Component, deps, byName) {
			if reach[c] == nil {
				reach[c] = map[string][]string{}
			}
			reach[c][s.Component] = path
		}
	}

	// Pick greedily: the sick component explaining the most of those still unexplained wins;
	// it and what it explains are then done. A dependency explains everything its dependents
	// explain, plus them, so the bottom of a chain always beats the components above it.
	remaining := map[string]bool{}
	for _, s := range sick {
		remaining[s.Component] = true
	}
	var causes []Cause
	for len(remaining) > 0 {
		best, bestCovered := "", []string(nil)
		for c := range remaining {
			var covered []string
			for x := range reach[c] {
				if remaining[x] {
					covered = append(covered, x)
				}
			}
			if best == "" || better(c, len(covered), best, len(bestCovered), byName) {
				best, bestCovered = c, covered
			}
		}
		causes = append(causes, explain(byName[best], bestCovered, reach[best], byName, p))
		delete(remaining, best)
		for _, x := range bestCovered {
			delete(remaining, x)
		}
	}
	return causes
}

// dependsOn turns the graph's arrows into "who depends on whom". Calls, database queries,
// publishing and TCP connections all point from the one that depends to the one it needs.
// A consume arrow follows the data instead (kafka → reader), so it's turned around (decision
// 0009, task 2). Pairs seen several ways count once.
func dependsOn(edges []graph.Edge) map[string][]string {
	set := map[string]map[string]bool{}
	add := func(from, to string) {
		if from == to {
			return
		}
		if set[from] == nil {
			set[from] = map[string]bool{}
		}
		set[from][to] = true
	}
	for _, e := range edges {
		if e.Via == graph.ViaConsume {
			add(e.Target, e.Source)
		} else {
			add(e.Source, e.Target)
		}
	}
	out := make(map[string][]string, len(set))
	for from, tos := range set {
		for to := range tos {
			out[from] = append(out[from], to)
		}
		slices.Sort(out[from]) // a fixed order, so paths come out the same every run
	}
	return out
}

// walkDown visits everything start depends on, directly or not, stepping only onto sick
// components (breadth first, so each path is a shortest one). A healthy component in the
// middle stops the walk: the data doesn't show the symptom passing through it. It returns each
// sick component reached with the path from start to it.
func walkDown(start string, deps map[string][]string, sick map[string]detect.Sick) map[string][]string {
	from := map[string]string{start: ""} // visited, and the step we came from
	queue := []string{start}
	found := map[string][]string{}
	for len(queue) > 0 {
		at := queue[0]
		queue = queue[1:]
		for _, next := range deps[at] {
			if _, seen := from[next]; seen {
				continue // a cycle, or reached already by a path as short
			}
			if _, ok := sick[next]; !ok {
				continue
			}
			from[next] = at
			queue = append(queue, next)
			var path []string
			for n := next; n != ""; n = from[n] {
				path = append(path, n)
			}
			slices.Reverse(path) // start → … → next
			found[next] = path
		}
	}
	return found
}

// better says whether candidate c beats the current best: it explains more, or as much and
// turned sick earlier, or as early and comes first by name (so the answer never depends on map
// order).
func better(c string, n int, best string, bestN int, sick map[string]detect.Sick) bool {
	if n != bestN {
		return n > bestN
	}
	if cs, bs := sick[c].Since, sick[best].Since; !cs.Equal(bs) {
		return cs.Before(bs)
	}
	return c < best
}

// explain builds one Cause: the effects with their timing, and the confidence with its reasons.
func explain(cause detect.Sick, covered []string, paths map[string][]string, sick map[string]detect.Sick, p Params) Cause {
	c := Cause{Component: cause.Component, Since: cause.Since, Findings: cause.Findings}
	for _, x := range covered {
		gap := sick[x].Since.Sub(cause.Since) // positive: the effect came later
		timing := TooClose
		switch {
		case gap >= p.AgreeGap:
			timing = After
		case gap <= -p.ContradictGap:
			timing = Before
		}
		c.Explains = append(c.Explains, Effect{Component: x, Since: sick[x].Since, Path: paths[x], Timing: timing})
	}
	slices.SortFunc(c.Explains, func(a, b Effect) int {
		if d := a.Since.Compare(b.Since); d != 0 {
			return d
		}
		return strings.Compare(a.Component, b.Component)
	})

	if len(c.Explains) == 0 {
		c.Confidence = Medium
		c.Reasons = []string{fmt.Sprintf("nothing sick depends on %s, so it's the only sick component in its part of the graph: nothing to cross-check it with", c.Component)}
		return c
	}
	var before, close []string
	for _, e := range c.Explains {
		gap := e.Since.Sub(c.Since)
		switch e.Timing {
		case Before:
			before = append(before, fmt.Sprintf("%s turned sick %s earlier than %s: structure and timing disagree", e.Component, -gap, c.Component))
		case TooClose:
			close = append(close, fmt.Sprintf("%s turned sick within %s of %s: too close to call which came first", e.Component, gap.Abs(), c.Component))
		}
	}
	switch {
	case len(before) > 0:
		c.Confidence, c.Reasons = Low, append(before, close...)
	case len(close) > 0:
		c.Confidence, c.Reasons = Medium, close
	default:
		c.Confidence = High
		c.Reasons = []string{fmt.Sprintf("%d sick %s on %s, and %s turned sick first",
			len(c.Explains), plural(len(c.Explains), "component depends", "components depend"), c.Component, c.Component)}
	}
	return c
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
