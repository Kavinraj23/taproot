package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Nothing is judged while the processor is behind, Redpanda can't be asked or the agent is
// silent, nor for a minute after the last of these.
func TestGate(t *testing.T) {
	now := time.Date(2026, 12, 25, 19, 0, 0, 0, time.UTC)
	lag, lagErr, age := int64(5), error(nil), time.Second
	g := &gate{
		lag:    func(context.Context) (map[string]int64, error) { return map[string]int64{"spans": lag}, lagErr },
		newest: func(context.Context) (time.Time, error) { return now.Add(-age), nil },
	}
	ok := func(want bool, what string) {
		t.Helper()
		if err := g.check(context.Background(), now); (err == nil) != want {
			t.Errorf("%s: err = %v, want ok = %v", what, err, want)
		}
	}
	ok(true, "healthy at start-up")
	for what, breakIt := range map[string]func(){
		"processor behind":    func() { lag = 562457 },
		"redpanda not asked":  func() { lagErr = errors.New("down") },
		"agent silent":        func() { age = time.Minute },
		"a store unreachable": func() { g.behind(now) },
	} {
		breakIt()
		ok(false, what)
		lag, lagErr, age = 5, nil, time.Second
		now = now.Add(30 * time.Second)
		ok(false, what+", 30 s after")
		now = now.Add(31 * time.Second)
		ok(true, what+", 61 s after")
	}
}
