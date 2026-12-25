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

// The loop's view: checks every 30 s, each result handed back to the gate. Judging must resume
// about a minute after the trouble ends, not never.
func TestGateReopensInTheLoop(t *testing.T) {
	now := time.Date(2026, 12, 25, 19, 14, 0, 0, time.UTC)
	down := true
	g := &gate{
		lag: func(context.Context) (map[string]int64, error) {
			if down {
				return nil, errors.New("group is Empty")
			}
			return map[string]int64{"spans": 5}, nil
		},
		newest: func(context.Context) (time.Time, error) { return now, nil },
	}
	round := func(storeErr error) error {
		err := g.check(context.Background(), now)
		if err == nil {
			err = storeErr
		}
		g.after(err, now)
		now = now.Add(30 * time.Second)
		return err
	}
	// failed at 0 s, waiting at 30 s, judging at 60 s
	reopens := func(what string) {
		t.Helper()
		if err := round(nil); !errors.Is(err, errStragglers) {
			t.Errorf("%s, 30 s after: err = %v, want the wait", what, err)
		}
		for i := 60; i <= 120; i += 30 {
			if err := round(nil); err != nil {
				t.Errorf("%s, %d s after: err = %v, want judging again", what, i, err)
			}
		}
	}
	if round(nil) == nil {
		t.Fatal("judged while the group was Empty")
	}
	down = false
	reopens("processor back")
	if round(errors.New("clickhouse: no such host")) == nil {
		t.Fatal("no error")
	}
	reopens("store back")
}
