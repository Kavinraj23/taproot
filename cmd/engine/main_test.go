package main

import (
	"strings"
	"testing"
	"time"

	"taproot/internal/rootcause"
)

var now = time.Date(2026, 12, 2, 5, 0, 0, 0, time.UTC)

func TestParseLearnLast(t *testing.T) {
	o, err := parseLearn([]string{"-last", "30m", "-note", "calm"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if !o.from.Equal(now.Add(-30*time.Minute)) || !o.to.Equal(now) || o.note != "calm" {
		t.Errorf("options = %+v", o)
	}
}

func TestParseLearnFromTo(t *testing.T) {
	o, err := parseLearn([]string{"-from", "2026-12-02T04:20:00Z", "-to", "2026-12-02T04:50:00Z"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if !o.from.Equal(time.Date(2026, 12, 2, 4, 20, 0, 0, time.UTC)) || !o.to.Equal(time.Date(2026, 12, 2, 4, 50, 0, 0, time.UTC)) {
		t.Errorf("options = %+v", o)
	}
}

// B5 and the other ways to ask for a bad window.
func TestParseLearnRejects(t *testing.T) {
	for name, args := range map[string][]string{
		"too short":       {"-last", "19m"},
		"from-to short":   {"-from", "2026-12-02T04:20:00Z", "-to", "2026-12-02T04:30:00Z"},
		"backwards":       {"-from", "2026-12-02T04:50:00Z", "-to", "2026-12-02T04:20:00Z"},
		"no window":       {},
		"both kinds":      {"-last", "30m", "-from", "2026-12-02T04:20:00Z", "-to", "2026-12-02T04:50:00Z"},
		"from without to": {"-from", "2026-12-02T04:20:00Z"},
		"bad time":        {"-from", "4:20", "-to", "4:50"},
		"in the future":   {"-from", "2026-12-02T04:50:00Z", "-to", "2026-12-02T06:00:00Z"},
		"extra argument":  {"-last", "30m", "now"},
	} {
		if _, err := parseLearn(args, now); err == nil {
			t.Errorf("%s: parseLearn(%q) = nil error", name, args)
		}
	}
}

func TestParseDetect(t *testing.T) {
	if last, to, err := parseDetect(nil, now); err != nil || last != 15*time.Minute || !to.Equal(now) {
		t.Errorf("parseDetect() = %v, %v, %v; want 15m ending now", last, to, err)
	}
	if last, to, err := parseDetect([]string{"-last", "30m"}, now); err != nil || last != 30*time.Minute || !to.Equal(now) {
		t.Errorf("parseDetect(-last 30m) = %v, %v, %v", last, to, err)
	}
	// Replaying a past window: the Kafka incident of 2026-12-02 ended at 04:27:42 in this clock.
	last, to, err := parseDetect([]string{"-last", "15m", "-to", "2026-12-02T04:27:42Z"}, now)
	if err != nil || last != 15*time.Minute || !to.Equal(time.Date(2026, 12, 2, 4, 27, 42, 0, time.UTC)) {
		t.Errorf("parseDetect(-to) = %v, %v, %v", last, to, err)
	}
	for _, args := range [][]string{{"-last", "10s"}, {"-last", "3h"}, {"-last", "x"}, {"extra"},
		{"-to", "07:27"}, {"-to", "2026-12-02T06:00:00Z"}} { // a bad time; the future
		if _, _, err := parseDetect(args, now); err == nil {
			t.Errorf("parseDetect(%q) = nil error", args)
		}
	}
}

func TestPrintCauses(t *testing.T) {
	t0 := time.Date(2026, 12, 2, 7, 0, 10, 0, time.UTC)
	causes := []rootcause.Cause{
		{Component: "kafka", Since: t0, Confidence: rootcause.High,
			Explains: []rootcause.Effect{
				{Component: "checkout", Since: t0.Add(30 * time.Second), Path: []string{"checkout", "kafka"}, Timing: rootcause.After},
				{Component: "frontend", Since: t0.Add(-30 * time.Second), Path: []string{"frontend", "checkout", "kafka"}, Timing: rootcause.TooClose},
			},
			Reasons: []string{"2 sick components depend on kafka"}},
		{Component: "ad", Since: t0, Confidence: rootcause.Medium, Reasons: []string{"nothing sick depends on ad"}},
	}
	var b strings.Builder
	printCauses(&b, causes)
	want := `likely cause 1: kafka since 07:00:10, confidence high
  explains checkout (checkout → kafka), sick 30s later
  explains frontend (frontend → checkout → kafka), sick 30s earlier: too close to call
  because: 2 sick components depend on kafka
likely cause 2: ad since 07:00:10, confidence medium
  because: nothing sick depends on ad
`
	if b.String() != want {
		t.Errorf("got\n%s\nwant\n%s", b.String(), want)
	}
}

func TestParseRun(t *testing.T) {
	if every, last, err := parseRun(nil); err != nil || every != 30*time.Second || last != 15*time.Minute {
		t.Errorf("parseRun() = %v, %v, %v; want 30s, 15m", every, last, err)
	}
	for _, args := range [][]string{{"-every", "1s"}, {"-every", "1h"}, {"-last", "10s"}, {"x"}} {
		if _, _, err := parseRun(args); err == nil {
			t.Errorf("parseRun(%q) = nil error", args)
		}
	}
}
