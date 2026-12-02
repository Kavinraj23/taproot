package main

import (
	"testing"
	"time"
)

func TestParseOptionsDefaults(t *testing.T) {
	o, err := parseOptions(nil)
	if err != nil {
		t.Fatal(err)
	}
	want := options{once: false, schema: "", backfill: time.Hour}
	if o != want {
		t.Errorf("defaults = %+v, want %+v", o, want)
	}
}

// The proof script builds a throwaway graph in one pass: scripts/check-graph.sh.
func TestParseOptionsProof(t *testing.T) {
	o, err := parseOptions([]string{"-once", "-schema", "m5_proof_1", "-backfill", "30m"})
	if err != nil {
		t.Fatal(err)
	}
	want := options{once: true, schema: "m5_proof_1", backfill: 30 * time.Minute}
	if o != want {
		t.Errorf("options = %+v, want %+v", o, want)
	}
}

func TestParseOptionsBad(t *testing.T) {
	for _, args := range [][]string{{"-backfill", "soon"}, {"-backfill", "-5m"}, {"extra"}} {
		if _, err := parseOptions(args); err == nil {
			t.Errorf("parseOptions(%q) = nil error, want one", args)
		}
	}
}
