//go:build integration

package notify

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"taproot/internal/incident"
)

func TestStore(t *testing.T) {
	url := os.Getenv("TAPROOT_GRAPH_DB_URL")
	if url == "" {
		t.Skip("TAPROOT_GRAPH_DB_URL not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := incident.Config{URL: url, Schema: fmt.Sprintf("alerts_it_%d", time.Now().UnixNano())}
	incs, err := incident.OpenStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer incs.Close()
	if err := incs.EnsureSchema(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := OpenStore(ctx, cfg, incs)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	defer s.pool.Exec(context.Background(), "DROP SCHEMA "+pgx.Identifier{cfg.Schema}.Sanitize()+" CASCADE")

	open := func(cause string) int64 {
		ids, err := incs.Apply(ctx, incident.Changes{Open: []incident.Incident{{Cause: cause, StartedAt: time.Now(), LastSeen: time.Now(), Confidence: "high"}}})
		if err != nil {
			t.Fatal(err)
		}
		return ids[0]
	}
	end := func(id int64) {
		at := time.Now()
		if _, err := incs.Apply(ctx, incident.Changes{Close: []incident.Incident{{ID: id, EndedAt: &at}}}); err != nil {
			t.Fatal(err)
		}
	}
	due := func(hold time.Duration) []string {
		ds, err := s.Due(ctx, hold)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, d := range ds {
			out = append(out, d.Incident.Cause+" "+d.Kind)
		}
		return out
	}
	want := func(step string, got []string, w ...string) {
		t.Helper()
		if !reflect.DeepEqual(got, w) {
			t.Errorf("%s: due %v, want %v", step, got, w)
		}
	}

	old := open("past")
	end(old)
	stillOpen := open("before-alerts")
	for i := 0; i < 2; i++ {
		if err := s.EnsureSchema(ctx); err != nil {
			t.Fatal(err)
		}
	}
	want("the past isn't mailed", due(0))
	end(stillOpen)
	want("one open when alerts came on still gets its end", due(0), "before-alerts resolved")
	s.Sent(ctx, stillOpen, Resolved)

	id := open("kafka")
	want("held", due(time.Minute))
	want("opened", due(0), "kafka opened")
	end(id)
	want("no resolved before opened is out", due(0), "kafka opened")
	for i := 0; i < 2; i++ { // noting twice is fine
		if err := s.Sent(ctx, id, Opened); err != nil {
			t.Fatal(err)
		}
	}
	want("resolved", due(0), "kafka resolved")
	s.Sent(ctx, id, Resolved)
	want("done", due(0))

	stale := open("stale")
	s.pool.Exec(ctx, "UPDATE "+s.table("incidents")+" SET created_at = now() - interval '25 hours' WHERE id = $1", stale)
	want("a day-old one is history", due(0))
}
