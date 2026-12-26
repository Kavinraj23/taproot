package notify

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"taproot/internal/incident"
)

type fakeLog struct {
	due  []Due
	sent map[string]bool
	err  error // from Sent
}

func (f *fakeLog) Due(context.Context, time.Duration) ([]Due, error) {
	var out []Due
	for _, d := range f.due {
		if !f.sent[fmt.Sprint(d.Incident.ID, d.Kind)] {
			out = append(out, d)
		}
	}
	return out, nil
}
func (f *fakeLog) Sent(_ context.Context, id int64, kind string) error {
	if f.err != nil {
		return f.err
	}
	f.sent[fmt.Sprint(id, kind)] = true
	return nil
}

func quietf(string, ...any) {}

// N5: a failed send isn't noted, stops the round, and goes out next time, in order, once.
func TestRoundRetries(t *testing.T) {
	l := &fakeLog{sent: map[string]bool{}, due: []Due{{incident.Incident{ID: 1}, Opened}, {incident.Incident{ID: 1}, Resolved}, {incident.Incident{ID: 2}, Opened}}}
	var out []string
	down := true
	send := func(_ context.Context, in incident.Incident, kind string) error {
		if down {
			return errors.New("mail server down")
		}
		out = append(out, fmt.Sprint(in.ID, kind))
		return nil
	}
	if err := round(context.Background(), l, send, Defaults(), quietf); err == nil || len(l.sent) != 0 {
		t.Fatalf("server down: err %v, noted %v", err, l.sent)
	}
	down = false
	for i := 0; i < 2; i++ {
		if err := round(context.Background(), l, send, Defaults(), quietf); err != nil {
			t.Fatal(err)
		}
	}
	if want := []string{"1opened", "1resolved", "2opened"}; !reflect.DeepEqual(out, want) {
		t.Errorf("sent %v, want %v", out, want)
	}
}

// N6: sent but not noted is sent again: twice is better than never.
func TestRoundAtLeastOnce(t *testing.T) {
	l := &fakeLog{sent: map[string]bool{}, due: []Due{{incident.Incident{ID: 1}, Opened}}, err: errors.New("postgres down")}
	n := 0
	send := func(context.Context, incident.Incident, string) error { n++; return nil }
	if err := round(context.Background(), l, send, Defaults(), quietf); err == nil {
		t.Error("the note failed, but round said nothing")
	}
	l.err = nil
	round(context.Background(), l, send, Defaults(), quietf)
	round(context.Background(), l, send, Defaults(), quietf)
	if n != 2 {
		t.Errorf("sent %d times, want 2", n)
	}
}

// N7: a shutdown just after the mail went out still notes it.
func TestRoundNotesDuringShutdown(t *testing.T) {
	l := &ctxLog{fakeLog{sent: map[string]bool{}, due: []Due{{incident.Incident{ID: 1}, Opened}}}}
	ctx, cancel := context.WithCancel(context.Background())
	round(ctx, l, func(context.Context, incident.Incident, string) error { cancel(); return nil }, Defaults(), quietf)
	if !l.sent["1opened"] {
		t.Error("not noted")
	}
}

type ctxLog struct{ fakeLog }

func (c *ctxLog) Sent(ctx context.Context, id int64, kind string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return c.fakeLog.Sent(ctx, id, kind)
}
