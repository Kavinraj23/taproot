package notify

import (
	"context"
	"time"

	"taproot/internal/incident"
)

// Due is one message to send.
type Due struct {
	Incident incident.Incident
	Kind     string
}

// Log remembers what was sent (internal/incident keeps it in Postgres, next to the incidents).
type Log interface {
	// Due lists the messages not sent yet: opened, for incidents recorded at least hold ago,
	// and resolved, for ended ones whose opened message went out. Oldest first.
	Due(ctx context.Context, hold time.Duration) ([]Due, error)
	Sent(ctx context.Context, incidentID int64, kind string) error
}

// Params are the loop's timings.
type Params struct {
	// Hold is how long after an incident is recorded its message waits. Symptoms turn abnormal
	// after their cause, so a message sent at once would often say "affects nothing".
	Hold    time.Duration
	Every   time.Duration // how often to look
	Timeout time.Duration // the most one send may take
}

// Defaults: hold a minute, look every 10 seconds.
func Defaults() Params {
	return Params{Hold: time.Minute, Every: 10 * time.Second, Timeout: 20 * time.Second}
}

// Run sends due messages until ctx ends. It has its own loop, apart from the engine's checks: a
// slow or dead mail server must never hold up finding causes. A message is noted as sent only
// after the server took it, so a failure is tried again every round, across restarts too. A
// crash between the two sends it twice, never zero times: at-least-once, as in the pipeline.
func Run(ctx context.Context, l Log, send func(context.Context, incident.Incident, string) error, p Params, logf func(string, ...any)) {
	t := time.NewTicker(p.Every)
	defer t.Stop()
	failing := false
	for {
		err := round(ctx, l, send, p, logf)
		switch {
		case err != nil && ctx.Err() == nil && !failing:
			logf("alerts: %v (will keep trying; logged once until it clears)", err)
			failing = true
		case err == nil && failing:
			logf("alerts: sending again")
			failing = false
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// round sends everything due, stopping at the first failure so messages stay in order.
func round(ctx context.Context, l Log, send func(context.Context, incident.Incident, string) error, p Params, logf func(string, ...any)) error {
	qctx, cancel := context.WithTimeout(ctx, p.Timeout)
	due, err := l.Due(qctx, p.Hold)
	cancel()
	if err != nil {
		return err
	}
	for _, d := range due {
		sctx, cancel := context.WithTimeout(ctx, p.Timeout)
		err := send(sctx, d.Incident, d.Kind)
		cancel()
		if err != nil {
			return err
		}
		// Not ctx: once the mail is out, a shutdown must not stop it being noted.
		nctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.Timeout)
		err = l.Sent(nctx, d.Incident.ID, d.Kind)
		cancel()
		if err != nil {
			return err
		}
		logf("alerts: sent %s for incident #%d (%s)", d.Kind, d.Incident.ID, d.Incident.Cause)
	}
	return nil
}
