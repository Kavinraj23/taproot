package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"taproot/internal/baseline"
	"taproot/internal/detect"
	"taproot/internal/graph"
	"taproot/internal/incident"
	"taproot/internal/model"
	"taproot/internal/notify"
	"taproot/internal/rootcause"
	"taproot/internal/store"
)

// lookBack is how far back signals are read for a window of last: the window, plus WarmUp
// before it, so a component that started inside the window can be told apart from one that
// was there all along.
func lookBack(last time.Duration) time.Duration { return last + detect.WarmUp }

// judge is the step detect and the loop share: cut out what's warming up, then compare the
// rest of the window's signals with the baseline. series covers [to-lookBack(last), to).
// window is the window before the cut, so a component that just started still counts as watched.
//
// starts holds when containers last restarted; their memory isn't judged for a while after.
func judge(series []baseline.Series, starts map[string]time.Time, normal []baseline.Baseline, to time.Time, last time.Duration) (window []baseline.Series, sick []detect.Sick) {
	warm := detect.WarmingUp(series, to.Add(-lookBack(last)))
	window = trim(series, to.Add(-last))
	return window, detect.Detect(detect.TrimRestarted(detect.TrimWarmingUp(window, warm, detect.WarmUp), starts), normal, detect.Defaults())
}

// trim keeps each series' buckets that start at or after from.
func trim(series []baseline.Series, from time.Time) []baseline.Series {
	out := make([]baseline.Series, 0, len(series))
	for _, s := range series {
		i := 0
		for i < len(s.Times) && s.Times[i].Before(from) {
			i++
		}
		s.Times, s.Values = s.Times[i:], s.Values[i:]
		out = append(out, s)
	}
	return out
}

// blindWarn is how often the loop says that it still can't judge anything. An engine that stopped
// judging looks just like a healthy shop: no incidents.
const blindWarn = 5 * time.Minute

// maxLogs is how many kinds of log line an incident keeps.
const maxLogs = 10

// tickDeps is everything one check reads and writes, as functions so tests can fake them.
type tickDeps struct {
	complete func(ctx context.Context, now time.Time) error // an error while stored data is behind (complete.go)
	baseline func(ctx context.Context) (baseline.Set, []baseline.Baseline, error)
	series   func(ctx context.Context, from, to time.Time) ([]baseline.Series, error)
	starts   func(ctx context.Context, from, to time.Time) (map[string]time.Time, error)
	edges    func(ctx context.Context, since time.Time) ([]graph.Edge, error)
	open     func(ctx context.Context) ([]incident.Incident, error)
	apply    func(ctx context.Context, ch incident.Changes) ([]int64, error)
	example  func(ctx context.Context, services []string, from, to time.Time) (string, error)
	logs     func(ctx context.Context, services []string, trace string, from, to time.Time) ([]model.LogEvidence, error)
}

// tick is one check of the loop (M6 task 5): judge the last window, walk the graph to the
// likely causes, and bring the incident records in line with them. It starts from the open
// incidents in Postgres every time, so a restarted engine carries on with the same records.
// Any read failing stores nothing: open incidents are never closed for lack of data.
func tick(ctx context.Context, d tickDeps, now time.Time, last time.Duration) (incident.Changes, error) {
	if err := d.complete(ctx, now); err != nil {
		return incident.Changes{}, err
	}
	set, normal, err := d.baseline(ctx)
	if err != nil {
		return incident.Changes{}, err
	}
	series, err := d.series(ctx, now.Add(-lookBack(last)), now)
	if err != nil {
		return incident.Changes{}, err
	}
	starts, err := d.starts(ctx, now.Add(-last-detect.MemoryWarmUp), now)
	if err != nil {
		return incident.Changes{}, err
	}
	_, sick := judge(series, starts, normal, now, last)
	edges, err := d.edges(ctx, now.Add(-graphMaxAge))
	if err != nil {
		return incident.Changes{}, fmt.Errorf("graph: %w", err)
	}
	causes := rootcause.Walk(sick, edges, rootcause.Defaults())
	open, err := d.open(ctx)
	if err != nil {
		return incident.Changes{}, fmt.Errorf("open incidents: %w", err)
	}
	ch := incident.Plan(open, causes, now, incident.Defaults())
	if len(ch.Open)+len(ch.Update)+len(ch.Close) == 0 {
		return ch, nil
	}
	fill := func(in *incident.Incident) error {
		services := []string{in.Cause}
		for _, e := range in.Explains {
			services = append(services, e.Component)
		}
		trace, err := d.example(ctx, services, in.StartedAt, now)
		if err != nil {
			return err
		}
		if trace != "" {
			in.ExampleTrace = trace
		}
		if len(in.Explains) == 0 {
			// Nothing else is sick, but whatever talks to the cause may have said something: Kafka
			// itself doesn't log that a consumer fell behind.
			services = append(services, neighbours(in.Cause, edges)...)
		}
		logs, err := d.logs(ctx, services, in.ExampleTrace, in.StartedAt, now)
		if err != nil {
			return err
		}
		if len(logs) > 0 { // keep what was found earlier if the raw logs are gone
			in.Logs = logs
		}
		in.BaselineSet = set.ID
		return nil
	}
	for i := range ch.Open {
		if err := fill(&ch.Open[i]); err != nil {
			return incident.Changes{}, err
		}
	}
	for i := range ch.Update {
		if err := fill(&ch.Update[i]); err != nil {
			return incident.Changes{}, err
		}
	}
	ids, err := d.apply(ctx, ch)
	if err != nil {
		return incident.Changes{}, err
	}
	for i := range ch.Open {
		if i < len(ids) {
			ch.Open[i].ID = ids[i]
		}
	}
	return ch, nil
}

// neighbours returns the components with an arrow to or from c, sorted.
func neighbours(c string, edges []graph.Edge) []string {
	var out []string
	for _, e := range edges {
		switch c {
		case e.Source:
			out = append(out, e.Target)
		case e.Target:
			out = append(out, e.Source)
		}
	}
	slices.Sort(out)
	out = slices.Compact(out)
	return slices.DeleteFunc(out, func(o string) bool { return o == c })
}

// runLoop is `engine run`: a check every `every` until ctx ends. Trouble is logged when it
// starts and when it clears; every opened, re-graded and closed incident is logged.
func runLoop(ctx context.Context, every, last time.Duration) error {
	ch, err := store.Open(ctx, clickhouseConfig())
	if err != nil {
		return err
	}
	defer ch.Close()
	if err := ch.EnsureLogSchema(ctx); err != nil { // the processor makes it too; either may start first
		return err
	}
	bs, err := openBaselines(ctx)
	if err != nil {
		return err
	}
	defer bs.Close()
	incs, err := openIncidents(ctx)
	if err != nil {
		return err
	}
	defer incs.Close()
	gs, err := graph.Open(ctx, graph.Config{URL: graphURL()})
	if err != nil {
		return err
	}
	defer gs.Close()

	lag, closeLag, err := processorLag(strings.Split(envOr("TAPROOT_BROKERS", "localhost:9092"), ","))
	if err != nil {
		return err
	}
	defer closeLag()
	g := &gate{lag: lag, newest: ch.NewestPoint}

	d := tickDeps{
		complete: g.check,
		baseline: bs.Active,
		series:   ch.SignalSeries,
		starts:   ch.ContainerStarts,
		edges:    gs.Edges,
		open:     func(ctx context.Context) ([]incident.Incident, error) { return incs.List(ctx, false) },
		apply:    incs.Apply,
		example:  ch.ExampleTrace,
		logs: func(ctx context.Context, services []string, trace string, from, to time.Time) ([]model.LogEvidence, error) {
			return ch.LogEvidence(ctx, services, trace, from, to, maxLogs)
		},
	}
	mail, on, err := alertConfig(os.Getenv)
	if err != nil {
		return err
	}
	if on {
		as, err := notify.OpenStore(ctx, incident.Config{URL: graphURL()}, incs)
		if err != nil {
			return err
		}
		if err := as.EnsureSchema(ctx); err != nil {
			as.Close()
			return err
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			notify.Run(ctx, as, mail.Send, notify.Defaults(), log.Printf)
		}()
		defer func() { <-done; as.Close() }() // let a message in flight be noted as sent
		log.Printf("alerts: emailing %d address(es) through %s", len(mail.To), mail.Addr)
	} else {
		log.Printf("alerts: off (set TAPROOT_SMTP_ADDR to turn them on)")
	}
	log.Printf("engine: checking every %v over the last %v", every, last)
	t := time.NewTicker(every)
	defer t.Stop()
	failing := ""
	judged, warned := time.Now(), time.Now() // the last check that worked, and the last word about it
	grade := map[int64]string{}              // confidence last logged, so a change is logged once
	for {
		tctx, cancel := context.WithTimeout(ctx, every)
		changes, err := tick(tctx, d, time.Now().UTC(), last)
		cancel()
		g.after(err, time.Now())
		if err == nil {
			judged, warned = time.Now(), time.Now()
		}
		switch {
		case err != nil && ctx.Err() == nil && err.Error() != failing:
			log.Printf("engine: check failed, nothing stored, will retry: %v", err)
			failing = err.Error()
		case err != nil && ctx.Err() == nil && time.Since(warned) >= blindWarn:
			log.Printf("engine: WARNING: nothing judged for %v: %v", time.Since(judged).Round(time.Second), err)
			warned = time.Now()
		case err == nil && failing != "":
			log.Printf("engine: checks working again")
			failing = ""
		}
		for _, in := range changes.Open {
			log.Printf("incident #%d OPENED: %s since %s, confidence %s; %s", in.ID, in.Cause,
				in.StartedAt.Format(time.TimeOnly), in.Confidence, strings.Join(in.Reasons, "; "))
			grade[in.ID] = in.Confidence
		}
		for _, in := range changes.Update {
			if grade[in.ID] != in.Confidence {
				log.Printf("incident #%d %s: confidence now %s; %s", in.ID, in.Cause, in.Confidence, strings.Join(in.Reasons, "; "))
				grade[in.ID] = in.Confidence
			}
		}
		for _, in := range changes.Close {
			log.Printf("incident #%d CLOSED: %s, %s to %s", in.ID, in.Cause, in.StartedAt.Format(time.TimeOnly), in.EndedAt.Format(time.TimeOnly))
			delete(grade, in.ID)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// alertConfig reads where alerts go (M9). No TAPROOT_SMTP_ADDR means no alerts; settings that
// could never work stop the engine at start-up rather than at the first incident.
func alertConfig(getenv func(string) string) (notify.Email, bool, error) {
	or := func(name, fallback string) string {
		if v := getenv(name); v != "" {
			return v
		}
		return fallback
	}
	e := notify.Email{Addr: getenv("TAPROOT_SMTP_ADDR"), User: getenv("TAPROOT_SMTP_USER"), Password: getenv("TAPROOT_SMTP_PASSWORD"),
		From: or("TAPROOT_ALERT_FROM", "Taproot <taproot@localhost>"), GrafanaURL: or("TAPROOT_GRAFANA_URL", "http://localhost:3001")}
	if e.Addr == "" {
		return e, false, nil
	}
	for _, a := range strings.Split(getenv("TAPROOT_ALERT_TO"), ",") {
		if a = strings.TrimSpace(a); a != "" {
			e.To = append(e.To, a)
		}
	}
	if err := e.Validate(); err != nil {
		return e, false, fmt.Errorf("alert settings: %w", err)
	}
	return e, true, nil
}

func openIncidents(ctx context.Context) (*incident.Store, error) {
	s, err := incident.OpenStore(ctx, incident.Config{URL: graphURL()})
	if err != nil {
		return nil, err
	}
	if err := s.EnsureSchema(ctx); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// printIncidents is `engine incidents`: one block per incident, newest first.
func printIncidents(out io.Writer, ins []incident.Incident) {
	if len(ins) == 0 {
		fmt.Fprintln(out, "no incidents")
		return
	}
	for _, in := range ins {
		state := "OPEN"
		ended := "now"
		if in.EndedAt != nil {
			state, ended = "closed", in.EndedAt.Format(time.RFC3339)
		}
		fmt.Fprintf(out, "#%d %s  %s  %s → %s (last seen %s), confidence %s, baseline #%d\n", in.ID, state, in.Cause,
			in.StartedAt.Format(time.RFC3339), ended, in.LastSeen.Format(time.TimeOnly), in.Confidence, in.BaselineSet)
		w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
		for _, f := range in.Findings {
			fmt.Fprintf(w, "  sick:\t%s %s\t%s\tpeak %.1f\tnormal %.1f ± %.1f\n", f.Signal, f.Detail, f.Kind, f.Peak, f.Mean, f.StdDev)
		}
		for _, e := range in.Explains {
			fmt.Fprintf(w, "  explains:\t%s\t%s\t%s\n", e.Component, strings.Join(e.Path, " → "), e.Timing)
		}
		w.Flush()
		for _, r := range in.Reasons {
			fmt.Fprintf(out, "  because: %s\n", r)
		}
		for _, l := range in.Logs {
			seen := "new"
			if l.Before > 0 {
				seen = fmt.Sprintf("%d in the 10 min before", l.Before)
			}
			body := strings.Join(strings.Fields(l.Body), " ")
			if r := []rune(body); len(r) > 160 {
				body = string(r[:160]) + "…"
			}
			fmt.Fprintf(out, "  log: %s %s ×%d (%s): %s\n", l.Service, l.Severity, l.Count, seen, body)
		}
		if in.ExampleTrace != "" {
			fmt.Fprintf(out, "  example request: go run ./cmd/trace %s\n", in.ExampleTrace)
		}
	}
}
