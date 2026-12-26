// Command engine is Taproot's root-cause engine (M6, docs/decisions/0010).
//
//	engine baseline -last 30m [-note TEXT]                     learn and freeze a baseline from a calm window
//	engine baseline -from 2026-12-02T04:20:00Z -to ...Z       the same, for an exact window
//	engine baseline show                                       print the active baseline
//	engine detect [-last 15m] [-to RFC3339]                    who's sick in that window, since when, and the likely cause
//
//	engine run [-every 30s] [-last 15m]                        check by itself, keeping incident records (task 5)
//	engine incidents [-all]                                    the open (or all) incident records
//
// detect also names the likely cause from the dependency graph (task 4).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"taproot/internal/baseline"
	"taproot/internal/detect"
	"taproot/internal/graph"
	"taproot/internal/rootcause"
	"taproot/internal/store"
)

// MinWindow is the shortest window a baseline is learned from: enough 1-minute span buckets to
// mean something, and a guard against a quick `-last 5m` that happens to catch an incident.
const MinWindow = 20 * time.Minute

// minCoverage: a signal with values in fewer than half its buckets is skipped.
const minCoverage = 0.5

const usage = `usage:
  engine baseline -last 30m [-note TEXT]
  engine baseline -from RFC3339 -to RFC3339 [-note TEXT]
  engine baseline show
  engine detect [-last 15m] [-to RFC3339]
  engine run [-every 30s] [-last 15m]
  engine incidents [-all]`

// parseDetect reads detect's window: -last, how far back to look (15 minutes by default, so a
// 12-minute trend fits; 1m to 2h), ending at -to (now by default; an RFC 3339 time replays a
// past window, which stays in ClickHouse for 48 hours).
func parseDetect(args []string, now time.Time) (time.Duration, time.Time, error) {
	fs := flag.NewFlagSet("detect", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	last := fs.Duration("last", 15*time.Minute, "how far back to look")
	toFlag := fs.String("to", "", "end of the window (RFC 3339; default now)")
	if err := fs.Parse(args); err != nil {
		return 0, time.Time{}, err
	}
	if fs.NArg() > 0 {
		return 0, time.Time{}, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	if *last < time.Minute || *last > 2*time.Hour {
		return 0, time.Time{}, fmt.Errorf("-last %v: want between 1m and 2h", *last)
	}
	to := now.UTC()
	if *toFlag != "" {
		t, err := time.Parse(time.RFC3339, *toFlag)
		if err != nil {
			return 0, time.Time{}, fmt.Errorf("-to: %w", err)
		}
		if t.After(now) {
			return 0, time.Time{}, errors.New("-to is in the future")
		}
		to = t.UTC()
	}
	return *last, to, nil
}

type learnOptions struct {
	from, to time.Time
	note     string
}

func parseLearn(args []string, now time.Time) (learnOptions, error) {
	var o learnOptions
	var last time.Duration
	var from, to string
	fs := flag.NewFlagSet("baseline", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.DurationVar(&last, "last", 0, "learn from the window ending now")
	fs.StringVar(&from, "from", "", "window start (RFC 3339)")
	fs.StringVar(&to, "to", "", "window end (RFC 3339)")
	fs.StringVar(&o.note, "note", "", "a note kept with the baseline")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	switch {
	case last != 0 && (from != "" || to != ""):
		return o, errors.New("give either -last or -from/-to, not both")
	case last != 0:
		o.from, o.to = now.Add(-last), now
	case from != "" && to != "":
		var err error
		if o.from, err = time.Parse(time.RFC3339, from); err != nil {
			return o, fmt.Errorf("-from: %w", err)
		}
		if o.to, err = time.Parse(time.RFC3339, to); err != nil {
			return o, fmt.Errorf("-to: %w", err)
		}
	default:
		return o, errors.New("pick the calm window: -last 30m, or -from and -to")
	}
	o.from, o.to = o.from.UTC(), o.to.UTC()
	switch {
	case !o.from.Before(o.to):
		return o, errors.New("the window ends before it starts")
	case o.to.After(now):
		return o, errors.New("the window ends in the future")
	case o.to.Sub(o.from) < MinWindow:
		return o, fmt.Errorf("the window is %v; a baseline needs at least %v of calm data", o.to.Sub(o.from), MinWindow)
	}
	return o, nil
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "engine:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if len(args) == 0 || (args[0] != "baseline" && args[0] != "detect" && args[0] != "run" && args[0] != "incidents") {
		return errors.New(usage)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if args[0] == "run" { // runs until stopped: no overall timeout
		every, last, err := parseRun(args[1:])
		if err != nil {
			return fmt.Errorf("%w\n%s", err, usage)
		}
		return runLoop(ctx, every, last)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	if args[0] == "incidents" {
		all := len(args) == 2 && args[1] == "-all"
		if len(args) > 2 || (len(args) == 2 && !all) {
			return errors.New(usage)
		}
		incs, err := openIncidents(ctx)
		if err != nil {
			return err
		}
		defer incs.Close()
		ins, err := incs.List(ctx, all)
		if err != nil {
			return err
		}
		printIncidents(out, ins)
		return nil
	}

	if args[0] == "detect" {
		last, to, err := parseDetect(args[1:], time.Now().UTC())
		if err != nil {
			return fmt.Errorf("%w\n%s", err, usage)
		}
		return runDetect(ctx, out, last, to)
	}

	if len(args) == 2 && args[1] == "show" {
		bs, err := openBaselines(ctx)
		if err != nil {
			return err
		}
		defer bs.Close()
		set, rows, err := bs.Active(ctx)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "active baseline #%d, learned %s from %s to %s (%v)%s\n", set.ID,
			set.Created.Format(time.RFC3339), set.From.Format(time.RFC3339), set.To.Format(time.RFC3339),
			set.To.Sub(set.From), noteSuffix(set.Note))
		printBaselines(out, rows)
		return nil
	}

	o, err := parseLearn(args[1:], time.Now().UTC())
	if err != nil {
		return fmt.Errorf("%w\n%s", err, usage)
	}
	ch, err := store.Open(ctx, clickhouseConfig())
	if err != nil {
		return err
	}
	defer ch.Close()
	series, err := ch.SignalSeries(ctx, o.from, o.to)
	if err != nil {
		return err
	}
	kept, skipped, suspicious := baseline.Learn(series, minCoverage)
	if len(kept) == 0 {
		return fmt.Errorf("no signal had enough data between %s and %s; is the pipeline running?",
			o.from.Format(time.RFC3339), o.to.Format(time.RFC3339))
	}
	bs, err := openBaselines(ctx)
	if err != nil {
		return err
	}
	defer bs.Close()
	id, err := bs.SaveSet(ctx, o.from, o.to, o.note, kept)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "learned baseline #%d from %s to %s (%v): %d signals%s\n", id,
		o.from.Format(time.RFC3339), o.to.Format(time.RFC3339), o.to.Sub(o.from), len(kept), noteSuffix(o.note))
	printBaselines(out, kept)
	if len(skipped) > 0 {
		fmt.Fprintln(out, "\nskipped, not enough data:")
		for _, s := range skipped {
			fmt.Fprintf(out, "  %s %s %s (%d of %d buckets)\n", s.Component, s.Signal, s.Detail, len(s.Values), s.Expected)
		}
	}
	if len(suspicious) > 0 {
		fmt.Fprintf(out, "\nCHECK THESE: p95 over %d× the median. Either something was wrong during the window, or the signal is too noisy to trust:\n", baseline.SuspiciousRatio)
		for _, b := range suspicious {
			fmt.Fprintf(out, "  %s %s %s: median %.1f, p95 %.1f\n", b.Component, b.Signal, b.Detail, b.P50, b.P95)
		}
		fmt.Fprintln(out, "If something was wrong, learn again over a calmer window; the newest baseline is the one used.")
	}
	return nil
}

// runDetect compares the last window of every signal with the active baseline and prints who's
// sick, earliest first. Nobody sick is a normal outcome, not an error.
func runDetect(ctx context.Context, out io.Writer, last time.Duration, to time.Time) error {
	bs, err := openBaselines(ctx)
	if err != nil {
		return err
	}
	defer bs.Close()
	set, normal, err := bs.Active(ctx)
	if err != nil {
		return err
	}
	ch, err := store.Open(ctx, clickhouseConfig())
	if err != nil {
		return err
	}
	defer ch.Close()
	all, err := ch.SignalSeries(ctx, to.Add(-lookBack(last)), to)
	if err != nil {
		return err
	}
	starts, err := ch.ContainerStarts(ctx, to.Add(-last-detect.MemoryWarmUp), to)
	if err != nil {
		return err
	}
	series, sick := judge(all, starts, normal, to, last) // components that just started aren't judged yet

	components := map[string]bool{}
	for _, s := range series {
		components[s.Component] = true
	}
	fmt.Fprintf(out, "%s to %s, against baseline #%d (%s to %s)\n", to.Add(-last).Format(time.TimeOnly), to.Format(time.TimeOnly),
		set.ID, set.From.Format(time.RFC3339), set.To.Format(time.RFC3339))
	if len(sick) == 0 {
		fmt.Fprintf(out, "nothing sick: all %d components within normal\n", len(components))
		return nil
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "since\tcomponent\tsignal\tdetail\tcheck\tpeak\tnormal\tscore")
	for _, s := range sick {
		for _, f := range s.Findings {
			score := fmt.Sprintf("%+.1f spreads", f.Score)
			if f.Kind == detect.KindTrend {
				score = fmt.Sprintf("grew %.1f spreads", f.Score)
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%.1f\t%.1f ± %.1f\t%s\n", f.Since.Format(time.TimeOnly), f.Component,
				f.Signal, f.Detail, f.Kind, f.Peak, f.Mean, f.StdDev, score)
		}
	}
	w.Flush()
	fmt.Fprintf(out, "%d of %d components sick\n\n", len(sick), len(components))

	// The likely cause needs the dependency graph. Without it the sick list above still stands.
	edges, err := recentEdges(ctx, to.Add(-graphMaxAge))
	if err != nil {
		fmt.Fprintf(out, "graph unavailable, no likely cause: %v\n", err)
		return nil
	}
	printCauses(out, rootcause.Walk(sick, edges, rootcause.Defaults()))
	return nil
}

// graphMaxAge: arrows not seen for a day are left out of the walk.
const graphMaxAge = 24 * time.Hour

func recentEdges(ctx context.Context, since time.Time) ([]graph.Edge, error) {
	gs, err := graph.Open(ctx, graph.Config{URL: graphURL()})
	if err != nil {
		return nil, err
	}
	defer gs.Close()
	return gs.Edges(ctx, since)
}

// printCauses prints each likely cause, what it explains (with the path through the graph and
// the timing), and the reasons behind its confidence.
func printCauses(out io.Writer, causes []rootcause.Cause) {
	for i, c := range causes {
		fmt.Fprintf(out, "likely cause %d: %s since %s, confidence %s\n", i+1, c.Component, c.Since.Format(time.TimeOnly), c.Confidence)
		for _, e := range c.Explains {
			gap := e.Since.Sub(c.Since)
			when := fmt.Sprintf("sick %s later", gap)
			if gap < 0 {
				when = fmt.Sprintf("sick %s earlier", -gap)
			}
			switch e.Timing {
			case rootcause.TooClose:
				when += ": too close to call"
			case rootcause.Before:
				when += ": before its cause"
			}
			fmt.Fprintf(out, "  explains %s (%s), %s\n", e.Component, strings.Join(e.Path, " → "), when)
		}
		for _, r := range c.Reasons {
			fmt.Fprintf(out, "  because: %s\n", r)
		}
	}
}

// parseRun reads run's options: how often to check (30 s by default; 10 s to 10 min) and the
// window each check judges (15 minutes by default, so a slow leak fits; 1m to 2h).
func parseRun(args []string) (every, last time.Duration, err error) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.DurationVar(&every, "every", 30*time.Second, "time between checks")
	fs.DurationVar(&last, "last", 15*time.Minute, "window each check judges")
	if err := fs.Parse(args); err != nil {
		return 0, 0, err
	}
	switch {
	case fs.NArg() > 0:
		return 0, 0, fmt.Errorf("unexpected arguments %q", fs.Args())
	case every < 10*time.Second || every > 10*time.Minute:
		return 0, 0, fmt.Errorf("-every %v: want between 10s and 10m", every)
	case last < time.Minute || last > 2*time.Hour:
		return 0, 0, fmt.Errorf("-last %v: want between 1m and 2h", last)
	}
	return every, last, nil
}

func clickhouseConfig() store.Config {
	return store.Config{
		Addr:     envOr("TAPROOT_CLICKHOUSE_ADDR", "localhost:9000"),
		User:     envOr("TAPROOT_CLICKHOUSE_USER", "taproot"),
		Password: envOr("TAPROOT_CLICKHOUSE_PASSWORD", "taproot"),
		Database: "taproot",
		Table:    "metrics",
	}
}

func graphURL() string {
	return envOr("TAPROOT_GRAPH_DB_URL", "postgres://taproot:taproot@localhost:5433/taproot")
}

func openBaselines(ctx context.Context) (*baseline.Store, error) {
	bs, err := baseline.Open(ctx, baseline.Config{
		URL: graphURL(),
	})
	if err != nil {
		return nil, err
	}
	if err := bs.EnsureSchema(ctx); err != nil {
		bs.Close()
		return nil, err
	}
	return bs, nil
}

func printBaselines(out io.Writer, bs []baseline.Baseline) {
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(w, "component\tsignal\tdetail\tbucket\tn\tmean\tsd\tp50\tp95\tmax\t")
	for _, b := range bs {
		fmt.Fprintf(w, "%s\t%s\t%s\t%ds\t%d\t%.2f\t%.2f\t%.2f\t%.2f\t%.2f\t\n",
			b.Component, b.Signal, b.Detail, b.BucketSeconds, b.N, b.Mean, b.StdDev, b.P50, b.P95, b.Max)
	}
	w.Flush()
}

func noteSuffix(note string) string {
	if note == "" {
		return ""
	}
	return fmt.Sprintf(" — %q", note)
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
