package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The engine must not mistake its own missing data for a fault. While the processor is catching
// up after an outage, minutes whose spans aren't stored yet look like minutes without traffic:
// incident #23 blamed flagd for a ClickHouse outage (decision 0010, task 9).
const (
	maxLag     = 1000             // records waiting per consumer group: about 8 s of spans
	maxAge     = 20 * time.Second // of the newest metric point; the agent sends every second
	catchUpFor = time.Minute      // wait after the last sign of trouble: the collector resends for up to 30 s
)

// processorGroups are cmd/processor's consumer groups.
var processorGroups = []string{"taproot-processor", "taproot-processor-spans", "taproot-processor-logs"}

// gate says whether the stored data is complete enough to judge.
type gate struct {
	lag        func(ctx context.Context) (map[string]int64, error) // records waiting, per group
	newest     func(ctx context.Context) (time.Time, error)        // newest stored metric point
	lastBehind time.Time
}

func (g *gate) behind(now time.Time) { g.lastBehind = now }

// errStragglers is check's "nothing is wrong any more, but wait a little".
var errStragglers = errors.New("data complete again, waiting for stragglers")

// after takes a whole check's result. A store that couldn't be read may be missing data that's
// still on its way, so the wait starts again. The wait itself isn't trouble: counting it as such
// once restarted it on every check, and the engine judged nothing for two hours (decision 0010,
// task 9).
func (g *gate) after(err error, now time.Time) {
	if err != nil && !errors.Is(err, errStragglers) {
		g.behind(now)
	}
}

// check returns why the data can't be judged yet, or nil.
func (g *gate) check(ctx context.Context, now time.Time) error {
	lag, err := g.lag(ctx)
	if err != nil {
		g.behind(now)
		return fmt.Errorf("can't tell whether the data is complete: %w", err)
	}
	for _, n := range lag {
		if n > maxLag {
			g.behind(now)
			return fmt.Errorf("data incomplete: the processor is catching up")
		}
	}
	newest, err := g.newest(ctx)
	if err != nil {
		g.behind(now)
		return err
	}
	if now.Sub(newest) > maxAge {
		g.behind(now)
		return fmt.Errorf("data incomplete: no fresh points from the agent")
	}
	if now.Sub(g.lastBehind) < catchUpFor {
		return errStragglers
	}
	return nil
}

// processorLag asks Redpanda how far behind the processor is. A group that isn't stable is an
// error: while it rebalances, Redpanda reports a lag of 0 whatever is waiting.
func processorLag(brokers []string) (func(ctx context.Context) (map[string]int64, error), func(), error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, nil, fmt.Errorf("redpanda: %w", err)
	}
	adm := kadm.NewClient(cl)
	return func(ctx context.Context) (map[string]int64, error) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		ls, err := adm.Lag(ctx, processorGroups...)
		if err != nil {
			return nil, fmt.Errorf("processor lag: %w", err)
		}
		out := map[string]int64{}
		for _, g := range processorGroups {
			l, ok := ls[g]
			if !ok {
				return nil, fmt.Errorf("processor lag: no group %s", g)
			}
			if err := l.Error(); err != nil {
				return nil, fmt.Errorf("processor lag: %s: %w", g, err)
			}
			if l.State != "Stable" {
				return nil, fmt.Errorf("processor lag: group %s is %s", g, l.State)
			}
			out[g] = l.Lag.Total()
		}
		return out, nil
	}, cl.Close, nil
}
