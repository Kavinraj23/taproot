//go:build integration

package store

import (
	"testing"
	"time"

	"taproot/internal/model"
)

// E1: the slowest server or consumer span of the given services in the window gives the trace;
// other services, other kinds and other times don't count.
func TestExampleTrace(t *testing.T) {
	s, ctx := openSpanStore(t)
	mk := func(trace, id, service, kind string, offset, dur time.Duration) model.Span {
		return model.Span{TraceID: trace, SpanID: id, Service: service, Name: "op", Kind: kind,
			Start: spanBase.Add(offset), Duration: dur, Status: "ok"}
	}
	const (
		fast    = "11111111111111111111111111111111"
		slow    = "22222222222222222222222222222222"
		other   = "33333333333333333333333333333333"
		client  = "44444444444444444444444444444444"
		outside = "55555555555555555555555555555555"
	)
	insertSpans(t, s, ctx,
		mk(fast, "0000000000000001", "fraud-detection", "consumer", time.Second, 100*time.Millisecond),
		mk(slow, "0000000000000002", "fraud-detection", "consumer", 2*time.Second, 1200*time.Millisecond),
		mk(other, "0000000000000003", "frontend", "server", 3*time.Second, 9*time.Second),             // not asked for
		mk(client, "0000000000000004", "fraud-detection", "client", 4*time.Second, 5*time.Second),     // not a request
		mk(outside, "0000000000000005", "fraud-detection", "consumer", 10*time.Minute, 20*time.Second), // after the window
	)
	got, err := s.ExampleTrace(ctx, []string{"kafka", "fraud-detection"}, spanBase, spanBase.Add(time.Minute))
	if err != nil || got != slow {
		t.Errorf("ExampleTrace = %q, %v; want %q", got, err, slow)
	}
	got, err = s.ExampleTrace(ctx, []string{"kafka"}, spanBase, spanBase.Add(time.Minute))
	if err != nil || got != "" {
		t.Errorf("ExampleTrace(kafka only) = %q, %v; want \"\" (kafka has no spans)", got, err)
	}
	if got, err := s.ExampleTrace(ctx, nil, spanBase, spanBase.Add(time.Minute)); err != nil || got != "" {
		t.Errorf("ExampleTrace(no services) = %q, %v; want \"\"", got, err)
	}
}
