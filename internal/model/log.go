package model

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strconv"
	"time"
)

// Log is one log line from one service (M8, docs/decisions/0012). TraceID and SpanID are set
// when the line was written while handling a request; they link it to that request's trace.
//
// OTLP gives a log line no ID, unlike a span, so ID is made up by the agent (LogID).
type Log struct {
	ID             string            `json:"id"`
	Service        string            `json:"service"`
	Time           time.Time         `json:"ts"`
	Severity       string            `json:"severity"`        // trace, debug, info, warn, error, fatal, or "" if not said
	SeverityNumber int32             `json:"severity_number"` // OTLP's 1-24, so "warn or worse" is >= 13
	Body           string            `json:"body"`
	TraceID        string            `json:"trace_id,omitempty"`
	SpanID         string            `json:"span_id,omitempty"`
	Attributes     map[string]string `json:"attributes,omitempty"`
	Resource       map[string]string `json:"resource,omitempty"`
}

// SeverityWarn is the first OTLP severity number of the warn range.
const SeverityWarn = 13

// LogID is a log line's identity for dedup: a hash of everything it says, plus nth, how many
// identical lines came before it in the same export. The collector resends an export unchanged,
// so the same line gets the same ID again, while a line a service really wrote twice in the
// same nanosecond keeps both copies.
func LogID(l Log, nth int) string {
	h := sha256.New()
	// Every part is quoted, so no two different lines can spell the same text.
	part := func(s string) { h.Write([]byte(strconv.Quote(s))) }
	part(l.Service)
	part(strconv.FormatInt(l.Time.UnixNano(), 10))
	part(strconv.Itoa(int(l.SeverityNumber)))
	part(l.Body)
	part(l.TraceID)
	part(l.SpanID)
	for _, m := range []map[string]string{l.Attributes, l.Resource} {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		part(strconv.Itoa(len(keys)))
		for _, k := range keys {
			part(k)
			part(m[k])
		}
	}
	part(strconv.Itoa(nth))
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// LogEvidence is one kind of log line shown with an incident: lines from the same service that
// differ only in numbers and IDs count as one kind.
type LogEvidence struct {
	Service  string
	Severity string
	Body     string    // the first such line during the incident
	TraceID  string    // a request that wrote one, or ""
	First    time.Time // when the first was written
	Count    uint64    // how many during the incident
	Before   uint64    // how many in the 10 minutes before it: 0 means the incident brought it
	OnTrace  bool      // written by the incident's example request
}
