package otlp

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"

	"taproot/internal/model"
)

func logExport(service string, bodies ...string) plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	if service != "" {
		rl.Resource().Attributes().PutStr("service.name", service)
	}
	recs := rl.ScopeLogs().AppendEmpty().LogRecords()
	for _, b := range bodies {
		r := recs.AppendEmpty()
		r.Body().SetStr(b)
		r.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_005))
		r.SetSeverityNumber(plog.SeverityNumberError)
		r.SetTraceID(pcommon.TraceID{1})
		r.SetSpanID(pcommon.SpanID{2})
		r.Attributes().PutInt("code", 13)
	}
	return ld
}

func TestLogsFlattens(t *testing.T) {
	got, skipped := Logs(logExport("checkout", "order failed"))
	if len(got) != 1 || skipped != 0 {
		t.Fatalf("got %d, skipped %d", len(got), skipped)
	}
	l := got[0]
	if l.Service != "checkout" || l.Body != "order failed" || l.Severity != "error" || l.SeverityNumber != 17 ||
		l.TraceID != "01000000000000000000000000000000" || l.SpanID != "0200000000000000" ||
		l.Attributes["code"] != "13" || l.Time.UnixNano() != 1_700_000_000_000_000_005 || l.ID == "" {
		t.Errorf("got %+v", l)
	}
}

// The same export sent twice gives the same IDs; identical lines within one stay apart.
func TestLogsIDs(t *testing.T) {
	a, _ := Logs(logExport("cart", "same", "same", "other"))
	b, _ := Logs(logExport("cart", "same", "same", "other"))
	ids := map[string]bool{}
	for i := range a {
		if a[i].ID != b[i].ID {
			t.Errorf("line %d: ID changed on resend", i)
		}
		ids[a[i].ID] = true
	}
	if len(ids) != 3 {
		t.Errorf("%d distinct IDs, want 3", len(ids))
	}
}

func TestLogsFallbacksAndSkips(t *testing.T) {
	ld := logExport("", "seen only", "no time", "")
	recs := ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
	recs.At(0).SetTimestamp(0)
	recs.At(0).SetObservedTimestamp(pcommon.NewTimestampFromTime(time.Unix(50, 0)))
	recs.At(0).SetTraceID(pcommon.TraceID{})
	recs.At(0).SetSpanID(pcommon.SpanID{})
	recs.At(0).SetSeverityNumber(0)
	recs.At(1).SetTimestamp(0)
	got, skipped := Logs(ld)
	if len(got) != 1 || skipped != 2 {
		t.Fatalf("got %d, skipped %d; want 1 and 2 (no time, empty body)", len(got), skipped)
	}
	if l := got[0]; l.Service != "unknown_service" || l.Time.Unix() != 50 || l.TraceID != "" || l.SpanID != "" || l.Severity != "" {
		t.Errorf("got %+v", l)
	}
}

func TestSeverity(t *testing.T) {
	for n, want := range map[plog.SeverityNumber]string{0: "", 1: "trace", 5: "debug", 9: "info", 12: "info", 13: "warn", 17: "error", 24: "fatal", 25: ""} {
		if got := severity(n); got != want {
			t.Errorf("severity(%d) = %q, want %q", n, got, want)
		}
	}
}

// Same promise as spans: 200 only once the lines are stored, 503 (retry) if they aren't.
func TestReceiverLogs(t *testing.T) {
	var got []model.Log
	var fail error
	h := Handler(nil, func(ls []model.Log) error { got = append(got, ls...); return fail }, func(string, ...any) {})
	body, err := plogotlp.NewExportRequestFromLogs(logExport("ad", "hi")).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	w := post(t, h, "/v1/logs", "application/x-protobuf", "", body)
	if w.Code != http.StatusOK || len(got) != 1 || got[0].Service != "ad" {
		t.Fatalf("status %d, got %+v", w.Code, got)
	}
	if err := plogotlp.NewExportResponse().UnmarshalProto(w.Body.Bytes()); err != nil {
		t.Errorf("not a log export response: %v", err)
	}
	fail = errors.New("disk full")
	if w := post(t, h, "/v1/logs", "application/x-protobuf", "", body); w.Code != http.StatusServiceUnavailable {
		t.Errorf("append failed: status %d, want 503", w.Code)
	}
	if w := post(t, h, "/v1/logs", "application/x-protobuf", "", []byte("\xff\xff\xffnope")); w.Code != http.StatusBadRequest {
		t.Errorf("garbage: status %d, want 400", w.Code)
	}
}
