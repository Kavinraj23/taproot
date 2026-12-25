package otlp

import (
	"go.opentelemetry.io/collector/pdata/plog"

	"taproot/internal/model"
)

// Logs flattens an OTLP export into log lines, the way Spans does for spans. A line's time is
// when it happened, or when it was first observed if the sender didn't say. A line with
// neither, or with an empty body, has nothing to show or sort by: left out, counted in skipped.
func Logs(ld plog.Logs) (logs []model.Log, skipped int) {
	logs = make([]model.Log, 0, ld.LogRecordCount())
	seen := map[string]int{} // ID without a repeat number -> identical lines so far
	for _, rl := range ld.ResourceLogs().All() {
		res := attrs(rl.Resource().Attributes())
		service := res["service.name"]
		if service == "" {
			service = "unknown_service"
		}
		for _, sl := range rl.ScopeLogs().All() {
			for _, r := range sl.LogRecords().All() {
				ts := r.Timestamp()
				if ts == 0 {
					ts = r.ObservedTimestamp()
				}
				body := r.Body().AsString()
				if ts == 0 || body == "" {
					skipped++
					continue
				}
				l := model.Log{
					Service:        service,
					Time:           ts.AsTime(),
					Severity:       severity(r.SeverityNumber()),
					SeverityNumber: int32(r.SeverityNumber()),
					Body:           body,
					Attributes:     attrs(r.Attributes()),
					Resource:       res,
				}
				if !r.TraceID().IsEmpty() {
					l.TraceID = r.TraceID().String()
				}
				if !r.SpanID().IsEmpty() {
					l.SpanID = r.SpanID().String()
				}
				first := model.LogID(l, 0)
				l.ID = first
				if n := seen[first]; n > 0 {
					l.ID = model.LogID(l, n)
				}
				seen[first]++
				logs = append(logs, l)
			}
		}
	}
	return logs, skipped
}

// severity names OTLP's ranges of four: 1-4 trace, 5-8 debug, ... 21-24 fatal.
func severity(n plog.SeverityNumber) string {
	names := []string{"trace", "debug", "info", "warn", "error", "fatal"}
	if n < 1 || n > 24 {
		return ""
	}
	return names[(n-1)/4]
}
