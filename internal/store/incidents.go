package store

import (
	"context"
	"fmt"
	"time"
)

// ExampleTrace returns the trace of the slowest request (a server or consumer span) made to
// any of services that started in [from, to), or "" if there's none. An incident keeps it as
// the example to show (design section 5, Analysis: "one example trace"); a cause without spans
// of its own, like kafka, gets one from the services it explains.
func (s *Store) ExampleTrace(ctx context.Context, services []string, from, to time.Time) (string, error) {
	if len(services) == 0 {
		return "", nil
	}
	rows, err := s.conn.Query(ctx, "SELECT trace_id FROM "+s.spanTable()+
		" WHERE service IN ? AND kind IN ('server', 'consumer') AND start >= ? AND start < ?"+
		" ORDER BY duration_ns DESC, trace_id LIMIT 1",
		services, from.UTC().Truncate(time.Second), to.UTC().Truncate(time.Second).Add(time.Second))
	if err != nil {
		return "", fmt.Errorf("example trace: %w", err)
	}
	defer rows.Close()
	var id string
	if rows.Next() {
		if err := rows.Scan(&id); err != nil {
			return "", fmt.Errorf("example trace: %w", err)
		}
	}
	return id, rows.Err()
}
