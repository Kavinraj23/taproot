package store

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"taproot/internal/baseline"
)

// Bucket sizes of the engine's signals (docs/decisions/0010, task 2). Metrics arrive every
// second, and 10 s buckets smooth single-sample spikes (JVM garbage collection) while keeping
// timing. Span traffic is light (most services see under one request a second), so span
// signals use a minute, or a p95 would rest on one or two requests.
const (
	MetricBucket = 10 * time.Second
	SpanBucket   = time.Minute
)

// SignalSeries returns every signal of every component in [from, to), one value per bucket
// that had data, sorted by component, signal and detail. Components are graph node names.
//
//   - containers: cpu_percent, memory_anon_mb (from the agent's cgroup metrics), 10 s
//   - services with server or consumer spans: requests_per_sec (an empty minute is 0, if the
//     agent was measuring at all),
//     error_pct and latency_p95_ms (an empty minute has none), 1 min
//   - kafka: consumer_lag per group (summed over its topics), messages_in_per_sec per topic, 10 s
func (s *Store) SignalSeries(ctx context.Context, from, to time.Time) ([]baseline.Series, error) {
	var out []baseline.Series
	add := func(ss []baseline.Series, err error) error {
		out = append(out, ss...)
		return err
	}
	if err := add(s.containerSeries(ctx, from, to)); err != nil {
		return nil, err
	}
	if err := add(s.kafkaSeries(ctx, from, to)); err != nil {
		return nil, err
	}
	if err := add(s.spanSeries(ctx, from, to)); err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b baseline.Series) int {
		return strings.Compare(a.Component+"\x00"+a.Signal+"\x00"+a.Detail, b.Component+"\x00"+b.Signal+"\x00"+b.Detail)
	})
	return out, nil
}

// buckets returns the start of every bucket in [from, to), aligned to the bucket size the way
// ClickHouse's toStartOfInterval aligns them (from the Unix epoch).
func buckets(from, to time.Time, size time.Duration) []time.Time {
	var bs []time.Time
	for b := from.UTC().Truncate(size); b.Before(to); b = b.Add(size) {
		bs = append(bs, b)
	}
	return bs
}

// collect groups (key, bucket, value) rows into one series per key, values in bucket order.
type collector struct {
	order  []string
	series map[string]*baseline.Series
}

func (c *collector) add(key string, mk func() baseline.Series, t time.Time, v float64) {
	if c.series == nil {
		c.series = map[string]*baseline.Series{}
	}
	s, ok := c.series[key]
	if !ok {
		x := mk()
		s = &x
		c.series[key] = s
		c.order = append(c.order, key)
	}
	s.Values = append(s.Values, v)
	s.Times = append(s.Times, t.UTC())
}

// list returns the series, each in time order whatever order the rows came in. Detection needs
// time order (runs of buckets in a row, where a climb started), and SQL order can't be relied
// on: an ORDER BY after UNION ALL sorts only the last SELECT in ClickHouse, which once left
// Kafka lag unsorted and its onset wrong by minutes (decision 0010, task 4).
func (c *collector) list() []baseline.Series {
	out := make([]baseline.Series, 0, len(c.order))
	for _, k := range c.order {
		s := *c.series[k]
		idx := make([]int, len(s.Times))
		for i := range idx {
			idx[i] = i
		}
		slices.SortStableFunc(idx, func(a, b int) int { return s.Times[a].Compare(s.Times[b]) })
		vs, ts := make([]float64, len(idx)), make([]time.Time, len(idx))
		for i, j := range idx {
			vs[i], ts[i] = s.Values[j], s.Times[j]
		}
		s.Values, s.Times = vs, ts
		out = append(out, s)
	}
	return out
}

func (s *Store) containerSeries(ctx context.Context, from, to time.Time) ([]baseline.Series, error) {
	lo, expected := from.UTC().Truncate(MetricBucket), len(buckets(from, to, MetricBucket))
	rows, err := s.conn.Query(ctx, `
SELECT labels['container'] AS c, metric, toStartOfInterval(ts, INTERVAL 10 SECOND) AS b, avg(value)
FROM `+s.table()+`
WHERE metric IN ('container_cpu_percent', 'container_memory_anon_bytes') AND ts >= ? AND ts < ? AND c != ''
GROUP BY c, metric, b ORDER BY c, metric, b`, lo, to.UTC())
	if err != nil {
		return nil, fmt.Errorf("container signals: %w", err)
	}
	defer rows.Close()
	var col collector
	for rows.Next() {
		var c, metric string
		var b time.Time
		var v float64
		if err := rows.Scan(&c, &metric, &b, &v); err != nil {
			return nil, fmt.Errorf("container signals: %w", err)
		}
		signal := "cpu_percent"
		if metric == "container_memory_anon_bytes" {
			signal, v = "memory_anon_mb", v/(1<<20)
		}
		col.add(c+"/"+signal, func() baseline.Series {
			return baseline.Series{Component: c, Signal: signal, BucketSeconds: int(MetricBucket / time.Second), Expected: expected}
		}, b, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("container signals: %w", err)
	}
	return col.list(), nil
}

func (s *Store) kafkaSeries(ctx context.Context, from, to time.Time) ([]baseline.Series, error) {
	lo, expected := from.UTC().Truncate(MetricBucket), len(buckets(from, to, MetricBucket))
	// Lag: add up a group's topics at each reading first, then average the readings per bucket.
	rows, err := s.conn.Query(ctx, `
SELECT 'consumer_lag' AS signal, g AS detail, toStartOfInterval(ts, INTERVAL 10 SECOND) AS b, avg(total)
FROM (
    SELECT labels['group'] AS g, ts, sum(value) AS total FROM `+s.table()+`
    WHERE metric = 'kafka_consumergroup_lag' AND ts >= ? AND ts < ?
    GROUP BY g, ts
)
GROUP BY signal, detail, b
UNION ALL
SELECT 'messages_in_per_sec', labels['topic'], toStartOfInterval(ts, INTERVAL 10 SECOND) AS b, avg(value)
FROM `+s.table()+`
WHERE metric = 'kafka_topic_messages_per_sec' AND ts >= ? AND ts < ?
GROUP BY 1, 2, b
ORDER BY 1, 2, 3`, lo, to.UTC(), lo, to.UTC())
	if err != nil {
		return nil, fmt.Errorf("kafka signals: %w", err)
	}
	defer rows.Close()
	var col collector
	for rows.Next() {
		var signal, detail string
		var b time.Time
		var v float64
		if err := rows.Scan(&signal, &detail, &b, &v); err != nil {
			return nil, fmt.Errorf("kafka signals: %w", err)
		}
		col.add(signal+"/"+detail, func() baseline.Series {
			return baseline.Series{Component: "kafka", Signal: signal, Detail: detail, BucketSeconds: int(MetricBucket / time.Second), Expected: expected}
		}, b, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("kafka signals: %w", err)
	}
	return col.list(), nil
}

func (s *Store) spanSeries(ctx context.Context, from, to time.Time) ([]baseline.Series, error) {
	bs := buckets(from, to, SpanBucket)
	rows, err := s.conn.Query(ctx, `
SELECT service, toStartOfMinute(start) AS b, count() AS n, countIf(status = 'error') AS errors,
       quantileExact(0.95)(duration_ns) / 1e6 AS p95_ms
FROM `+s.spanTable()+`
WHERE kind IN ('server', 'consumer') AND start >= ? AND start < ?
GROUP BY service, b ORDER BY service, b`, from.UTC().Truncate(SpanBucket), to.UTC())
	if err != nil {
		return nil, fmt.Errorf("span signals: %w", err)
	}
	defer rows.Close()
	type minute struct{ n, errors uint64; p95 float64 }
	per := map[string]map[time.Time]minute{}
	var services []string
	for rows.Next() {
		var svc string
		var b time.Time
		var m minute
		if err := rows.Scan(&svc, &b, &m.n, &m.errors, &m.p95); err != nil {
			return nil, fmt.Errorf("span signals: %w", err)
		}
		if per[svc] == nil {
			per[svc] = map[time.Time]minute{}
			services = append(services, svc)
		}
		per[svc][b.UTC()] = m
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("span signals: %w", err)
	}
	seen, err := s.watchedSeconds(ctx, from, to)
	if err != nil {
		return nil, err
	}
	var out []baseline.Series
	size := int(SpanBucket / time.Second)
	for _, svc := range services {
		mk := func(signal string) baseline.Series {
			return baseline.Series{Component: svc, Signal: signal, BucketSeconds: size, Expected: len(bs)}
		}
		reqs, errs, lat := mk("requests_per_sec"), mk("error_pct"), mk("latency_p95_ms")
		for _, b := range bs {
			if seen[b] < minWatched && !b.Add(SpanBucket).After(to) {
				continue // nobody was measuring: no spans doesn't mean no traffic
			}
			m, ok := per[svc][b]
			reqs.Values = append(reqs.Values, float64(m.n)/float64(size)) // 0 for an empty minute
			reqs.Times = append(reqs.Times, b)
			if !ok || m.n == 0 {
				continue
			}
			errs.Values = append(errs.Values, float64(m.errors)/float64(m.n)*100)
			lat.Values = append(lat.Values, m.p95)
			errs.Times = append(errs.Times, b)
			lat.Times = append(lat.Times, b)
		}
		out = append(out, reqs, errs, lat)
	}
	return out, nil
}

// minWatched is how many seconds of a past minute the agent must have measured for the minute's
// traffic to count. Running normally it's 55 to 60. While the machine sleeps nothing is measured,
// and every service once looked as if its traffic had stopped (decision 0010, task 9).
const minWatched = 45

// watchedSeconds returns, per minute, how many of its seconds have container metrics.
func (s *Store) watchedSeconds(ctx context.Context, from, to time.Time) (map[time.Time]int, error) {
	rows, err := s.conn.Query(ctx, "SELECT toStartOfMinute(ts) AS b, uniqExact(toUnixTimestamp(ts)) FROM "+s.table()+
		" WHERE metric = 'container_cpu_percent' AND ts >= ? AND ts < ? GROUP BY b", from.UTC().Truncate(SpanBucket), to.UTC())
	if err != nil {
		return nil, fmt.Errorf("watched minutes: %w", err)
	}
	defer rows.Close()
	out := map[time.Time]int{}
	for rows.Next() {
		var b time.Time
		var n uint64
		if err := rows.Scan(&b, &n); err != nil {
			return nil, fmt.Errorf("watched minutes: %w", err)
		}
		out[b.UTC()] = int(n)
	}
	return out, rows.Err()
}

// ContainerStarts returns when each container last (re)started in [from, to), for those that did.
func (s *Store) ContainerStarts(ctx context.Context, from, to time.Time) (map[string]time.Time, error) {
	rows, err := s.conn.Query(ctx, "SELECT labels['container'] AS c, max(ts) FROM "+s.table()+
		" WHERE metric = 'container_started' AND ts >= ? AND ts < ? GROUP BY c", from.UTC().Truncate(time.Second), to.UTC())
	if err != nil {
		return nil, fmt.Errorf("container starts: %w", err)
	}
	defer rows.Close()
	out := map[string]time.Time{}
	for rows.Next() {
		var c string
		var t time.Time
		if err := rows.Scan(&c, &t); err != nil {
			return nil, fmt.Errorf("container starts: %w", err)
		}
		out[c] = t.UTC()
	}
	return out, rows.Err()
}

// NewestPoint returns the time of the newest stored metric point (the zero time if there's none
// in the last 48 hours).
func (s *Store) NewestPoint(ctx context.Context) (time.Time, error) {
	var t time.Time
	if err := s.conn.QueryRow(ctx, "SELECT max(ts) FROM "+s.table()+" WHERE metric = 'container_cpu_percent'").Scan(&t); err != nil {
		return time.Time{}, fmt.Errorf("newest point: %w", err)
	}
	return t.UTC(), nil
}
