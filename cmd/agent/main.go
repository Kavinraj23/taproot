package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"taproot/internal/agent"
	"taproot/internal/cgroup"
	"taproot/internal/cpu"
	"taproot/internal/discovery"
	"taproot/internal/docker"
	"taproot/internal/model"
	"taproot/internal/otlp"
	"taproot/internal/sensor"
	"taproot/internal/sink"
	"taproot/internal/spool"
)

func main() {
	scan := flag.Bool("scan", false, "print one discovery round as JSON and exit")
	flag.Parse()

	procFS := os.DirFS(envOr("TAPROOT_PROC_ROOT", "/proc"))
	dockerClient := docker.NewUnixClient(envOr("TAPROOT_DOCKER_SOCKET", "/var/run/docker.sock"))

	if *scan {
		if err := printScan(procFS, dockerClient); err != nil {
			log.Fatalf("scan: %v", err)
		}
		return
	}

	host, err := os.Hostname()
	if err != nil {
		log.Fatalf("hostname: %v", err)
	}
	interval, err := time.ParseDuration(envOr("TAPROOT_DISCOVERY_INTERVAL", "30s"))
	if err != nil {
		log.Fatalf("TAPROOT_DISCOVERY_INTERVAL: %v", err)
	}
	connInterval, err := time.ParseDuration(envOr("TAPROOT_CONNECTION_INTERVAL", "15s"))
	if err != nil {
		log.Fatalf("TAPROOT_CONNECTION_INTERVAL: %v", err)
	}

	brokers := strings.Split(envOr("TAPROOT_BROKERS", "localhost:9092"), ",")
	topic := envOr("TAPROOT_TOPIC", "taproot.metrics")
	client, err := sink.NewClient(brokers, topic)
	if err != nil {
		log.Fatalf("redpanda client: %v", err)
	}
	bufDir := envOr("TAPROOT_BUFFER_DIR", "/var/lib/taproot/buffer")
	maxMB, err := strconv.Atoi(envOr("TAPROOT_BUFFER_MAX_MB", "256"))
	if err != nil || maxMB <= 0 {
		log.Fatalf("TAPROOT_BUFFER_MAX_MB: want a positive number of megabytes, got %q", os.Getenv("TAPROOT_BUFFER_MAX_MB"))
	}
	buf, err := spool.Open(bufDir, spool.Options{MaxBytes: int64(maxMB) << 20, Logf: log.Printf})
	if err != nil {
		log.Fatalf("disk buffer: %v", err)
	}
	log.Printf("disk buffer: cap %d MB", maxMB)
	if n := buf.Pending(); n > 0 {
		log.Printf("disk buffer: %d points from before the restart still to send", n)
	}
	out := sink.New(client, buf, log.Printf)
	// Runs after stop(), once Run has seen ctx end. A short wait is enough: anything Redpanda
	// hasn't confirmed stays on disk and is sent on the next start, and a long wait only
	// lengthens the stretch with no measurements while the agent restarts.
	defer out.Close(time.Second)

	// Spans (M4) get their own topic and their own disk buffer, so a flood of one can't push
	// the other out of the buffer. The folder sits inside the metrics buffer's volume; the
	// metrics spool only looks at *.seg files, so it ignores it.
	spanClient, err := sink.NewClient(brokers, spanTopic)
	if err != nil {
		log.Fatalf("redpanda client (spans): %v", err)
	}
	spanDir := envOr("TAPROOT_SPAN_BUFFER_DIR", "/var/lib/taproot/buffer/spans")
	// 1 GB: spans arrive ~112/s at ~1.35 KB, so this holds about 2 hours of a Redpanda outage
	// (docs/decisions/0008, span buffer size).
	spanMaxMB, err := strconv.Atoi(envOr("TAPROOT_SPAN_BUFFER_MAX_MB", "1024"))
	if err != nil || spanMaxMB <= 0 {
		log.Fatalf("TAPROOT_SPAN_BUFFER_MAX_MB: want a positive number of megabytes, got %q", os.Getenv("TAPROOT_SPAN_BUFFER_MAX_MB"))
	}
	spanBuf, err := spool.Open(spanDir, spool.Options{MaxBytes: int64(spanMaxMB) << 20, Logf: log.Printf})
	if err != nil {
		log.Fatalf("span disk buffer: %v", err)
	}
	log.Printf("span disk buffer: cap %d MB", spanMaxMB)
	if n := spanBuf.Pending(); n > 0 {
		log.Printf("span disk buffer: %d spans from before the restart still to send", n)
	}
	spanOut := sink.New(spanClient, spanBuf, log.Printf)
	defer spanOut.Close(time.Second)

	// Logs (M8), the same way: their own topic and disk buffer.
	logClient, err := sink.NewClient(brokers, logTopic)
	if err != nil {
		log.Fatalf("redpanda client (logs): %v", err)
	}
	logDir := envOr("TAPROOT_LOG_BUFFER_DIR", "/var/lib/taproot/buffer/logs")
	logMaxMB, err := strconv.Atoi(envOr("TAPROOT_LOG_BUFFER_MAX_MB", "512"))
	if err != nil || logMaxMB <= 0 {
		log.Fatalf("TAPROOT_LOG_BUFFER_MAX_MB: want a positive number of megabytes, got %q", os.Getenv("TAPROOT_LOG_BUFFER_MAX_MB"))
	}
	logBuf, err := spool.Open(logDir, spool.Options{MaxBytes: int64(logMaxMB) << 20, Logf: log.Printf})
	if err != nil {
		log.Fatalf("log disk buffer: %v", err)
	}
	if n := logBuf.Pending(); n > 0 {
		log.Printf("log disk buffer: %d log lines from before the restart still to send", n)
	}
	logOut := sink.New(logClient, logBuf, log.Printf)
	defer logOut.Close(time.Second)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go out.Run(ctx)
	go spanOut.Run(ctx)
	go logOut.Run(ctx)

	otlpAddr := envOr("TAPROOT_OTLP_ADDR", ":4318")
	otlpServer := &http.Server{
		Addr:              otlpAddr,
		Handler:           otlp.Handler(appendSpans(spanOut), appendLogs(logOut), log.Printf),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		if err := otlpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("otlp receiver: %v", err)
		}
	}()
	log.Printf("receiving OTLP logs on %s, sending to %s, buffering in %s (cap %d MB)", otlpAddr, logTopic, logDir, logMaxMB)
	log.Printf("receiving OTLP spans on %s, sending to %s, buffering in %s (cap %d MB)", otlpAddr, spanTopic, spanDir, spanMaxMB)
	// Stop taking spans before the span buffer closes (deferred above, so it runs after this).
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		otlpServer.Shutdown(shutCtx)
	}()

	sensors := sensor.NewManager(sensor.ManagerConfig{
		Factories: map[string]sensor.Factory{
			"postgres": sensor.NewPostgres(
				envOr("TAPROOT_POSTGRES_USER", "monitoring_user"),
				envOr("TAPROOT_POSTGRES_PASSWORD", "monitoring_password")),
			"valkey": sensor.NewValkey(),
			"kafka":  sensor.NewKafka(),
		},
		Emit: out.Emit,
		Now:  time.Now,
		Host: host,
		Logf: log.Printf,
	})
	defer sensors.Stop()

	go runDiscovery(ctx, procFS, dockerClient, interval, func(c discovery.Changes) {
		logChanges(c)
		sensors.Apply(c)
	})
	go runConnections(ctx, procFS, dockerClient, host, connInterval, out.Emit)
	cgroupFS := os.DirFS(envOr("TAPROOT_CGROUP_ROOT", "/sys/fs/cgroup"))
	go runContainerStats(ctx, cgroupFS, procFS, dockerClient, host, out.Emit)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	log.Printf("agent on %s sending to %s at %v, buffering in %s (cap %d MB)", host, topic, brokers, bufDir, maxMB)
	agent.Run(ctx, ticker.C, agent.Config{
		Read: func() (cpu.Times, error) { return cpu.Read("/proc/stat") },
		Now:  time.Now,
		Host: host,
		Emit: out.Emit,
		Logf: log.Printf,
	})
}

// runDiscovery keeps the service list current: a full rescan every interval, plus an early one
// shortly after Docker reports a container starting or stopping. onChange gets every change.
func runDiscovery(ctx context.Context, procFS fs.FS, dc *docker.Client, interval time.Duration, onChange func(discovery.Changes)) {
	if cs, err := dc.Containers(ctx); err == nil {
		if own := discovery.OwnProject(procFS, cs); own != "" {
			log.Printf("skipping services in own compose project %q", own)
		}
	}

	triggers := make(chan struct{}, 1)
	go discovery.Ring(ctx, dc.Events, triggers, 2*time.Second, log.Printf, time.Second)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	dockerDown := false // log Docker trouble once, not every round
	discovery.Watch(ctx, discovery.WatchConfig{
		Discover: func(ctx context.Context) ([]discovery.Service, error) {
			svcs, _, dockerErr, err := discovery.Discover(ctx, procFS, dc.Containers)
			if dockerErr != nil && !dockerDown {
				log.Printf("docker unavailable, services not labelled with container names: %v", dockerErr)
			}
			dockerDown = dockerErr != nil
			return svcs, err
		},
		Ticks:    ticker.C,
		Triggers: triggers,
		OnChange: onChange,
		Logf:     log.Printf,
	})
}

// runConnections sends a tcp_connections point per (client, server, port) every interval: the
// open TCP connections between containers, for the dependency graph's gaps (M5 task 2). It
// needs Docker to name the ends, so a round without Docker sends nothing. Trouble is logged
// when it starts and when it clears, not every round.
// runContainerStats sends each container's CPU and memory every second (M6 task 1): the
// per-service signals the root-cause engine needs for the ad CPU and memory leak scenarios.
// Container names come from Docker, refreshed every 15s and as soon as an unknown container
// shows up; Taproot's own containers are left out. Trouble is logged when it starts and clears.
func runContainerStats(ctx context.Context, cgroupFS, procFS fs.FS, dc *docker.Client, host string, emit func(model.Point)) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var (
		s        cgroup.Sampler
		names    map[string]string
		fetched  time.Time
		failing  bool
		reported bool
	)
	refresh := func() error {
		cs, err := dc.Containers(ctx)
		if err != nil {
			return err
		}
		own := discovery.OwnProject(procFS, cs)
		names = make(map[string]string, len(cs))
		for _, c := range cs {
			if own != "" && c.Project == own {
				names[c.ID] = "" // known, left out
			} else {
				names[c.ID] = discovery.ContainerName(c)
			}
		}
		fetched = time.Now()
		return nil
	}
	for {
		var err error
		if names == nil || time.Since(fetched) > 15*time.Second {
			err = refresh()
		}
		if names != nil {
			at := time.Now().UTC()
			pts, unknown := s.Points(cgroupFS, names, host, at)
			if unknown > 0 && time.Since(fetched) > 2*time.Second {
				err = refresh() // a new container: named from the next tick on
			}
			for _, p := range pts {
				emit(p)
			}
			if len(pts) == 0 && err == nil {
				err = errors.New("no containers found under the cgroup root (does the agent share the host's cgroup namespace?)")
			}
			if err == nil && !reported {
				log.Printf("container stats: reporting %d points a second", len(pts))
				reported = true
			}
		}
		switch {
		case err != nil && !failing && ctx.Err() == nil:
			log.Printf("container stats: %v (logged once until it clears)", err)
			failing = true
		case err == nil && failing:
			log.Printf("container stats: working again")
			failing = false
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func runConnections(ctx context.Context, procFS fs.FS, dc *docker.Client, host string, interval time.Duration, emit func(model.Point)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	failing := false
	for {
		at := time.Now().UTC()
		n, err := scanConnections(ctx, procFS, dc, host, at, emit)
		switch {
		case err != nil && !failing && ctx.Err() == nil:
			log.Printf("connections: %v (logged once until it clears)", err)
			failing = true
		case err == nil && failing:
			log.Printf("connections: working again (%d points)", n)
			failing = false
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func scanConnections(ctx context.Context, procFS fs.FS, dc *docker.Client, host string, at time.Time, emit func(model.Point)) (int, error) {
	procs, err := discovery.Scan(procFS)
	if err != nil {
		return 0, fmt.Errorf("scan /proc: %w", err)
	}
	cs, err := dc.Containers(ctx)
	if err != nil {
		return 0, fmt.Errorf("docker: %w", err)
	}
	pts := discovery.ConnectionPoints(discovery.Connections(procFS, procs), procs, cs,
		discovery.OwnProject(procFS, cs), host, at)
	for _, p := range pts {
		emit(p)
	}
	return len(pts), nil
}

func logChanges(c discovery.Changes) {
	for _, s := range c.Removed {
		log.Printf("lost    %s", describe(s))
	}
	for _, s := range c.Added {
		log.Printf("found   %s", describe(s))
	}
	for _, s := range c.Updated {
		log.Printf("updated %s", describe(s))
	}
}

func describe(s discovery.Service) string {
	where := s.Container
	if where == "" {
		where = "(no container name)"
	}
	return fmt.Sprintf("%-8s %-14s pid %-6d port %d", s.Kind, where, s.PID, s.Port)
}

// printScan is a debug hook: it shows what discovery sees from where the agent runs.
func printScan(procFS fs.FS, dc *docker.Client) error {
	svcs, procs, dockerErr, err := discovery.Discover(context.Background(), procFS, dc.Containers)
	if err != nil {
		return err
	}
	if dockerErr != nil {
		log.Printf("docker unavailable, services not labelled with container names: %v", dockerErr)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(struct {
		Services  []discovery.Service `json:"services"`
		Processes []discovery.Process `json:"processes"`
	}{svcs, procs})
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// spanTopic is where the agent sends spans; the processor reads it in task 3.
const spanTopic = "taproot.spans"

// logTopic is where the agent sends log lines (M8).
const logTopic = "taproot.logs"

// appendLogs puts log lines on disk, with appendSpans' stop-at-the-first-failure rule. They are
// keyed by service, so one service's lines stay in order.
func appendLogs(out *sink.Sink) func([]model.Log) error {
	return func(logs []model.Log) error {
		for _, l := range logs {
			v, err := json.Marshal(l)
			if err != nil {
				return fmt.Errorf("encode log %s: %w", l.ID, err)
			}
			if err := out.Append([]byte(l.Service), v); err != nil {
				return err
			}
		}
		return nil
	}
}

// appendSpans puts spans on disk, keyed by trace ID so one trace's spans share a partition.
// It stops at the first failure: the receiver then answers 503, the collector resends the
// whole export, and the spans already written are stored twice and dropped by dedup.
func appendSpans(out *sink.Sink) func([]model.Span) error {
	return func(spans []model.Span) error {
		for _, sp := range spans {
			v, err := json.Marshal(sp)
			if err != nil {
				return fmt.Errorf("encode span %s: %w", sp.Key(), err)
			}
			if err := out.Append([]byte(sp.TraceID), v); err != nil {
				return err
			}
		}
		return nil
	}
}
