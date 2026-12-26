// Package cgroup reads each container's CPU and memory from cgroup v2 files (M6 task 1,
// docs/decisions/0010). Docker gives every container a cgroup directory holding running totals:
// cpu.stat (CPU time used), memory.current (memory charged now) and memory.stat (a breakdown,
// including anon: memory the program itself holds, the part a leak grows).
//
// fsys is the cgroup root (/sys/fs/cgroup), seen with the host's cgroup namespace; a private
// namespace shows only the reader's own cgroup.
package cgroup

import (
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"taproot/internal/model"
	"taproot/internal/rate"
)

// Metrics the Sampler emits, labelled {host, container}.
const (
	CPUMetric    = "container_cpu_percent"       // 100 = one full core
	MemoryMetric = "container_memory_bytes"      // memory.current: everything charged, page cache included
	AnonMetric   = "container_memory_anon_bytes" // memory.stat anon: the program's own memory
	StartMetric  = "container_started"           // 1, sent once when a container starts or restarts
)

// Stats is one reading of a container's totals.
type Stats struct {
	CPUUsageUsec uint64 // CPU time used since the container started, in microseconds
	MemoryBytes  uint64
	AnonBytes    uint64
}

// dirs are the places a container's cgroup can be: cgroupfs (Docker Desktop's VM), then
// systemd's layout (most Linux hosts).
func dirs(id string) []string {
	return []string{"docker/" + id, "system.slice/docker-" + id + ".scope"}
}

// Read reads one container's totals. Any missing or unreadable file is an error: a container
// stopping mid-read is skipped for that tick.
func Read(fsys fs.FS, id string) (Stats, error) {
	dir := ""
	for _, d := range dirs(id) {
		if _, err := fs.Stat(fsys, path.Join(d, "cpu.stat")); err == nil {
			dir = d
			break
		}
	}
	if dir == "" {
		return Stats{}, fmt.Errorf("container %.12s: no cgroup directory", id)
	}
	var s Stats
	b, err := fs.ReadFile(fsys, path.Join(dir, "cpu.stat"))
	if err != nil {
		return Stats{}, err
	}
	if s.CPUUsageUsec, err = parseCPUStat(string(b)); err != nil {
		return Stats{}, fmt.Errorf("container %.12s: %w", id, err)
	}
	b, err = fs.ReadFile(fsys, path.Join(dir, "memory.current"))
	if err != nil {
		return Stats{}, err
	}
	if s.MemoryBytes, err = strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64); err != nil {
		return Stats{}, fmt.Errorf("container %.12s memory.current: %w", id, err)
	}
	b, err = fs.ReadFile(fsys, path.Join(dir, "memory.stat"))
	if err != nil {
		return Stats{}, err
	}
	if s.AnonBytes, err = parseMemoryStat(string(b)); err != nil {
		return Stats{}, fmt.Errorf("container %.12s: %w", id, err)
	}
	return s, nil
}

func parseCPUStat(text string) (uint64, error)    { return statField(text, "usage_usec", "cpu.stat") }
func parseMemoryStat(text string) (uint64, error) { return statField(text, "anon", "memory.stat") }

// statField finds "name value" in a flat-keyed cgroup file.
func statField(text, name, file string) (uint64, error) {
	for _, line := range strings.Split(text, "\n") {
		f := strings.Fields(line)
		if len(f) == 2 && f[0] == name {
			return strconv.ParseUint(f[1], 10, 64)
		}
	}
	return 0, fmt.Errorf("%s: no %s", file, name)
}

// ListIDs returns the IDs of the containers that have a cgroup directory, sorted.
func ListIDs(fsys fs.FS) []string {
	var ids []string
	if es, err := fs.ReadDir(fsys, "docker"); err == nil {
		for _, e := range es {
			if e.IsDir() && isID(e.Name()) {
				ids = append(ids, e.Name())
			}
		}
	}
	if es, err := fs.ReadDir(fsys, "system.slice"); err == nil {
		for _, e := range es {
			name, ok := strings.CutPrefix(e.Name(), "docker-")
			if !ok {
				continue
			}
			name, ok = strings.CutSuffix(name, ".scope")
			if ok && e.IsDir() && isID(name) {
				ids = append(ids, name)
			}
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

func isID(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// Sampler turns readings into points. It keeps each container's previous CPU total, so the
// first reading of a container (and the first after a reset) gives memory but no CPU point.
// The zero value is ready to use; not safe for concurrent use.
type Sampler struct {
	cpu  rate.Tracker
	seen map[string]uint64 // containers read last tick, with their CPU total; nil before the first tick
}

// Points reads every container in fsys and returns its points at time at, ordered by
// container ID, then CPU, memory, anon.
//
// names maps container ID to the name to report it under (graph node naming: compose
// service, else container name). An empty name means known but left out (Taproot's own
// containers). IDs not in names are skipped and counted in unknown, so the caller can refresh
// its names from Docker. A container that can't be read is skipped for this tick.
func (s *Sampler) Points(fsys fs.FS, names map[string]string, host string, at time.Time) (pts []model.Point, unknown int) {
	now := map[string]uint64{}
	for _, id := range ListIDs(fsys) {
		name, known := names[id]
		if !known {
			unknown++
			continue
		}
		if name == "" {
			continue
		}
		st, err := Read(fsys, id)
		if err != nil {
			continue
		}
		now[id] = st.CPUUsageUsec
		labels := func() map[string]string { return map[string]string{"host": host, "container": name} }
		// Microseconds of CPU per second of wall time, as a percent of one core.
		if perSec, ok := s.cpu.Next(id, float64(st.CPUUsageUsec), at); ok {
			pts = append(pts, model.Point{Metric: CPUMetric, Labels: labels(), Timestamp: at, Value: perSec / 1e6 * 100})
		}
		pts = append(pts,
			model.Point{Metric: MemoryMetric, Labels: labels(), Timestamp: at, Value: float64(st.MemoryBytes)},
			model.Point{Metric: AnonMetric, Labels: labels(), Timestamp: at, Value: float64(st.AnonBytes)},
		)
		// A restart keeps the container's ID but starts its CPU total from 0 again. What already
		// runs at the first tick isn't a start, so one during the agent's own restart is missed.
		if before, ok := s.seen[id]; s.seen != nil && (!ok || st.CPUUsageUsec < before) {
			pts = append(pts, model.Point{Metric: StartMetric, Labels: labels(), Timestamp: at, Value: 1})
		}
	}
	for id := range s.seen {
		if _, ok := now[id]; !ok {
			s.cpu.Forget(id)
		}
	}
	s.seen = now
	return pts, unknown
}
