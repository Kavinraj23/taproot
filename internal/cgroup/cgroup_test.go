package cgroup

import (
	"fmt"
	"reflect"
	"testing"
	"testing/fstest"
	"time"

	"taproot/internal/model"
)

func file(s string) *fstest.MapFile { return &fstest.MapFile{Data: []byte(s)} }

func id(n int) string { return fmt.Sprintf("%064x", n) }

// addDocker adds a container's files in the cgroupfs layout (docker/<id>/).
func addDocker(fsys fstest.MapFS, cid string, usageUsec, current, anon uint64) {
	dir := "docker/" + cid + "/"
	fsys[dir+"cpu.stat"] = file(fmt.Sprintf("usage_usec %d\nuser_usec 1\nsystem_usec 2\n", usageUsec))
	fsys[dir+"memory.current"] = file(fmt.Sprintf("%d\n", current))
	fsys[dir+"memory.stat"] = file(fmt.Sprintf("anon %d\nfile 999\nkernel 5\n", anon))
}

// C1
func TestParseCPUStat(t *testing.T) {
	got, err := parseCPUStat("garbage\nusage_usec 285443362\nuser_usec 180935618\nbad line here\n")
	if err != nil || got != 285443362 {
		t.Errorf("parseCPUStat = %d, %v; want 285443362, nil", got, err)
	}
	if _, err := parseCPUStat("user_usec 5\n"); err == nil {
		t.Error("parseCPUStat without usage_usec: want an error")
	}
}

// C2
func TestParseMemoryStat(t *testing.T) {
	got, err := parseMemoryStat("file 100\nanon 4096\nanon_thp 0\n")
	if err != nil || got != 4096 {
		t.Errorf("parseMemoryStat = %d, %v; want 4096, nil", got, err)
	}
	if _, err := parseMemoryStat("file 100\n"); err == nil {
		t.Error("parseMemoryStat without anon: want an error")
	}
}

// C3
func TestReadDockerLayout(t *testing.T) {
	fsys := fstest.MapFS{}
	addDocker(fsys, id(1), 1000, 2000, 1500)
	got, err := Read(fsys, id(1))
	want := Stats{CPUUsageUsec: 1000, MemoryBytes: 2000, AnonBytes: 1500}
	if err != nil || got != want {
		t.Errorf("Read = %+v, %v; want %+v, nil", got, err, want)
	}
}

// C4
func TestReadSystemdLayout(t *testing.T) {
	fsys := fstest.MapFS{}
	dir := "system.slice/docker-" + id(2) + ".scope/"
	fsys[dir+"cpu.stat"] = file("usage_usec 7\n")
	fsys[dir+"memory.current"] = file("8\n")
	fsys[dir+"memory.stat"] = file("anon 9\n")
	got, err := Read(fsys, id(2))
	want := Stats{CPUUsageUsec: 7, MemoryBytes: 8, AnonBytes: 9}
	if err != nil || got != want {
		t.Errorf("Read = %+v, %v; want %+v, nil", got, err, want)
	}
}

// C5
func TestReadMissingFile(t *testing.T) {
	fsys := fstest.MapFS{}
	addDocker(fsys, id(3), 1, 2, 3)
	delete(fsys, "docker/"+id(3)+"/memory.stat")
	if _, err := Read(fsys, id(3)); err == nil {
		t.Error("Read with memory.stat missing: want an error")
	}
	if _, err := Read(fsys, id(4)); err == nil {
		t.Error("Read of an unknown container: want an error")
	}
}

// C6
func TestListIDs(t *testing.T) {
	fsys := fstest.MapFS{}
	addDocker(fsys, id(1), 1, 1, 1)
	addDocker(fsys, id(2), 1, 1, 1)
	fsys["docker/cgroup.procs"] = file("")                // a file, not a container
	fsys["docker/buildkit/cpu.stat"] = file("usage_usec 1") // a directory with another name
	fsys["system.slice/docker-"+id(3)+".scope/cpu.stat"] = file("usage_usec 1")
	fsys["system.slice/sshd.service/cpu.stat"] = file("usage_usec 1")
	got := ListIDs(fsys)
	want := []string{id(1), id(2), id(3)}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ListIDs = %v, want %v", got, want)
	}
	if got := ListIDs(fstest.MapFS{}); len(got) != 0 {
		t.Errorf("ListIDs of an empty tree = %v, want none", got)
	}
}

// --- Sampler ---

var t0 = time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

func pt(metric, container string, v float64, at time.Time) model.Point {
	return model.Point{Metric: metric, Labels: map[string]string{"host": "docker-vm", "container": container}, Timestamp: at, Value: v}
}

// S1, S2, S5: memory every tick; CPU from the second tick, as a percent of one core.
func TestSamplerCPUAndMemory(t *testing.T) {
	fsys := fstest.MapFS{}
	addDocker(fsys, id(1), 1_000_000, 64<<20, 40<<20)
	names := map[string]string{id(1): "email"}
	var s Sampler

	got, unknown := s.Points(fsys, names, "docker-vm", t0)
	want := []model.Point{
		pt(MemoryMetric, "email", 64<<20, t0),
		pt(AnonMetric, "email", 40<<20, t0),
	}
	if unknown != 0 || !reflect.DeepEqual(got, want) {
		t.Errorf("first tick:\n got  %+v (unknown %d)\n want %+v", got, unknown, want)
	}

	addDocker(fsys, id(1), 1_500_000, 65<<20, 41<<20) // +0.5 s of CPU in 1 s
	t1 := t0.Add(time.Second)
	got, _ = s.Points(fsys, names, "docker-vm", t1)
	want = []model.Point{
		pt(CPUMetric, "email", 50, t1),
		pt(MemoryMetric, "email", 65<<20, t1),
		pt(AnonMetric, "email", 41<<20, t1),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("second tick:\n got  %+v\n want %+v", got, want)
	}
}

// S3: a counter that went down (restart) gives no CPU point that tick, then resumes.
func TestSamplerCounterReset(t *testing.T) {
	fsys := fstest.MapFS{}
	names := map[string]string{id(1): "ad"}
	var s Sampler
	addDocker(fsys, id(1), 9_000_000, 1, 1)
	s.Points(fsys, names, "docker-vm", t0)
	addDocker(fsys, id(1), 100, 1, 1)
	got, _ := s.Points(fsys, names, "docker-vm", t0.Add(time.Second))
	for _, p := range got {
		if p.Metric == CPUMetric {
			t.Errorf("CPU point after a reset: %+v", p)
		}
	}
	addDocker(fsys, id(1), 2_000_100, 1, 1) // 2 cores' worth in 1 s
	got, _ = s.Points(fsys, names, "docker-vm", t0.Add(2*time.Second))
	if len(got) == 0 || got[0].Metric != CPUMetric || got[0].Value != 200 {
		t.Errorf("after the reset, got %+v; want CPU 200 first", got)
	}
}

// S4: a name of "" means known but left out (Taproot's own containers); an ID not in names
// is unknown, skipped, and counted so the caller can refresh its names from Docker. A
// container that can't be read is skipped without stopping the others.
func TestSamplerSkips(t *testing.T) {
	fsys := fstest.MapFS{}
	addDocker(fsys, id(1), 1, 1, 1) // own project
	addDocker(fsys, id(2), 1, 1, 1) // Docker doesn't know it yet
	addDocker(fsys, id(3), 1, 1, 1) // unreadable
	delete(fsys, "docker/"+id(3)+"/cpu.stat")
	addDocker(fsys, id(4), 1, 7, 3) // reported
	names := map[string]string{id(1): "", id(3): "cart", id(4): "ad"}
	var s Sampler
	got, unknown := s.Points(fsys, names, "docker-vm", t0)
	want := []model.Point{pt(MemoryMetric, "ad", 7, t0), pt(AnonMetric, "ad", 3, t0)}
	if unknown != 1 || !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v (unknown %d), want %+v (unknown 1)", got, unknown, want)
	}
}

// A container that disappears is forgotten: if its ID came back, its first tick would be a
// fresh baseline, not a rate across the gap.
func TestSamplerForgetsGoneContainers(t *testing.T) {
	fsys := fstest.MapFS{}
	names := map[string]string{id(1): "ad"}
	var s Sampler
	addDocker(fsys, id(1), 1_000_000, 1, 1)
	s.Points(fsys, names, "docker-vm", t0)
	empty := fstest.MapFS{}
	s.Points(empty, names, "docker-vm", t0.Add(time.Second))
	addDocker(fsys, id(1), 5_000_000, 1, 1)
	got, _ := s.Points(fsys, names, "docker-vm", t0.Add(2*time.Second))
	for _, p := range got {
		if p.Metric == CPUMetric {
			t.Errorf("CPU point right after the container came back: %+v", p)
		}
	}
}

// A start is reported once when a container restarts (same ID, CPU total from 0 again) or
// appears; not for what already ran when the agent started.
func TestSamplerReportsStarts(t *testing.T) {
	fsys := fstest.MapFS{}
	names := map[string]string{id(1): "email", id(2): "ad"}
	var s Sampler
	starts := func(sec int) (out []string) {
		pts, _ := s.Points(fsys, names, "docker-vm", t0.Add(time.Duration(sec)*time.Second))
		for _, p := range pts {
			if p.Metric == StartMetric {
				out = append(out, p.Labels["container"])
			}
		}
		return out
	}
	addDocker(fsys, id(1), 9_000_000, 1, 1)
	if got := starts(0); got != nil {
		t.Errorf("first tick: %v, want none", got)
	}
	addDocker(fsys, id(1), 100, 1, 1)
	if got := starts(1); !reflect.DeepEqual(got, []string{"email"}) {
		t.Errorf("restart: %v, want email", got)
	}
	addDocker(fsys, id(1), 200, 1, 1)
	addDocker(fsys, id(2), 5, 1, 1)
	if got := starts(2); !reflect.DeepEqual(got, []string{"ad"}) {
		t.Errorf("new container: %v, want only ad", got)
	}
	if got := starts(3); got != nil {
		t.Errorf("steady: %v, want none", got)
	}
}
