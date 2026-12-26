package detect

import (
	"time"

	"taproot/internal/baseline"
)

// WarmUp is how long a component that just appeared isn't judged. Task 3 saw Java services run
// at up to 229% CPU for their first minutes and memory settle at new levels after a restart:
// start-up isn't steady state (decision 0010, tasks 3 and 5).
const WarmUp = 5 * time.Minute

// WarmingUp returns the components whose data starts inside the window (more than one bucket
// after windowStart), with the time it starts: they started or restarted during it.
// requests_per_sec doesn't count, because its empty minutes are 0 from the window's start,
// so it looks present before a service existed.
func WarmingUp(series []baseline.Series, windowStart time.Time) map[string]time.Time {
	first := map[string]time.Time{}
	late := map[string]bool{}
	for _, s := range series {
		if s.Signal == "requests_per_sec" || len(s.Times) == 0 {
			continue
		}
		t := s.Times[0]
		if f, ok := first[s.Component]; !ok || t.Before(f) {
			first[s.Component] = t
			late[s.Component] = t.Sub(windowStart) > time.Duration(s.BucketSeconds)*time.Second
		}
	}
	out := map[string]time.Time{}
	for c, isLate := range late {
		if isLate {
			out[c] = first[c]
		}
	}
	return out
}

// TrimWarmingUp cuts the buckets of each component's first warmUp (warm holds when each
// appeared) out of every one of its series, before anything is judged. Cutting before, not
// dropping findings after: the level check reports a signal's first abnormal run only, so a
// start-up burst dropped afterwards hid a real run later in the same window until the burst
// left it (incident #5, decision 0010 task 6). A series cut to nothing stays, empty. The input
// isn't changed.
func TrimWarmingUp(series []baseline.Series, warm map[string]time.Time, warmUp time.Duration) []baseline.Series {
	out := make([]baseline.Series, 0, len(series))
	for _, s := range series {
		if first, ok := warm[s.Component]; ok {
			cut := first.Add(warmUp)
			i := 0
			for i < len(s.Times) && s.Times[i].Before(cut) {
				i++
			}
			s.Times, s.Values = s.Times[i:], s.Values[i:]
		}
		out = append(out, s)
	}
	return out
}

// MemoryWarmUp is how long a container's memory isn't judged after it (re)starts. A fresh
// process climbs in a line like a leak does: the demo's email went from 40 to 55 MB in the 15
// minutes after a restart, with nothing wrong (decision 0010, task 9). The price is that a leak
// there from the start is reported that much later.
const MemoryWarmUp = 20 * time.Minute

// TrimRestarted cuts each container's memory buckets from before starts[container] +
// MemoryWarmUp. Other signals stay: a restart mustn't hide a component that stopped answering.
func TrimRestarted(series []baseline.Series, starts map[string]time.Time) []baseline.Series {
	out := make([]baseline.Series, 0, len(series))
	for _, s := range series {
		if start, ok := starts[s.Component]; ok && s.Signal == "memory_anon_mb" {
			cut := start.Add(MemoryWarmUp)
			i := 0
			for i < len(s.Times) && s.Times[i].Before(cut) {
				i++
			}
			s.Times, s.Values = s.Times[i:], s.Values[i:]
		}
		out = append(out, s)
	}
	return out
}
