# 0010: Root-cause engine (M6)

M6's goal (design section 8): with one of the three injected failures switched on (ad service CPU, Kafka overload, memory leak), the engine names the cause correctly. Tasks:

1. per-container CPU and memory;
2. frozen baselines;
3. anomaly and trend check;
4. graph walk and timing order (hand-written piece 3; waived 2026-12-02 at the user's request: Claude writes it and explains it back);
5. incident record and engine loop;
6. Grafana incident view;
7. proof.

The demo's switches are the flagd flags `adHighCpu`, `kafkaQueueProblems` and `emailMemoryLeak` (the demo's memory leak is in the email service).

## Task 1: CPU and memory per container (2026-12-02)

- **Decision:**
  - **The agent reads each container's cgroup v2 files every second** (`internal/cgroup`):
    - `cpu.stat usage_usec` becomes `container_cpu_percent` (Δ CPU time / Δ wall time × 100, so 100 = one full core, through `rate.Tracker`, which gives no point on the first reading or after a counter reset);
    - `memory.current` becomes `container_memory_bytes`;
    - `memory.stat anon` becomes `container_memory_anon_bytes`.
  - Points are labelled `{host, container}`.
  - **Paths:** `docker/<id>/` (the cgroupfs layout in Docker Desktop's VM), falling back to `system.slice/docker-<id>.scope/` (systemd hosts, for M7's cloud VMs).
  - **The agent shares the VM's cgroup namespace** (`cgroup: host` in compose). With its own private namespace it sees only its own cgroup (checked).
  - **Names:** `discovery.ContainerName`, the compose service or else the container name. It's now shared with the graph's connection points, so a container's metrics and its graph node have the same name. The ID → name map comes from Docker, refreshed every 15 s, and on the next tick after an unknown container ID appears. Taproot's own compose project is left out, as for sensors and connection edges.
  - **Grafana:** "CPU per container" and "Memory per container (anon)" panels on the Services dashboard.
- **Why:**
  - Before this, Taproot had one CPU number for the whole VM and no memory per service. The engine couldn't have seen the ad CPU or memory leak scenarios at all.
  - *cgroups, not summing `/proc/<pid>`:* cgroups count every process the container ran, children that already exited included, and charge memory the way the kernel limits it. Summing per process misses exited children and counts shared pages twice.
  - *anon as well as memory.current:* page cache grows and shrinks with file reads. A leak grows the program's own memory, which is anon. The trend check (task 3) will watch anon.
  - *Every second:* design section 5 picked 1-second data so the engine can tell which of two things turned abnormal first.
- **Checked on 2026-12-02:**
  - 25 demo containers report about one CPU point a second, plus memory, with none of Taproot's own containers. That's about 75 points a second. The agent's first tick logged 50 points (memory only, as designed).
  - **`adHighCpu` on at 03:53:26:** `ad`'s CPU averaged 16–43% per 15 s bucket before. From about 03:54:45 (≈ 80 s later, flagd reload plus the service's flag cache) it held at **300–435%** (more than 4 cores), with peaks over 600%. After the flag went off at 04:01:56, it was back under 60% by 04:03:31.
  - **`emailMemoryLeak` = `100x` on at 04:03:57:** `email`'s anon memory was flat at 37.1–38.4 MB per 30 s bucket for the 4 minutes before. It then climbed steadily from 37.5 MB to **42.2 MB by 04:09**, about 0.9 MB a minute (+12% in 5 minutes). The flag file was then restored to the demo's committed version (all flags off).
  - **For tasks 3 and 7:** the leak is a slow, steady climb, not a jump. Compared level-wise with a frozen baseline it would take a long time to look abnormal. That's the case design section 5 gave the trend check for. The proof may use `1000x` to keep the run short.
- **Limits:**
  - Docker's container list is needed to name containers. While Docker is unreachable, new containers are skipped, though already-named ones keep reporting.
  - During `adHighCpu` the whole VM slows down (ad takes 4+ cores of 6). Grafana took minutes to restart in that window. This is what the scenario is meant to do, but it also slows Taproot.

## Task 2: frozen baselines (2026-12-02)

- **Decision:**
  - **`engine baseline -last 30m` (or `-from/-to`) learns "normal" for every signal of every component from a window picked by hand, and freezes it.** It's stored as a new set in Postgres (`baseline_sets`, `baselines`, next to the graph). The newest set is active, older ones are kept, and none is ever changed. `engine baseline show` prints the active one.
  - **Signals** (`store.SignalSeries`), with components named like graph nodes:

    | Component | Signals | Bucket |
    |---|---|---|
    | every container | `cpu_percent`, `memory_anon_mb` | 10 s |
    | every service with server/consumer spans | `requests_per_sec` (an empty minute counts as 0), `error_pct`, `latency_p95_ms` (an empty minute has none) | 1 min |
    | `kafka` | `consumer_lag` per group (topics added up per reading), `messages_in_per_sec` per topic | 10 s |

  - **Per signal:** n, mean, population standard deviation, nearest-rank p50/p95/p99, min, max. These are hand-written statistics, as design section 6 asks (`internal/baseline`).
  - **Guards:** the window must be at least 20 minutes, in the past, and given explicitly. A signal with values in under half its buckets is skipped and listed. A signal whose **p95 is over 5× its median** is listed under "CHECK THESE".
- **Why:**
  - *Frozen:* a baseline that keeps learning absorbs a slow leak (design section 5).
  - *Two bucket sizes:* metrics arrive every second, and 10 s smooths single-sample spikes while keeping timing. Span traffic is light: in the window below, most services had under 1 request a second, many 0.03–0.07. A 10 s p95 would rest on nothing.
  - *Guard on p95, not max (changed during the task):* the first live run used "max over 5× median" and flagged 14 of 110 signals in a window known to be calm. One-bucket CPU spikes of about 100% (likely garbage collection in the Java/.NET services) and one slow request on an idle service set the max. An incident lasts minutes, so it lifts the p95. With the p95 rule, the same window flags 7, and they are informative (next point).
  - *Explicit window:* while planning, a window that happened to include the `adHighCpu` test gave `ad` a CPU spread of 175 points, which would have hidden that very failure.
- **Learned live:** set #3 from 04:18–04:48 UTC (all flags off since about 04:10), 110 signals, none skipped. Sets #1 and #2 are the same window, learned while settling the guard rule. Examples:

  | Signal | Mean | sd | p95 | For comparison |
  |---|---|---|---|---|
  | `ad` cpu_percent | 25.8 | 17.6 | 63.3 | `adHighCpu` gave 300–435 |
  | `email` memory_anon_mb | 51.2 | 0.6 | 52.2 | flat; the earlier leak test's memory (task 1) was never released, so normal is now 51 MB, not 38 |
  | `kafka` consumer_lag `fraud-detection` | 0.09 | 0.15 | 0.4 | |
  | `kafka` consumer_lag `accounting` | 65.7 | 17.3 | 92 | accounting always runs behind |
  | `checkout` latency_p95_ms | 4984 | 1701 | 7438 | slow on this loaded laptop, even when calm |
  | `checkout` error_pct | 6.3 | 20.7 | 50 | |
  | `shipping` error_pct | 5.3 | 19.2 | 33 | |

  Flagged by the p95 rule: latency of `payment`, `quote`, `currency`, `ad`, `order-auditor` and `order-ledger`, and `cart` CPU. That's not an incident: those services get 1–2 requests a minute (or idle near 0% CPU with bursts), so a per-minute p95 is mostly the luck of which request came.
- **For task 3:**
  - Single 10 s buckets jump to about 100% CPU in calm Java/.NET services. A one-bucket z-score would raise false alarms, so the check needs persistence (several buckets in a row) or robust statistics.
  - Latency on low-traffic services is too noisy to judge per minute. It needs a minimum request count or a longer bucket.
  - Calm errors aren't 0 for `checkout` and `shipping`, so an error check must use the baseline, not "any error".

## Task 3: who's sick, and since when (2026-12-02)

- **Decision:**
  - **`engine detect [-last 15m]` compares the window's signals with the active baseline** (`internal/detect`, pure functions, hand-written statistics) and prints the sick components, earliest first. Each finding has **Since**, the start of the bucket where it turned abnormal: the graph walk (task 4) needs the cause to have turned abnormal before its effects. Signals now carry each bucket's start time (`Series.Times`).
  - **Level check:** a signal is abnormal at **4 spreads** from its frozen mean, and a finding needs a run of abnormal buckets in a row: **3 × 10 s** or **2 × 1 min**. Since is the first bucket of the first such run.
    - *Corrected 2026-12-05 (task 7):* runs less than 5 minutes apart (`EpisodeGap`, equal to the incident's `ResolveAfter`) are one episode, and the **latest** episode is reported whole: its start, peak and end. Reporting the window's first run dated the ad drill's incident #7 from an earlier, closed test episode (#6, 01:07:20) with that episode's peak. Tests E1–E4 and W4. Replays: `-to 01:14:10` now gives ad since 01:13:30 (was 01:07:20); `-to 01:20:40` still names kafka since 01:19:40, medium.
    - **Minimum spread per signal** (CPU 5 points, latency 50 ms, error 5 points, lag 5 messages, rates 0.05/s): some calm signals barely move (`fraud-detection` lag: 0.15 messages), which would make a lag of 1 a fever.
    - **Latency and error % are judged only in minutes with ≥ 3 requests.**
    - **Traffic (`requests_per_sec`, `messages_in_per_sec`) is sick only when it drops.** The demo's load generator moves between ~3 and ~13 requests a second at the frontend on its own; more requests is more demand, not a broken component. Traffic that drops means something stopped answering or sending.
  - **Trend check, for memory (`memory_anon_mb`) only:** a straight line fitted through the window's buckets (least squares; at least 30 buckets) must explain ≥ 80% of the variation (R²), grow ≥ 2 MB and ≥ 5 spreads over the window, and end above the frozen p99. Since is where the climb last left the normal range (the bucket after the last one at or below p99).
  - **Memory has no level check.**
  - **Baseline set #4** (04:18–05:37 UTC, "calm, covers both load modes") replaced #3 (04:18–04:48), stretching the same calm stretch so it includes both of the load generator's modes, ~3 and ~13 requests a second at the frontend.
- **Why:**
  - *Persistence, not a single bucket:* calm Java/.NET services jump to ~100% CPU for a single 10 s bucket (task 2). Three in a row is 30 s; the scenarios last minutes.
  - *No memory level check (changed during the task):* after Docker Desktop was restarted, six components settled flat at well above the baseline learned from long-running processes: `flagd-ui` 33 MB against 13.6 ± 0.9, `order-auditor` 22 against 7.5 ± 0.1, `fraud-detection` 173 against 139 ± 3.7, plus `ad`, `accounting`, `order-ledger`. Still there 10 minutes after start-up, so not warm-up. A process's memory level depends on its age and history, so a level check would cry wolf after every redeploy. A leak is memory *growing*, which the trend check sees whatever level it starts from.
  - *Trend needs straightness and size:* R² alone flags any small drift (a 0.1 MB rise over 12 minutes is a fine line); growth alone flags GC sawtooth. Requiring both, plus ending above p99, leaves steady leaks.
- **Checked on 2026-12-02** (stack freshly restarted at ~06:20 UTC):
  - **Right after start-up (06:21–06:26):** 6 components flagged: JVM warm-up CPU (`ad`, `fraud-detection`, `kafka`, up to 229%) and fresh memory levels. Start-up isn't steady state; task 5's loop should not judge the first minutes after the engine or the stack starts.
  - **Calm, 10 minutes later, memory level check removed:** "nothing sick: all 25 components within normal".
  - **`adHighCpu` on at 06:37:34:** `ad` only, `cpu_percent` level since **06:37:50**, peak 404% against 19.2 ± 18.1 (+21 spreads). Nothing else flagged, although ad uses 4 cores. Off at 06:41:23.
  - **`emailMemoryLeak` = `1000x` on at 06:41:31: not caught, and rightly by these rules.** `email`'s anon memory jumped from 44 to 74 MB within a minute, and its total hit the container's 100 MiB limit (~92 MB). From then on the kernel swapped leaked pages out, and anon wobbled between 50 and 70 MB for 12 minutes: no line to fit. `1000x` is a jump to the ceiling, not a slow leak. Catching it needs a "pinned at its memory limit" signal (memory.current against memory.max, which the agent doesn't collect). Left out of task 3; the proof uses `100x`.
  - **`emailMemoryLeak` = `100x` on at 06:55:34** (after restarting `email` to drop the earlier leak): quiet at 9 and 12 minutes; at 15 minutes (`-last 15m`), `email` `memory_anon_mb` **trend since 07:00:30**, 70.9 MB against 48.4 ± 4.2, grew 6.3 spreads (≈ 1.8 MB a minute). Time to detect is set by the 5-spread rule: `email`'s spread in set #4 is 4.2 MB (set #3's was 0.6), so it takes ~21 MB of growth. Flags restored and `email` restarted at 07:10:51.
- **Limits:**
  - A component that restarts mid-window jumps its memory (and drops it); the trend check sees the drop as a broken line and stays quiet, which is right for this task but means a leak that ends in an OOM kill is caught only before the kill.
  - Components that appeared after the baseline was learned have no baseline and are skipped. A new baseline is learned by hand.
  - A slow leak is caught only after it grows 5 spreads, which for `email` is ~15 minutes at `100x`. Task 5's loop needs a window of at least 15 minutes.
  - `kafkaQueueProblems` isn't checked live yet; task 7's proof covers all three.

## Task 4: the likely cause, from the graph and the timing (2026-12-02)

- **Ownership:** hand-written piece 3 (CLAUDE.md, design section 9). The user waived the rule for this task on 2026-12-02. Claude wrote `internal/rootcause` and explains it back with understanding checks.
- **Decision:**
  - **`engine detect` names the likely cause** after the sick list, from the sick components (task 3) and the dependency graph (M5, arrows seen in the last 24 h) (`rootcause.Walk`, pure functions).
  - **Who depends on whom:** call, db, publish and tcp arrows point from the component that depends to the one it needs. A **consume** arrow follows the data (`kafka → fraud-detection`), so it's turned around: the reader depends on kafka (the direction note in 0009, task 2). Pairs seen several ways count once.
  - **The walk:** from every sick component, follow "depends on" downwards, **stepping only onto sick components**. A healthy component in between stops it: the data doesn't show the symptom passing through. Every sick component reached "explains" the one the walk started from, along that path.
  - **Choosing causes:** greedily, the sick component that explains the most still-unexplained sick components wins, then the next. Ties go to the one that turned sick earlier, then by name. A dependency explains everything its dependents explain, plus them, so the bottom of a chain always wins. Every sick component ends up either a cause or explained by exactly one.
  - **Confidence from timing:** for each component a cause explains, the effect turned sick
    - **after** the cause if at least 10 s later (one fine bucket);
    - **before** it if at least 1 min earlier (one coarse bucket: a span signal's Since is the start of its minute);
    - otherwise **too close to call**.

    | Confidence | When |
    |---|---|
    | high | every effect came after |
    | medium | some too close; or nothing to cross-check (a cause explaining nothing) |
    | low | some effect came clearly before: structure and timing disagree |

    Each cause carries plain-language reasons.
  - **`engine detect -to RFC3339`** replays a past window (data stays 48 h), so scenarios can be re-checked without re-breaking the shop.
  - **Two detector fixes (task 3's code), found by the first live Kafka run:**
    - **Since = where the signal left normal**, not where it crossed the 4-spread bar. After a qualifying run is found, step back through readings still above the frozen p99 (below the frozen min, for traffic). Something that builds up, like lag, crosses the bar minutes after it started.
    - **Series are sorted by time in Go.** In ClickHouse an `ORDER BY` after `UNION ALL` sorts only the last SELECT, so the consumer-lag half of the Kafka query came back unsorted. "3 in a row" and Since were then effectively random for lag. Baselines weren't affected (order doesn't change their statistics). The integration test now checks the order of six lag buckets; it failed on all three runs before the fix.
- **What the demo's Kafka scenario does** (from its source): `kafkaQueueProblems` makes checkout send 100 extra copies of every order **and** makes fraud-detection sleep 1 s per message. Both the flood and the slow consumer build the lag. So fraud-detection's latency rising together with kafka's lag is the truth, and "too close to call" is the honest answer.
- **Checked on 2026-12-02,** by replaying stored windows with baseline #4 (all times UTC):

  | Case | Window | Result |
  |---|---|---|
  | calm | 06:26–06:36 | nothing sick, no cause |
  | `adHighCpu` (on 06:37:34) | 06:35–06:41 | **ad** since 06:37:50, medium (alone: nothing to cross-check) |
  | `kafkaQueueProblems` (on ~07:19, off 07:27:42) | 07:12:42–07:27:42 | **kafka** since 07:19:30, explaining fraud-detection (latency since 07:19:00), medium (too close to call) |
  | `emailMemoryLeak` 100x (on 06:55:34) | 06:55–07:10 | **email** trend since 07:00:30, medium (alone) |

  Before the two fixes, the same Kafka window gave **kafka, low** ("fraud-detection turned sick 7m0s earlier"). Live at 07:24 it gave 2m40s earlier.
  - The leak replay must end before 07:10:50, when `email` was restarted to clear the leak. A window ending at 07:11 sees the fall and no trend (task 3's limit: a restart breaks the line).
- **Limits:**
  - **The shared VM isn't in the graph.** A service eating the host's CPU (ad at 400%) can slow unrelated services, which would show as separate causes. In these runs nothing else got sick.
  - A cause that explains nothing gets medium at best: with one sick component there's nothing for timing to confirm.
  - The walk trusts the graph's arrows seen in the last 24 hours. A dependency first used during the incident is there only once the graph service has seen it.
  - "High" needs every effect at least 10 s after the cause. In the demo's scenarios the effects come within seconds (Kafka) or not at all (ad, email), so none reached high.

## Task 5: incident records, and the engine running by itself (2026-12-02)

- **Decision:**
  - **`engine run` checks every 30 s** (`-every`), over the last 15 minutes (`-last`; a slow leak needs 15, task 3). Each check:
    1. reads the active baseline and the signals;
    2. judges them (task 3), leaving out what's warming up;
    3. walks the graph (task 4);
    4. brings the **incident records** in Postgres in line with the likely causes, in one transaction.
  - It runs as the compose service `engine`. `engine incidents [-all]` lists the records.
  - **Stateless** (design section 5): every check starts from the open incidents in Postgres, so a restarted engine carries on with the same records. A partial unique index allows **one open incident per cause**, even if two engines race. A failed read (ClickHouse, Postgres, no baseline) stores nothing and is retried next check: open incidents are never closed for lack of data.
  - **An incident** (`internal/incident`) holds:
    - cause, started, last seen, ended;
    - confidence and reasons;
    - what it explains (component, graph path, timing);
    - the cause's own findings with their numbers against normal;
    - one **example trace**: the slowest server/consumer request among the cause's and its effects' services since it started (`store.ExampleTrace`; kafka has no spans of its own, so its example comes from its consumers);
    - the baseline set it was judged against.

    Kept for good (design section 5, Storage).
  - **Matching, by cause component** (`incident.Plan`):
    - a cause is **fresh** while it was abnormal within the last 5 minutes;
    - a fresh cause updates its open incident: start keeps the earliest, last seen = when it was last abnormal, the rest becomes the latest;
    - a fresh cause without an open incident opens one;
    - an open incident whose cause hasn't been abnormal for **5 minutes** closes, **ending when it was last abnormal**;
    - a cause that's named but no longer fresh opens nothing.
  - **Findings carry Until** (`detect`): the end of the last abnormal bucket (level), or the window's end (trend). A sick component's Until is its findings' latest.
  - **Warm-up** (`detect.WarmingUp`, `DropWarmingUp`): signals are read for the window plus 5 minutes before it. A component whose data starts inside that span appeared during it (a stack start, a restart), so its findings from its first 5 minutes are dropped. `requests_per_sec` doesn't count for this, because its empty minutes are 0 from the start. `engine detect` uses the same step.
    - *Corrected 2026-12-05 (task 6's finding):* the warm-up buckets are now cut out before judging (`detect.TrimWarmingUp`), not findings dropped after. The level check reports only a signal's first abnormal run, so a dropped start-up burst hid a real run later in the same window. Incident #5 opened 6.5 minutes late because of it.
- **Why:**
  - *Last seen = last abnormal, not "now" (changed during the task):* the detector looks back 15 minutes, so a fever that's over is still named until it leaves the window. With "last seen = the check that named it", the first live incident would have stayed open ~20 minutes past the end of its fever. Worse, once closed, the next check would have opened a duplicate from the same old run. The first live run showed it: incident #1's ending was the old binary's "now", minutes after kafka recovered.
  - *By cause component:* a check doesn't know an incident's ID. The component is what stays the same between checks, and its Since can move as more of the run comes into the window.
- **Checked on 2026-12-02** with the engine on the host (the Docker VM couldn't reach Docker Hub to build its image, see Limits), baseline #4, times UTC:
  - **Calm, 08:12–08:18:** 12 checks, no incident, no errors.
  - **`kafkaQueueProblems` on 08:18:47:**
    - incident **#1 kafka opened 08:19:49**, since 08:19:00;
    - the engine was **killed at 08:20:46 and started again**: the new process updated #1 (one row, same ID), its first check re-grading it "too close to call" with fraud-detection;
    - flag off at 08:23:10. Kafka's CPU then spiked to 171% (1-minute average) while the broker worked off the flood. #1 closed at 08:44, but with the old binary's "now" as its end, which led to the change above.
    - #2 opened for **recommendation** latency, since 08:28: p95 1.2–1.4 s for two minutes against 0.2 s. Its median had gone from ~10 ms to 80–180 ms from 08:18, when the flood began and the load generator switched to its busy mode. A real slowdown of the shared VM, which isn't in the graph (task 4's limit), so it stands alone.
  - **Second run with the fixed engine** (flag on 08:48:10, off 08:51:14):

    | # | Cause | Started | Ended | Notes |
    |---|---|---|---|---|
    | 3 | accounting | 08:45:40 | 08:46:10 | a 30 s CPU spike (peak 93% against 2.8 ± 4.4), closed at 08:51:37 with its end at its last abnormal bucket |
    | 4 | kafka | 08:48:20 | 09:10:00 | opened 08:49:06 as **low** ("accounting turned sick 2m40s earlier", the leftover spike), later high and medium as the walk saw fraud-detection and order-auditor come after; closed 09:15:05 |

    - **The demo's accounting consumer got stuck.** At ~08:43 its Kafka client logged "1/1 brokers are down", its group session timed out, and it waited for the coordinator from then on: no consume spans, lag flat at ~850 against 115 ± 48. The engine kept #4 open for that reason. `docker restart accounting` at 09:06 got it consuming by 09:08; the lag fell under the bar, and #4 closed 5 minutes after its last abnormal bucket.
    - **No duplicate** opened while the 08:48–09:10 fever stayed in the 15-minute window.
  - Example traces open with `cmd/trace`. #1's was a 10.9 s fraud-detection `process orders`, the flag's 1 s-per-message sleep piling up.
- **Limits:**
  - Confidence can flip between medium and high from one check to the next as effects come into and out of the window. Each change is logged, and the record keeps the latest.
  - An incident ends 5 minutes after its cause's last abnormal bucket, so "closed" appears that much later than the recovery.
  - Effects aren't incidents of their own. A component explained by a cause in one check and alone in another (accounting, #3 and #4) can have its own short incident as well.
  - The shared VM isn't a graph node, so a host-wide slowdown shows as separate small incidents (#2).
  - The `engine` container image wasn't built this time: the Docker VM's DNS failed ("bad address registry-1.docker.io") while the host's worked. The engine ran from the host with the same binary and configuration.

## Task 6: the incident view in Grafana (2026-12-05)

- **Decision:**
  - **Dashboard "Incident"** (`incident.json`, uid `taproot-incident`). It shows one incident record with the evidence design section 5 asks for. The `incident` variable picks the record, newest first. Panels:
    - **What happened:** cause, confidence, open/closed, start, last abnormal, end, how long it lasted, reasons, baseline set. The example trace links to the Trace dashboard.
    - **Broken path:** the dependency graph seen in the time range, as in `graph.json`. The cause is red, what it explains orange, and a sick hop in between yellow. The arrows along each effect's path to the cause are thick and red (`highlighted`). A path hop matches an arrow in either direction, because paths follow "depends on" while stored arrows follow the data or the dial (0009).
    - **Timeline:** the cause and each effect, by when they turned abnormal, with seconds after the cause, the walk's timing (after / too close / before) and the path.
    - **Findings:** the cause's own abnormal signals with the normal they were compared with. This comes from the record alone, so it stays when the raw data is gone.
    - **Against normal:** one chart per finding of the cause (a repeated panel). Each shows the signal bucketed exactly as `store.SignalSeries` does (10 s, or 1 min for spans), with the record's mean and mean ± 4 sd (`detect.Defaults().Z`) as dashed lines. An annotation shades the incident and marks each effect turning abnormal.
    - **Example trace:** the record's trace as a waterfall.
    - **All incidents:** a list whose number opens that incident with the time range set to 10 minutes before it to 5 minutes after it.
  - **The engine runs as its compose service.** Its image built this time.
  - **Check 8 in `check-grafana.sh`** (`grafana_queries.py incident`). It opens the dashboard on the newest incident that started within 47 h, the way a link would, and checks:
    - the summary is the record;
    - the graph marks the cause and every effect, and highlights exactly the path arrows;
    - the timeline lists the components in order with the right offsets;
    - each chart reaches the finding's peak and draws the record's normal lines;
    - the trace panel shows every stored span;
    - the list has the incident and its link;
    - the annotations have one mark per component.

    With no recent incident it prints SKIP.
- **Why:**
  - *SQL in the dashboard, no new Go:* the record already holds the path, times, numbers and trace. Grafana reads Postgres and ClickHouse directly, as the other dashboards do.
  - *The chart repeats the detector's bucketing:* a chart bucketed another way would show a different peak than the one the engine judged. Check 8 compares them, so the dashboard's copy of the SQL can't drift from `signals.go` unnoticed.
  - *Normal lines from the record, not the baselines table:* the record keeps the mean and sd it was judged against, even if a newer baseline set becomes active later.
- **Limits:**
  - Records are kept for good, but raw metrics and spans only 48 h. An older incident keeps its summary, graph, timeline and findings, but its charts and trace are empty.
  - Only the cause's findings are charted: effects' findings aren't stored.
  - The graph is the one seen in the dashboard's time range, not the exact snapshot the walk used (arrows seen in the 24 h before each check).
  - No image renderer, so check 8 proves the data each panel gets. The pixels are for a person to look at.
- **Checked on 2026-12-05**, stack started ~00:21 UTC, engine in compose (image built), baseline #4:
  - Before any recent incident: check 8 printed SKIP. Every query also ran against stored incident #4: `accounting → kafka` was the one arrow highlighted.
  - **`adHighCpu` on 00:32:59, off 00:40:47.** ad's CPU went from 4–10% to 740–780% per 30 s from 00:33:30.
    - Incident **#5 ad** opened 00:39:39, since 00:33:10, medium ("nothing sick depends on ad").
    - Check 8 passed, open and again after closing:
      - the chart reached the record's peak of 794.6 against normal 19.2 ± 18.1;
      - the example trace showed 14 of 14 spans.
    - #5 closed 00:46:09, ending 00:41:00 (its last abnormal bucket).
  - `check-grafana.sh`: 54 PASS. `go test ./...` green.
  - **Found (fixed after this task, see task 5's warm-up correction): the incident opened 6.5 minutes late.**
    - Replays up to `-to 00:39:30` said "nothing sick".
    - ad (Java) started at 00:23:40, and its start-up CPU burst at 00:24:30 is the window's first abnormal run.
    - `level` reports only the first run. `DropWarmingUp` then drops that finding, since it's in ad's first 5 minutes, after detection. So the real run from 00:33:10 wasn't seen until the burst left the 15-minute window.
    - Task 5's warm-up should cut the warming-up buckets out before judging, not drop findings after.
    - **Fixed** the same day:
      - Tests W2 (a start-up burst, then a real run) and W3 (the burst alone) are in `cmd/engine/run_test.go`. W2 failed with "nothing sick" before the fix.
      - Replays over the same data: `-to 00:34:00` names ad since 00:33:10 (peak 763.8), where before it found nothing up to 00:39:30. `-to 00:30:00` still finds nothing.

## Task 7: the proof (first run, 2026-12-05): three PASS, two of them not trusted yet

- **Decision:**
  - **`scripts/check-engine.sh` (`make engine-proof`):**
    - checks its preconditions first: flags clean, engine running, an active baseline, no open incident;
    - for each drill (ad, kafka, email), switches the flag on, polls the incident records until the expected cause is named or the deadline passes (5 / 6 / 25 min), then switches the flag off;
    - judges the result, runs check 8 on the incident (`grafana_queries.py incident <id>`) and waits for calm;
    - puts the flag file back on any exit, Ctrl-C included (tested).
  - **"Identified correctly"** (`scripts/engine_proof.py`, unit tests V1–V4 in `make test`):
    - PASS: an incident names the expected cause;
    - FAIL: nothing names it, or another incident blames a component the expected incident explains (a symptom named as a cause);
    - NOTE: any other incident.
- **First run, flags restored afterwards:**

  | Drill | Flag on | Incident | Since | Opened | Result |
  |---|---|---|---|---|---|
  | ad | 01:13:29 | #7 ad, medium | 01:07:20 (wrong) | +28 s | PASS, start time wrong |
  | kafka | 01:19:41 | #8 kafka, medium, explains fraud-detection | 01:19:40 | +45 s | PASS |
  | email 100x | 01:32:12 | #9 email, medium, trend | 01:35:40 | +344 s | PASS, not a fair test |

  Check 8 passed on #7, #8 and #9.
- **What the run showed:**
  - **The level check reports a signal's *first* abnormal run in the window, so an incident can take an earlier, already-closed episode's start and peak.** The interrupt test at 01:07 left #6 (ad, 01:07:20–01:08:00). The drill's run at 01:13 was the second in the window, so #7 opened with #6's start (01:07:20) and peak (403.7). Same weakness as task 6's warm-up bug, but here the earlier run is a real past episode, so cutting warm-up doesn't help. A live engine needs the current episode's start.
  - **The email drill measured a restart, not just a leak.** The drill restarts `email` to clear leaked memory, and a fresh `email` climbs back by itself, without the flag:
    - 34 → 49 MB from 01:26 to 01:33;
    - 38 → 46 MB in the 5 minutes after the second restart.

    #9's trend (5.3 spreads, latest 59.8 MB against 48.4 ± 4.2) was the leak on top of that climb. So 208 s isn't the leak's time to detect. And no run yet shows that the climb alone stays quiet.
- **Not closed:** M6's proof needs these two fixed and a fair rerun (see m6 next steps).

## Task 8: what the first night on the Mac found (2026-12-25)

The drills and the loss proof ran on the MacBook overnight, then the laptop went to sleep and woke on and off until morning. Loss proof: 6 of 6 PASS. Drills: `ad` PASS (incident #1, opened 47 s after the flag), then the run stopped on a false incident, so **kafka and email haven't been rerun on the Mac yet**.

- **False incident: flagd-ui "leaking".** Its memory drifted from 137.0 to 139.2 MB in 12 minutes, which passed the trend check's flat 2 MB minimum.
  - **Fix:** the climb must also be at least 5% of the normal mean (`TrendMinShare`). The email leak was 12% in 5 minutes.
- **The processor couldn't catch up after a long outage.** The kernel killed it for passing its 128 MB, 114 times, and it was still looping in the morning.
  - **Cause:** the dedup lookup loaded the key of every stored row between a batch's oldest and newest timestamps. A catch-up batch mixes points hours apart, so that was hours of keys: 3 to 110 MB of heap in a quarter of a second.
  - **Fix:** it reads only the seconds the batch has rows in, and keeps only the batch's keys. Batches are also capped (5,000 records, 1 MB a fetch); the cap alone didn't stop the kills.
  - **Proof:** with the real backlog, 562,457 queued spans drained in about 30 s, no restarts, about 70 MB at most.
  - The M3 loss proof missed it because its outages last 60 s.
- **ClickHouse ran out of its 1 GB** and restarted 11 times. Its own diagnostic logs were its biggest tables. **Fix:** they're off (`deploy/clickhouse/low-memory.xml`).

**Limit found, not fixed:** the per-minute summaries can miss rows the raw tables have. If ClickHouse stores a batch and then fails while updating a summary, the retry finds the raw rows stored and skips them. Overnight the request summary was short by 2.7% in the worst hour (6,038 of 221,599) and by at most 0.2% in the others. Raw data was complete. `check-loss.sh` compares raw tables only, so it doesn't see this.

## Task 9: false alarms and a blind engine, then a clean proof (2026-12-25)

Four runs of the drills on the Mac, after the overnight one. Each found something wrong with the engine or with the proof itself.

**Wrong blame, and what changed:**

- **A restart looked like a leak.** `email`'s memory climbs from about 40 to 55 MB in the 15 minutes after a restart (incident #21, no fault injected).
  - **Fix:** the agent reports `container_started` when a container appears or its CPU total resets. The engine ignores that container's memory for 20 minutes after it (`detect.TrimRestarted`).
  - **Cost:** a real leak that begins right after a restart is reported at least 20 minutes later. A restart that happens while the agent itself is down isn't seen.
- **A leak was dated 450 s before it began** (#22). The process had settled above its baseline, so no reading was "still normal" and the start fell back to the start of the window. **Fix:** in that case the start is the bend, where "flat, then a straight climb" fits best (`detect.bend`).
- **The engine blamed `flagd` for our own ClickHouse outage** (#23). Minutes whose spans weren't stored yet looked like minutes without traffic. **Fix:** a gate (`cmd/engine/complete.go`). Nothing is judged while the processor is over 1,000 records behind, a consumer group isn't stable, or the newest point is over 20 s old, nor for a minute after.
- **`flagd` really was sick** (#17, #18): pinned at the demo's 75 MB limit, which it had hit 3.7 million times. **Fix:** 160 MB in `deploy/otel-demo/compose.taproot.yaml`. This changes the watched system, not the engine.
- **A dip and a rebound looked like a leak** (#25, the only false alarm of the third run). The frontend's memory went 85 → 84 → 88.5 MB and stayed there: 5% up from the bottom of the dip, 3% above normal. **Fix:** a climb must also end well above the normal mean (`TrendMinShare`, the same share as its growth).
- **A heap that grew a step looked like a leak** (#32, the fourth run). `email` went from 54 to 57 MB, 7% above normal, and stayed flat for 25 minutes. **Fix:** `TrendMinShare` went from 5% to 10%, for both the growth and the end.

- **A sleeping Mac looked like every service losing its traffic** (#29, #30, #31, after the third run). While the Mac slept there were no spans, and an empty minute counts as 0 requests. **Fix:** a past minute counts only if the agent measured at least 45 of its 60 seconds (normally 55 to 60). `flagd` was named as the cause of five others: the walk was right about the graph and wrong about the world.

**The gate made the engine blind.** The run loop counted every failed check as new trouble, including the gate's own "waiting a minute". With a check every 30 s the wait never ended, and the engine judged nothing for almost two hours.

- The gate's unit test called the gate by itself, so it passed. `TestGateReopensInTheLoop` goes round the loop, and fails with the bug put back.
- A blind engine looks just like a healthy shop: no incidents. So the loop now warns every 5 minutes while it can't judge, and `email-control` fails if the engine was blind for more than 10% of it. Before, it would have passed.

**Results of the third run** (baseline #3, engine blind for 0 s outside the loss proof):

| Drill | Flag on (UTC) | Incident | Dated | Opened | Result |
|---|---|---|---|---|---|
| calm, 30 min | – | #25 frontend | – | – | **one false alarm**, fixed afterwards |
| ad | 21:51:27 | #26 ad, medium | −7 s | +17 s | PASS |
| kafka | 21:57:16 | #27 kafka, medium | +4 s | +28 s | PASS |
| email restarted, no leak, 20 min | – | none | – | – | PASS |
| email leak 100x | 22:30:30 | #28 email, medium | +10 s | +333 s | PASS |

- The −7 s is rounding: a level finding starts at the beginning of its 10-second bucket, here 21:51:20.
- Loss proof: 6 of 6 PASS. The engine was blind for 510 of its 688 s, on purpose, and opened no incident.

**After the last two fixes,** the stored data was replayed, one check every 30 s:

- 19:35 to 22:58 with the rules before and after the dip fix (407 checks): the only difference is that the three false frontend findings are gone.
- 19:35 to 23:34 with both fixes (479 checks, sleep included): every finding is one of the injected faults, flagged at the same checks as before.

**The fourth run** (UTC, 23:41 to 00:37), live with both of those fixes, was the calm window and the three faults:

| Drill | Flag on | Incident | Dated | Opened | Result |
|---|---|---|---|---|---|
| calm, 30 min | – | #32 email | – | – | **one false alarm** |
| ad | 00:11:08 | #33 ad, medium | −8 s | +29 s | PASS |
| kafka | 00:17:12 | #34 kafka, medium, explains fraud-detection | +18 s | +55 s | PASS |
| email leak 100x | 00:23:55 | #35 email, medium | −5 s | +480 s | PASS |

The alert checks A1 to A7 passed again (decision 0013).

**The 10% rule was checked by replay, not by another live run.** 865 checks, one every 30 s from 17:20 to 00:32, seven hours with every restart and three injected leaks:

| Rule | Memory findings that weren't the injected leak | Leaks first caught at |
|---|---|---|
| 5% | 3 (`fraud-detection` 17:49, `email` 18:32, `email` 23:54) | 18:50:05, 22:35:45, 00:31:35 |
| 10% | 0 | the same three times |

So the higher bar cost no time on these leaks. How straight the climb is decides when they're caught, not its size.

**Limits:**

- Both live calm windows had one false alarm each. The replay shows none are left in this day's data, not that there won't be new ones.
- A leak that stays under 10% of normal within 15 minutes isn't seen: about 5 MB in `email`, 50 MB in `kafka`.
- `email-control` watches for 20 minutes, exactly as long as memory is ignored after a restart, so it can't catch an alarm that comes later. #32 did.
- Each fault was injected only two or three times, and we chose the faults. The thresholds were tuned on false alarms from this same machine, so expect new ones on another system.
- Every incident here has medium confidence: each cause was the only sick component.
- While Taproot's own pipeline is down, the engine is silent. Nothing emails anyone about that; it's only in the engine's log.
