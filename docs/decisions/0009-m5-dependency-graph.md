# 0009: Dependency graph (M5): edges learned from spans and connections, kept in Postgres

## Task 1: edges from spans (2026-11-30)

- **Decision:**
  - **A builder service reads ClickHouse on a timer** (`cmd/graph`, `graph.Builder`). Every 30s it reads the edges seen in spans from 2 minutes before the end of its last good read up to now, and upserts them into Postgres. Its first read looks back 1 hour. A failed tick doesn't move the start, so the next good one covers the gap.
  - **Three rules** (`store.SpanEdges`, one ClickHouse query each):
    - *call:* a span whose parent is in another service (parent's service → child's service). Parents may start up to 1 minute before the window (`ParentLookback`). Consumer spans are left out.
    - *publish / consume:* producer and consumer spans with `messaging.system` give `service → kafka` and `kafka → service`, with the topic (`messaging.destination.name`) as the edge's detail.
    - *db:* client spans with `db.system.name` (or the older `db.system`) and `server.address` give `service → server.address`. `redis`/`valkey`/`memcached` make the target a cache. Any other system makes it a database.
  - **Postgres schema** (`internal/graph`): `nodes(name, kind, first_seen, last_seen)` and `edges(source, target, via, detail, origin, first_seen, last_seen)`, keyed on `(source, target, via, detail, origin)`. The upsert keeps the earliest first_seen and the latest last_seen. A node's kind only moves away from `service`. No counts or latency: those stay in ClickHouse.
  - Nothing is deleted. Readers filter on `last_seen`.
- **Why:**
  - *A timer over ClickHouse, not a step in the processor:* a child and its parent often arrive in different processor batches. ClickHouse has both, and one join pairs them. The processor stays a mover.
  - *Idempotent upsert:* overlapping reads, restarts and late spans all write edges that already exist, and that only widens a seen range. This is design section 5's "data arriving twice" rule for the graph. Postgres down freezes the graph, it doesn't lose it ("Postgres down → retry, engine keeps the last graph").
  - *Kafka as one node, the topic as detail:* the demo's Kafka consumers start a new trace (0008, task 3 Limits), so the parent rule can't link checkout to fraud-detection. The shared `kafka` node can. One node per broker, not per topic, because the Kafka overload scenario is the broker failing for every topic, and it is the node M6's walk has to find as the shared dependency. It is named `kafka`, like the demo's Kafka container that discovery finds.
  - *Consumers aren't calls:* Taproot's own workers make their consumer span a child of the producer (0008, task 6). Counting that as a call would show them bypassing Kafka, while the demo's consumers wouldn't.
  - *Databases named by `server.address`:* `astronomy-db` and `valkey-cart` are the compose service names discovery records, so M6 can match these nodes to sensor metrics.
- **Limits:**
  - The demo's messaging spans carry no broker address, so two separate Kafka clusters would show as one `kafka` node. Fine for one demo.
  - A call whose parent started more than a minute before the window is missed for that tick. Long requests are rare in the demo, and the 2-minute overlap usually catches them in the next read anyway.
  - Components without spans (no instrumentation) don't appear yet. Task 2 adds edges from `/proc` connections.
- **Proof (task 1):** `go test ./internal/graph/` (builder windows and retries) plus the integration tests (`-tags integration`: G1–G7 Postgres upserts, S1–S7 span rules). Live: after the first tick, `edges` held 35 rows, including `checkout → kafka (orders)`, `kafka → fraud-detection / accounting / order-auditor (orders)`, `order-auditor → kafka (orders.audited) → order-ledger`, `cart → valkey-cart` (cache) and `accounting / product-catalog → astronomy-db` (database). Restarting the service left 35 rows. Only last_seen moved.
- **Replaces:** nothing. Adds detail to design.md section 5 (Relationships, Storage).

## Task 2: edges from open connections (2026-11-30)

- **Decision:**
  - **The agent pairs both ends of every open TCP connection inside the Docker VM** (`discovery.Connections`). Every 15s (`TAPROOT_CONNECTION_INTERVAL`) it reads `net/tcp` and `net/tcp6` once per network namespace. An ESTABLISHED row whose local port is one its namespace listens on is a server end, and any other row is a client end. A client (local C, remote S) pairs with the server row (local S, remote C). Addresses are decoded and v4-mapped IPv6 is written as IPv4, so a tcp4 client matches a server on `::`.
  - **Sent as metric points** (`discovery.ConnectionPoints`): `tcp_connections{host, source, target, port, target_kind}` = the number of open connections at scan time. They go through the agent's disk spool, Redpanda, processor dedup and the `metrics` table, like every other point.
  - **Naming:** each end is named by its container's compose service, or the container name without one. An end without a container Docker lists is skipped. `target_kind` comes from what the server's namespace runs (discovery's `Identify` rules): Postgres is a database, Valkey a cache, Kafka a queue, anything else a service.
  - **Left out:** self-connections; either end in Taproot's own compose project (`OwnProject`); and either end running an OpenTelemetry collector (`otelcol*`).
  - **In the graph** (`store.ConnectionEdges`, read by `cmd/graph` next to `SpanEdges`): `source → target`, `via tcp`, `detail` = port, `origin connection`. An arrow both sources see is kept twice, once per origin.
- **Why:**
  - *Both ends from `/proc`, no Docker IPs:* matching the 4-tuple proves the two sockets are one connection, and the listening side tells direction without guessing from port numbers.
  - *Metric points, not a new topic:* M3's lossless path already handles buffering, replays and dedup for points, and the counts are useful history for M6. No new schema.
  - *Collector left out:* telemetry flows out of the shop. Counting it would make `otel-collector` a dependency of every service, and the root-cause walk could blame it for any incident.
  - *Kept per origin:* when spans and connections agree on an arrow, M6 can treat that as more confidence. Collapsing them would hide that.
- **Limits:**
  - A snapshot every 15s misses connections that open and close in between (short HTTP calls). That's why spans stay the primary source.
  - Only connections between containers on this machine. A server outside the VM has no mirrored row (M7 multi-machine will need the other host's agent).
  - **Direction note for M6:** span publish/consume edges follow the data (`kafka → fraud-detection`), while the connection edge follows who dials whom (`fraud-detection → kafka`). Both say fraud-detection depends on kafka. The root-cause walk must read "depends on" from `via`, not from arrow direction alone (consume means the target depends on the source).
- **Proof (task 2):** unit tests C1–C7 (parsing, pairing, v4-mapped, one read per namespace) and P1–P6 (naming, drop rules, kinds), plus integration test E1/E2 (`ConnectionEdges`). Live: the first scan sent 35 points with no collector and no Taproot containers. Postgres then held 35 connection edges next to 35 span edges. 7 exist only as connections: `accounting / fraud-detection / order-ledger → kafka :9092` and `checkout / email / product-catalog / shipping → flagd :8013`.

## Task 3: the graph and one trace in Grafana (2026-12-01)

- **Decision:**
  - **Grafana 13.3.1 with `grafana-clickhouse-datasource` 4.23.5**, replacing 0003's pin (11.4.0 / 4.14.0). Every plugin release from 4.15 needs Grafana 11.6 or later. 11.6 itself has had no release since 2026-06-23. 13.3.1 is the newest release at least two weeks old.
  - **Memory: `mem_limit` 256m → 512m, plus `GOMEMLIMIT=400MiB`.** At 256m, 13.3.1 thrashed: 90% of the cap, 1584% CPU, 139 GB of disk reads, over 5 minutes to become healthy. With 768m and no Go limit it simply grew to 622 MB. With 512m + `GOMEMLIMIT` it stays at 420–460 MB across repeated check runs, healthy in 15s. `GOMEMLIMIT` tells Go's garbage collector the budget, which it otherwise doesn't know inside a container. The Docker VM had about 2.4 GB available before the change.
  - **Postgres data source** (`taproot-postgres`, core `grafana-postgresql-datasource`) for the graph tables. Grafana now waits for Postgres to be healthy.
  - **Dashboard "Dependency graph"** (`graph.json`): a node graph from two Postgres queries plus a table.
    - *nodes:* `id`, `title`, `subtitle` = kind, `mainstat` = which sources saw it, and `arc__*` fields coloured by kind.
    - *edges:* `id`, `source`, `target`, `mainstat` = how, `secondarystat` = seen by.
    - Both cover arrows seen in the dashboard's time range, collapsed to one per pair.
  - **Dashboard "Trace"** (`trace.json`): the plugin's trace format (`format: 3`, `queryType: traces`, SQL mode). Columns are aliased to Grafana's trace contract: `traceID, spanID, parentSpanID, serviceName, operationName, startTime` (ms), `duration` (ms), `tags` and `serviceTags` as key/value lists, `kind`, `statusCode`. The aliases were read from the plugin's own trace builder. The query bounds `start` with `spans_trace_index`'s min/max first, the same two reads as `store.Trace`. A `trace_id` query variable lists the 20 newest settled checkout traces (custom IDs allowed), and a table of recent checkout traces links each ID back into the dashboard.
  - **`check-grafana.sh` grew into the test suite for this task.** The query-heavy parts moved to `scripts/grafana_queries.py`:
    - each panel target goes to its own data source, and query variables are resolved first;
    - Grafana and plugin versions are pinned, and both data sources must be healthy;
    - check 6: the graph shows `checkout → kafka` and `kafka → fraud-detection`;
    - check 7: the trace frame has the trace view's fields and as many spans as ClickHouse stores for that trace.
- **Why:**
  - *Not 12.4.15 (the planned fallback):* it idles at about 330 MB, so it wouldn't fit 256m either. Going back after 13.3.1 has migrated `grafana-data` breaks every dashboard API call (HTTP 500), so a downgrade means wiping the volume. No reason to.
  - *SQL trace mode, not the builder:* the builder expects OTel-exporter column names (`TraceId`, `Timestamp`, ...). Aliasing in SQL keeps Taproot's own schema and lets the query use the trace index.
  - *Arrows drawn as stored:* the dashboard's description repeats the direction note from task 2 (publish/consume follow the data, tcp follows the dial). It doesn't hide either.
- **Limits:**
  - No image renderer is installed (`/render` → 500), so the checks prove the data each panel gets, not the pixels. The node graph and the trace waterfall were not inspected by eye in this task.
  - First start after the upgrade migrates Grafana's database, and that's one-way (see above).
- **Proof (task 3):** `bash scripts/check-grafana.sh` → 41 PASS, including the old Host CPU, Services and RED dashboards after the upgrade. Check 6 passed: `checkout → kafka`, `kafka → fraud-detection`. Check 7 passed: trace `973fc253…` with 48 spans shown and 48 stored.

## Task 4 and closing M5 (2026-12-01)

- **Decision:**
  - **`scripts/check-graph.sh` (`make graph-proof`, also in `make check`)** proves M5's line from design section 8, "the graph shows checkout → Kafka → fraud detection and my worker, with no edges entered by hand". Its strongest check rebuilds the graph from nothing: `cmd/graph -once -schema <temp> -backfill 30m` fills a blank Postgres schema in one pass over the last 30 minutes of spans and connections, and the script compares that with the live graph. The temporary schema is always dropped.
  - **`cmd/graph` flags** for that: `-once` (one tick, then exit), `-schema` (graph tables in another schema), `-backfill` (the first read's look-back). Without flags the service behaves as before.
- **Why the blank sheet:** "not entered by hand" can't be shown by looking at the live table. Every row looks the same however it got there. A graph built only from data, matching the live one, shows the live one holds nothing the data doesn't.
- **Checked on 2026-12-01**, a few minutes after `up.sh`:

  | Check | Result |
  |---|---|
  | P1 builder alive | live graph updated 13 s before |
  | P2 learned from data alone | the blank sheet got 72 arrows, including `checkout → kafka (publish orders)`, `kafka → fraud-detection`, `kafka → order-auditor`, `order-auditor → kafka (orders.audited)`, `kafka → order-ledger`, and the connection `fraud-detection → kafka :9092` |
  | P3 nothing the data doesn't show | all 72 live arrows from the last 25 minutes are on the blank sheet |
  | P4 restart | 72 arrows before and after restarting `graph`, none lost, none doubled |
  | P5 seen in Grafana | the graph panel's query returns `checkout → kafka` and `kafka → fraud-detection` |

  A blank sheet built from a zero-length window holds 0 arrows, so P2 and P3 can fail. Also green the same day: `go test ./...`, `check-grafana.sh` (41 PASS), and `check-loss.sh -window 5m` (0 missing, 0 duplicate points and spans).
- **M5 in four tasks:** (1) arrows from spans: calls, Kafka through one `kafka` node, databases by `server.address`; (2) arrows from open TCP connections, paired from both ends in `/proc` and sent as `tcp_connections` points; (3) Grafana 13.3.1 with a node graph and a trace view; (4) this proof.
- **Handed to M6:**
  - **Direction:** publish/consume arrows follow the data and tcp arrows follow the dial (task 2). The root-cause walk must read "depends on" from `via`.
  - **Agreement as confidence:** an arrow seen by both spans and connections is stored once per origin, so the walk can weigh it.
  - **Snapshot limit:** short-lived connections can be missed. Spans stay primary.
- **Not done:**
  - The Grafana panels have only been checked through their data, not looked at (no image renderer).
  - The explain-back of M5's delegated pieces, and the M3/M4 one the user postponed on 2026-11-30, are owed before merging (design section 9: "I explain it back before merging").
