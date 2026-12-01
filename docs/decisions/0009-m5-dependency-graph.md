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
