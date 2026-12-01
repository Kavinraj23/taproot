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
