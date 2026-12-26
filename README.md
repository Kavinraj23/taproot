# Taproot

A mini observability system: discovers running services with no configuration, collects metrics and traces without losing data, and identifies the root cause of failures with evidence. See `docs/design.md`.

Status: **working proof of concept: M1–M6, M8 and M9 are done.** Break the demo shop with one of its own failure switches and Taproot opens an incident naming the component at fault, with the evidence: what turned abnormal, when, against what normal, the path from the cause to the symptoms, and the matching log lines. A minute later it sends an email with a link.

| Milestone | What works |
| --- | --- |
| M1 | One metric travels agent → Redpanda → processor → ClickHouse → Grafana |
| M2 | With no configuration, the agent finds the demo's Postgres, Valkey and Kafka and measures each every second |
| M3 | Kill any part of the pipeline for a minute: nothing lost, nothing stored twice |
| M4 | Traces from the demo, plus hand-instrumented Python workers that carry a trace across Kafka |
| M5 | A dependency graph learned from spans and connections, with nothing entered by hand |
| M6 | Root cause named from frozen baselines, the graph and timing |
| M8 | Logs linked to traces, as evidence in an incident |
| M9 | An email when a root cause is found, and another when it's over |
| M7 (bonus) | Several machines, one agent each, on cloud VMs (`docs/decisions/0011`) |

## Run

Needs Docker Desktop with at least 6 GB for its VM, Go, and Python 3.

- **macOS:** Docker's default (about 8 GB on a 24 GB Mac) is enough: the whole stack uses about 4 GB. More is set in Docker Desktop → Settings → Resources.
- **Windows (WSL2, 16 GB laptop):** cap the VM in `%UserProfile%\.wslconfig`, and run the scripts from Git Bash:

  ```
  [wsl2]
  memory=6GB
  autoMemoryReclaim=gradual
  ```

```
bash scripts/up.sh     # Taproot stack + the OTel demo (clones it to ../otel-demo at 3.1.0 if missing)
bash scripts/down.sh   # stop everything; data volumes are kept
make check             # or run scripts/check-{pipeline,grafana,demo,sensors,loss}.sh directly
make loss-proof        # M3 proof, ~17 min: kill each pipeline part, check nothing lost or doubled
make alert-proof       # M9 proof, ~20 min: a Kafka fault with the mail server down, check one email arrives
make engine-proof      # M6 proof, ~75 min: break the shop three ways, check the engine names each cause
bash scripts/check-sensors.sh --restart kafka   # also restart a demo container and time re-discovery
```

| What | Where |
| --- | --- |
| Taproot Grafana (admin/admin) | http://localhost:3001 → Dashboards → Taproot → Services (Postgres, Valkey, Kafka) and Host CPU |
| Alert test inbox | http://localhost:8025 |
| Demo shop | http://localhost:8080 |
| Demo feature flags (failure scenarios) | http://localhost:8080/feature/ |

The engine needs to know what normal looks like. On a fresh machine, leave the stack running calmly for about 40 minutes, then: `go run ./cmd/engine baseline -last 30m`.

The demo runs without its own observability stack (OpenSearch, Jaeger, Prometheus, Grafana) so that everything fits in memory. See `docs/decisions/0004-demo-without-observability-stack.md`.

On a 16 GB laptop, Windows itself is the tight side (about 0.5 GB free with the stack up), so close heavy apps such as browsers during demos. Measurements are in `docs/experiments/2026-11-04-memory-check.md`.

## Alerts by email

A minute after an incident opens, the engine emails the cause, the evidence and a link to the Incident dashboard, and again when it's over. Out of the box the mail goes to a test inbox on this machine: http://localhost:8025.

To get real email, create `deploy/.env` (git ignores it) and restart the engine with `docker compose -f deploy/docker-compose.yml up -d engine`. For Gmail, the password is an app password (Google Account → Security → 2-Step Verification → App passwords), not your own:

```
TAPROOT_SMTP_ADDR=smtp.gmail.com:587
TAPROOT_SMTP_USER=you@gmail.com
TAPROOT_SMTP_PASSWORD=your-app-password
TAPROOT_ALERT_FROM=you@gmail.com
TAPROOT_ALERT_TO=you@gmail.com
```

## Develop

```
make test   # Go and Python unit tests
make lint
TAPROOT_BROKERS=localhost:9092 go test -tags integration ./internal/sink/
TAPROOT_CLICKHOUSE_ADDR=localhost:9000 go test -tags integration ./internal/store/
# throwaway Postgres: docker run -d --name pg-it -e POSTGRES_PASSWORD=pw -p 55432:5432 postgres:18.4
TAPROOT_PG_TEST_ADDR=localhost:55432 go test -tags integration ./internal/sensor/
# throwaway Valkey: docker run -d --name vk-it -p 56379:6379 valkey/valkey:9.0.4-alpine
TAPROOT_VALKEY_TEST_ADDR=localhost:56379 go test -tags integration ./internal/sensor/
# Kafka sensor against Taproot's own Redpanda (stack running)
TAPROOT_KAFKA_TEST_ADDR=localhost:9092 go test -tags integration ./internal/sensor/
```
