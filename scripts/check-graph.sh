#!/usr/bin/env bash
# M5 proof (design section 8): "The graph shows checkout -> Kafka -> fraud detection and my
# worker, with no edges entered by hand." Needs the whole stack running (bash scripts/up.sh)
# for at least a few minutes, so orders have gone through. Exit code 0 means every check passed.
#
#   P1 the graph service is keeping the live graph current
#   P2 a blank graph built from the last 30 minutes of data alone has the proof arrows
#   P3 every arrow in the live graph (last 25 minutes) is also in the blank-sheet graph
#   P4 restarting the graph service loses no arrow and doubles none
#   P5 Grafana's graph panel shows checkout -> kafka -> fraud-detection
#
# See docs/decisions/0009-m5-dependency-graph.md ("Closing M5").
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/compat.sh

PG=deploy-postgres-1
GRAPH=deploy-graph-1
PROOF="m5_proof_$(date +%s)"
KEY="source || '|' || target || '|' || via || '|' || detail || '|' || origin"

failed=0
pass() { echo "PASS  $1"; }
fail() { echo "FAIL  $1: $2"; failed=1; }
q() { docker exec "$PG" psql -U taproot -d taproot -tA -c "$1"; }

cleanup() { q "DROP SCHEMA IF EXISTS $PROOF CASCADE" >/dev/null 2>&1; }
trap cleanup EXIT

# P1. The live graph moved in the last 2 minutes (the service ticks every 30s).
age=$(q "SELECT coalesce(extract(epoch FROM now() - max(last_seen))::int, -1) FROM edges")
if [ -n "$age" ] && [ "$age" -ge 0 ] && [ "$age" -lt 120 ]; then
  pass "P1 live graph updated ${age}s ago"
else
  fail "P1 live graph" "newest last_seen is '${age:-?}' seconds old (is the graph service running?)"
fi

# P2. A blank schema, filled by one pass over the last 30 minutes of spans and connections.
echo "      building a blank graph in schema $PROOF from the last 30 minutes..."
if ! TAPROOT_CLICKHOUSE_ADDR=localhost:9000 \
     TAPROOT_GRAPH_DB_URL=postgres://taproot:taproot@localhost:5433/taproot \
     go run ./cmd/graph -once -schema "$PROOF" -backfill 30m 2>&1 | sed 's/^/      /'; then
  fail "P2 blank-sheet build" "go run ./cmd/graph -once failed"
fi
proof_keys=$(q "SELECT $KEY FROM $PROOF.edges ORDER BY 1" 2>/dev/null)
echo "      blank sheet: $(echo "$proof_keys" | grep -c .) arrows"
for want in \
  "checkout|kafka|publish|orders|span" \
  "kafka|fraud-detection|consume|orders|span" \
  "kafka|order-auditor|consume|orders|span" \
  "order-auditor|kafka|publish|orders.audited|span" \
  "kafka|order-ledger|consume|orders.audited|span" \
  "fraud-detection|kafka|tcp|9092|connection"; do
  if echo "$proof_keys" | grep -qxF "$want"; then
    pass "P2 learned from data: $want"
  else
    fail "P2 learned from data" "$want missing from the blank-sheet graph"
  fi
done

# P3. Nothing in the live graph that the data doesn't show. 25 minutes, not 30, so arrows
# right at the edge of the blank sheet's window don't count against it.
live_recent=$(q "SELECT $KEY FROM edges WHERE last_seen >= now() - interval '25 minutes' ORDER BY 1")
extra=$(comm -23 <(echo "$live_recent" | grep . | sort) <(echo "$proof_keys" | grep . | sort))
if [ -z "$extra" ]; then
  pass "P3 all $(echo "$live_recent" | grep -c .) recent live arrows are in the blank-sheet graph"
else
  fail "P3 live arrows the data doesn't show" "$(echo "$extra" | tr '\n' ' ')"
fi

# P4. Restart the service: no arrow lost, none doubled.
before=$(q "SELECT $KEY FROM edges ORDER BY 1")
restart_at=$(q "SELECT extract(epoch FROM now())::bigint")
docker restart "$GRAPH" >/dev/null
for _ in $(seq 60); do # until it has written spans that started after the restart (max ~3 min)
  moved=$(q "SELECT max(last_seen) > to_timestamp($restart_at) FROM edges")
  [ "$moved" = "t" ] && break
  sleep 3
done
if [ "$moved" != "t" ]; then
  fail "P4 restart" "the graph didn't move within 3 minutes of restarting $GRAPH"
else
  after=$(q "SELECT $KEY FROM edges ORDER BY 1")
  lost=$(comm -23 <(echo "$before" | grep . | sort) <(echo "$after" | grep . | sort))
  doubled=$(q "SELECT count(*) - count(DISTINCT ($KEY)) FROM edges")
  if [ -n "$lost" ]; then fail "P4 restart" "arrows lost: $(echo "$lost" | tr '\n' ' ')"
  elif [ "$doubled" != "0" ]; then fail "P4 restart" "$doubled doubled arrows"
  else pass "P4 restart kept all $(echo "$before" | grep -c .) arrows, none doubled ($(echo "$after" | grep -c .) now)"; fi
fi

# P5. Through Grafana, the way someone looking at the dashboard sees it.
python scripts/grafana_queries.py graph | sed 's/^PASS  6/PASS  P5/; s/^FAIL  6/FAIL  P5/' || failed=1

exit $failed
