#!/usr/bin/env bash
# Live checks for Taproot's Grafana setup. Exit code 0 means every check passed.
# Checks 4, 6, 7 and 8 need the pipeline (agent, processor, graph) running so recent data exists.
# The query-heavy checks live in scripts/grafana_queries.py.
#
#   GRAFANA_URL  (default http://localhost:3001)
#   GRAFANA_AUTH (default admin:admin)
set -uo pipefail
cd "$(dirname "$0")"
. ./compat.sh

URL="${GRAFANA_URL:-http://localhost:3001}"
AUTH="${GRAFANA_AUTH:-admin:admin}"
GRAFANA_VERSION=13.3.1
PLUGIN=grafana-clickhouse-datasource
PLUGIN_VERSION=4.23.5

failed=0
pass() { echo "PASS  $1"; }
fail() { echo "FAIL  $1: $2"; failed=1; }
# Retries an empty response (a blip while a freshly started stack is busy); errors still come through.
get() {
  local r
  for _ in 1 2 3; do
    r=$(curl -s -m 10 -u "$AUTH" "$URL$1")
    [ -n "$r" ] && break
    sleep 1
  done
  echo "$r"
}
# json EXPR: evaluate a Python expression over the JSON on stdin (bound to d).
json() { python -c "import sys, json; d = json.load(sys.stdin); print($1)" 2>/dev/null; }

# 1. Grafana and the plugin at the pinned versions (docs/decisions/0009, task 3).
v=$(get "/api/health" | json "d['version']")
[ "$v" = "$GRAFANA_VERSION" ] && pass "1 grafana $v" || fail "1 grafana" "version '${v:-missing}', want $GRAFANA_VERSION"
v=$(get "/api/plugins/$PLUGIN/settings" | json "d['info']['version']")
[ "$v" = "$PLUGIN_VERSION" ] && pass "1 plugin $PLUGIN $v" || fail "1 plugin" "version '${v:-missing}', want $PLUGIN_VERSION"

# 2. Each data source can reach and log in to its database.
for ds in taproot-clickhouse taproot-postgres; do
  s=$(get "/api/datasources/uid/$ds/health" | json "d.get('status')")
  [ "$s" = "OK" ] && pass "2 $ds health" || fail "2 $ds health" "status '${s:-missing}'"
done

# 3-5 for each dashboard: "uid|title".
for d in "taproot-host-cpu|Host CPU" "taproot-services|Services" "taproot-red|Service RED" \
         "taproot-graph|Dependency graph" "taproot-trace|Trace" "taproot-incident|Incident"; do
  uid=${d%%|*}; title=${d#*|}

  # 3. Dashboard provisioned into the Taproot folder.
  meta=$(get "/api/dashboards/uid/$uid" | json "'%s|%s' % (d['meta']['folderTitle'], d['meta']['provisioned'])")
  [ "$meta" = "Taproot|True" ] && pass "3 $title provisioned in Taproot" || fail "3 $title" "folder|provisioned = '${meta:-missing}'"

  # 4. Every panel query returns rows for the last 5 minutes (catches misspelt names and
  #    queries an upgrade broke), each through its own data source, variables resolved.
  #    The Incident dashboard's panels need an incident's time range instead: check 8.
  [ "$uid" = taproot-incident ] || python grafana_queries.py panels "$uid" || failed=1

  # 5. Exactly one of each dashboard, so restarts don't duplicate provisioned objects.
  n=$(get "/api/search?query=$(echo "$title" | sed 's/ /%20/g')&type=dash-db" | json "sum(1 for x in d if x['title'] == '$title')")
  [ "$n" = "1" ] && pass "5 one $title dashboard" || fail "5 $title duplicates" "$n dashboards"
done

# 5. One data source of each kind.
for t in "$PLUGIN" grafana-postgresql-datasource; do
  nds=$(get "/api/datasources" | json "sum(1 for x in d if x['type'] == '$t')")
  [ "$nds" = "1" ] && pass "5 one $t data source" || fail "5 $t duplicates" "$nds data sources"
done

# 6. M5's proof line, through Grafana: the graph shows checkout -> kafka -> fraud-detection.
python grafana_queries.py graph || failed=1

# 7. The trace view gets the whole trace, with the fields Grafana's trace panel needs.
python grafana_queries.py trace || failed=1

# 8. M6's incident view: the newest incident's summary, path, timeline, charts against normal,
#    example trace and list entry all match its record (docs/decisions/0010, task 6).
python grafana_queries.py incident || failed=1

exit $failed
