#!/usr/bin/env bash
# M6 proof (design section 8): "All 3 injected failures (ad service CPU, Kafka overload, memory
# leak) identified correctly." Breaks the demo shop one way at a time with its flagd flags and
# checks that the running engine, by itself, opens an incident naming the right cause. Times
# how long that takes, and opens the Incident dashboard on it (check 8).
#
#   bash scripts/check-engine.sh                      all drills: ad, kafka, email-control, email (~75 min)
#   bash scripts/check-engine.sh --scenario ad        one drill (repeatable)
#
# email-control injects nothing: it restarts email and watches 20 minutes, and passes if no
# incident blames email (a fresh process's memory climbs by itself; that mustn't look like a
# leak). The email drill then starts only once email's memory has settled.
#
# Needs the whole stack up for 10+ minutes, the engine service running and a baseline. The flag
# file is put back on any exit, Ctrl-C included. The verdict rule is in scripts/engine_proof.py.
# Exit code 0 means every drill passed. See docs/decisions/0010 ("Task 7 and closing M6").
#
#   DEMO_DIR (default ../otel-demo)
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/compat.sh

DEMO_DIR="${DEMO_DIR:-../otel-demo}"
FLAGFILE=src/flagd/demo.flagd.json
PG=deploy-postgres-1
ENGINE=deploy-engine-1
export DEMO_DIR

failed=0
pass() { echo "PASS  $1"; }
fail() { echo "FAIL  $1: $2"; failed=1; }
note() { echo "      $1"; }
q() { docker exec "$PG" psql -U taproot -d taproot -tA -c "$1"; }
now() { date -u +%s; }
hms() { epoch_fmt "$1" %H:%M:%S; }

restore() { git -C "$DEMO_DIR" checkout -- "$FLAGFILE" 2>/dev/null; }
trap 'restore; echo "      flags restored"' EXIT
trap 'exit 130' INT TERM

# Waits up to $1 seconds for no open incident; returns 1 (listing them) if some stay open.
wait_calm() {
  local until=$(( $(now) + $1 )) open
  while :; do
    open=$(q "SELECT '#' || id || ' ' || cause || ' since ' || to_char(started_at, 'HH24:MI:SS') FROM incidents WHERE ended_at IS NULL ORDER BY id")
    [ -z "$open" ] && return 0
    [ "$(now)" -ge "$until" ] && { echo "$open" | sed 's/^/      still open: /'; return 1; }
    sleep 15
  done
}

scenarios=()
while [ $# -gt 0 ]; do
  case "$1" in
    --scenario) scenarios+=("$2"); shift 2 ;;
    --all) shift ;;
    *) echo "usage: $0 [--all | --scenario ad|kafka|email-control|email ...]" >&2; exit 2 ;;
  esac
done
[ ${#scenarios[@]} -eq 0 ] && scenarios=(ad kafka email-control email)

# drill name -> "flag variant cause deadline-seconds"; flag "-" injects nothing (a control).
# A case, not an associative array: macOS ships bash 3.2.
drill() {
  case "$1" in
    ad) echo "adHighCpu on ad 300" ;;
    kafka) echo "kafkaQueueProblems on kafka 360" ;;
    email-control) echo "- - email 1200" ;;
    email) echo "emailMemoryLeak 100x email 1500" ;;
  esac
}
for s in "${scenarios[@]}"; do
  [ -n "$(drill "$s")" ] || { echo "unknown scenario '$s' (ad, kafka, email-control, email)" >&2; exit 2; }
done

# Preconditions: change nothing if any fails.
if [ -n "$(git -C "$DEMO_DIR" status --porcelain -- "$FLAGFILE")" ]; then
  trap - EXIT  # someone else's edit: don't overwrite it
  fail "precondition" "$DEMO_DIR/$FLAGFILE has local changes; restore it first"
  exit 1
fi
running=$(docker inspect -f '{{.State.Running}}' "$ENGINE" 2>/dev/null)
[ "$running" = "true" ] || { fail "precondition" "$ENGINE isn't running (docker compose up -d engine in deploy/)"; exit 1; }
up=$(docker inspect -f '{{.State.StartedAt}}' "$ENGINE")
[ "$(( $(now) - $(iso_epoch "$up") ))" -ge 60 ] || { echo "      engine just started; waiting a minute"; sleep 60; }
[ -n "$(q "SELECT id FROM baseline_sets WHERE active")" ] || { fail "precondition" "no active baseline (go run ./cmd/engine baseline ...)"; exit 1; }
if ! wait_calm 600; then
  fail "precondition" "incidents are open before the first drill"
  exit 1
fi
pass "preconditions: flags clean, engine running, baseline #$(q "SELECT id FROM baseline_sets WHERE active"), no open incident"

summary=()
for s in "${scenarios[@]}"; do
  read -r flag variant cause deadline <<<"$(drill "$s")"
  echo "== $s: $flag=$variant, expect $cause, deadline ${deadline}s"
  if [ "$flag" = "-" ]; then
    # Control: a fresh email (its memory climbs back by itself), no flag, watched for the deadline.
    docker restart email >/dev/null
    on=$(now)
    note "email restarted at $(hms "$on"), no flag; watching $((deadline / 60)) minutes"
    sleep "$deadline"
    verdict=$(python scripts/engine_proof.py quiet "$cause" "$on")
    ok=$(echo "$verdict" | python -c "import sys,json; print(json.load(sys.stdin)['ok'])")
    line=$(echo "$verdict" | python -c "
import sys, json
v = json.load(sys.stdin)
print('no incident blamed $cause in %d minutes after a restart' % ($deadline // 60) if v['ok'] else 'not a clean quiet spell')
for p in v['problems']: print('PROBLEM ' + p)
for n in v['notes']: print('NOTE ' + n)")
    head=$(echo "$line" | head -1)
    echo "$line" | tail -n +2 | sed 's/^/      /'
    if [ "$ok" = "True" ]; then pass "$s: $head"; else fail "$s" "$head"; fi
    summary+=("$(printf '%-13s start %s  %s  %s' "$s" "$(hms "$on")" "$([ "$ok" = True ] && echo PASS || echo FAIL)" "$head")")
    note "waiting for calm (up to 15 minutes)..."
    wait_calm 900 || { fail "$s" "incidents still open 15 minutes later"; break; }
    continue
  fi
  if [ "$s" = email ]; then
    # A leak must be told apart from a restart's own climb: start only once memory is flat.
    note "waiting for email's memory to settle (flat for 5 minutes, up to 25)..."
    until=$(( $(now) + 1500 ))
    until python scripts/engine_proof.py settled email | sed 's/^/      /'; [ "${PIPESTATUS[0]}" -eq 0 ]; do
      [ "$(now)" -ge "$until" ] && break
      sleep 60
    done
    if [ "$(now)" -ge "$until" ]; then fail "$s" "email's memory never settled"; continue; fi
  fi

  python scripts/engine_proof.py flag "$flag" "$variant" || { fail "$s" "couldn't set the flag"; continue; }
  on=$(now)
  note "flag on at $(hms "$on")"
  verdict=""
  while [ "$(now)" -lt $(( on + deadline )) ]; do
    sleep 15
    if v=$(python scripts/engine_proof.py judge "$cause" "$on"); then verdict=$v; break; fi
    verdict=$v
  done
  restore
  off=$(now)
  note "flag off at $(hms "$off")"
  # Judge once more after the flag is off, so incidents opened in the last poll count too.
  v=$(python scripts/engine_proof.py judge "$cause" "$on") ; verdict=$v
  if [ "$s" = kafka ]; then
    # The demo's accounting consumer (.NET, librdkafka) can stay stuck after the flood, waiting
    # for the group coordinator forever (decision 0010, tasks 5 and 7). That's a demo fault, not
    # the drill's: restart it only when its log says so, and say so.
    sleep 60
    if docker logs --since 60s accounting 2>&1 | grep -q "Waiting for coordinator"; then
      docker restart accounting >/dev/null && note "accounting was stuck (\"Waiting for coordinator\"): restarted"
    fi
  fi

  ok=$(echo "$verdict" | python -c "import sys,json; print(json.load(sys.stdin)['ok'])")
  line=$(echo "$verdict" | python -c "
import sys, json
v = json.load(sys.stdin)
if v['incident'] is None:
    print('no incident for $cause')
else:
    print('incident #%d %s, %s, sick %ss after the flag, opened %ss after%s' % (v['incident'], '$cause', v['confidence'],
          v['sick_after_s'], v['opened_after_s'], ', explains ' + ', '.join(v['explains']) if v['explains'] else ''))
for p in v['problems']: print('PROBLEM ' + p)
for n in v['notes']: print('NOTE ' + n)")
  head=$(echo "$line" | head -1)
  echo "$line" | tail -n +2 | sed 's/^/      /'
  if [ "$ok" = "True" ]; then pass "$s: $head"; else fail "$s" "$head"; fi
  summary+=("$(printf '%-13s flag  %s  %s  %s' "$s" "$(hms "$on")" "$([ "$ok" = True ] && echo PASS || echo FAIL)" "$head")")

  id=$(echo "$verdict" | python -c "import sys,json; print(json.load(sys.stdin)['incident'] or '')")
  if [ -n "$id" ]; then
    python scripts/grafana_queries.py incident "$id" | sed 's/^/      /'
    [ "${PIPESTATUS[0]}" -eq 0 ] || fail "$s" "check 8 on incident #$id failed"
  fi

  [ "$s" = email ] && docker restart email >/dev/null && note "email restarted to give back the leaked memory"
  note "waiting for calm (up to 15 minutes)..."
  if ! wait_calm 900; then
    fail "$s" "incidents still open 15 minutes after the flag went off"
    break
  fi
  note "calm at $(hms "$(now)")"
  # Judge again: incidents can open after the first verdict, while the shop recovers (the
  # shared VM slows unrelated services, a consumer stays stuck). A symptom blamed then fails too.
  late=$(python scripts/engine_proof.py judge "$cause" "$on")
  echo "$late" | python -c "
import sys, json
v = json.load(sys.stdin)
for p in v['problems']: print('      after calm, PROBLEM ' + p)
for n in v['notes']: print('      after calm, NOTE ' + n)"
  [ "$(echo "$late" | python -c "import sys,json; print(json.load(sys.stdin)['ok'])")" = True ] || fail "$s" "a problem appeared after the flag went off"
done

echo "== summary"
for l in ${summary[@]+"${summary[@]}"}; do echo "      $l"; done
exit $failed
