#!/usr/bin/env bash
# M9 proof (design section 8): "Flip the Kafka flag, get a message naming Kafka with a link to
# the evidence." Runs the Kafka drill (scripts/check-engine.sh), with the mail server down when
# the incident opens and the engine restarted before it's back, then checks the test inbox.
# Exit code 0 means every check passed. About 20 minutes; needs what check-engine.sh needs.
#
#   bash scripts/check-alerts.sh          the drill, then the checks
#   bash scripts/check-alerts.sh --last   only check the newest closed kafka incident's messages
#
# Uses the mailpit container, so TAPROOT_SMTP_ADDR must be left at its default.
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/compat.sh

PG=deploy-postgres-1
MAIL=deploy-mailpit-1
ENGINE=deploy-engine-1
failed=0
pass() { echo "PASS  $1"; }
fail() { echo "FAIL  $1: $2"; failed=1; }
q() { docker exec "$PG" psql -U taproot -d taproot -tA -c "$1"; }

if [ "${1:-}" != "--last" ]; then
  before=$(q "SELECT coalesce(max(id), 0) FROM incidents")
  docker stop "$MAIL" >/dev/null
  trap 'docker start "$MAIL" >/dev/null' EXIT
  echo "      mail server stopped; starting the Kafka drill"
  bash scripts/check-engine.sh --scenario kafka &
  drill=$!
  # Once the incident is open and its message is overdue, restart the engine, then mail.
  id=""
  while kill -0 "$drill" 2>/dev/null; do
    id=$(q "SELECT id FROM incidents WHERE id > $before AND cause = 'kafka' AND created_at < now() - interval '75 seconds' ORDER BY id LIMIT 1")
    [ -n "$id" ] && break
    sleep 5
  done
  if [ -n "$id" ]; then
    n=$(q "SELECT count(*) FROM alerts_sent WHERE incident_id = $id")
    [ "$n" = 0 ] && pass "A1 mail server down: incident #$id's message is waiting, not marked sent" || fail "A1" "$n marked sent with the mail server down"
    docker restart "$ENGINE" >/dev/null
    docker start "$MAIL" >/dev/null
    echo "      engine restarted, mail server back"
  fi
  wait "$drill" && pass "A2 the Kafka drill passed" || fail "A2 the Kafka drill" "see above"
fi

id=$(q "SELECT id FROM incidents WHERE cause = 'kafka' AND ended_at IS NOT NULL ORDER BY id DESC LIMIT 1")
if [ -z "$id" ]; then fail "A3" "no closed kafka incident"; exit 1; fi
sleep 25 # the resolved message goes out within a round or two
python - "$id" <<'PY' || failed=1
import json, re, sys, urllib.request
iid = sys.argv[1]
get = lambda p: json.load(urllib.request.urlopen("http://localhost:8025/api/v1/" + p, timeout=10))
mine = [m for m in get("messages?limit=200")["messages"] if "incident #%s)" % iid in m["Subject"]]
opened = [m for m in mine if "Root cause: kafka" in m["Subject"]]
resolved = [m for m in mine if "Resolved: kafka" in m["Subject"]]
ok = True
def check(cond, name, detail=""):
    global ok
    print(("PASS  " if cond else "FAIL  ") + name + ("" if cond else ": " + detail)); ok = ok and cond
check(len(opened) == 1, "A3 exactly one message names kafka (incident #%s)" % iid, "%d messages" % len(opened))
check(len(resolved) == 1, "A4 exactly one message says it recovered", "%d messages" % len(resolved))
if opened:
    m = get("message/" + opened[0]["ID"])
    print("      subject: " + m["Subject"])
    text = m["Text"]
    check("consumer_lag" in text or "messages_in" in text, "A5 it shows the evidence", text[:400])
    link = re.search(r"http\S+/d/taproot-incident\?\S+", text)
    check(bool(link) and "var-incident=%s" % iid in link.group(0), "A6 it links to this incident", text[-200:])
    if link:
        import base64
        r = urllib.request.Request(link.group(0), headers={"Authorization": "Basic " + base64.b64encode(b"admin:admin").decode()})
        check(urllib.request.urlopen(r, timeout=15).status == 200, "A7 the link opens")
sys.exit(0 if ok else 1)
PY
exit $failed
