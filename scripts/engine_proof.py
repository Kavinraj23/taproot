"""Helpers for scripts/check-engine.sh, M6's proof (docs/decisions/0010, task 7).

    python scripts/engine_proof.py flag <name> <variant>        set a demo flag's defaultVariant
    python scripts/engine_proof.py judge <cause> <flag-on-epoch> judge the incidents opened since
    python scripts/engine_proof.py quiet <component> <since-epoch> a control: nothing may blame it
    python scripts/engine_proof.py blind <since-epoch>           seconds the engine judged nothing since
    python scripts/engine_proof.py settled <container>           exit 0 if its memory is flat (5 min)

The verdict rule, for one drill (flag) that should be blamed on <cause>:
  - PASS when an incident names <cause>; the earliest one is judged.
  - FAIL when none does ("not named"), or when another incident names as its cause a component
    the expected incident explains ("blamed a symptom": the reader slowed by Kafka, say).
  - Any other incident is listed as a NOTE: something else went abnormal, off the expected path.
    The shared VM isn't in the graph, so a heavy drill can slow unrelated services (task 4).
A control drill injects nothing (email restarted, no flag): it passes when no incident blames
<component> (a restart's own memory climb must not look like a leak) and the engine was judging
for at least 90% of the time: an engine that judges nothing raises no false alarms either.

    DEMO_DIR (default ../otel-demo, from the repo root)   PG (default deploy-postgres-1)
"""

import datetime
import json
import os
import subprocess
import sys
import time

FLAGS = os.path.join(os.environ.get("DEMO_DIR", os.path.join(os.path.dirname(__file__), "..", "..", "otel-demo")),
                     "src", "flagd", "demo.flagd.json")
PG = os.environ.get("PG", "deploy-postgres-1")
ENGINE = os.environ.get("ENGINE", "deploy-engine-1")
MAX_BLIND = 0.1  # share of a control drill the engine may spend not judging


def verdict(expected, flag_on, incidents):
    """incidents: dicts with id, cause, created_at and started_at (epoch seconds), confidence and
    explains (component names), opened since the flag went on."""
    mine = sorted((i for i in incidents if i["cause"] == expected), key=lambda i: i["created_at"])
    v = {"ok": False, "incident": None, "opened_after_s": None, "sick_after_s": None, "confidence": None,
         "explains": [], "problems": [], "notes": []}
    if not mine:
        v["problems"].append("%s not named: incidents since the flag blame %s" %
                             (expected, ", ".join(sorted({i["cause"] for i in incidents})) or "nothing"))
    else:
        first = mine[0]
        v.update(incident=first["id"], opened_after_s=round(first["created_at"] - flag_on),
                 sick_after_s=round(first["started_at"] - flag_on), confidence=first["confidence"],
                 explains=list(first["explains"]))
    effects = {e for i in mine for e in i["explains"]}
    for i in sorted(incidents, key=lambda i: i["created_at"]):
        if i["cause"] == expected:
            continue
        if i["cause"] in effects:
            v["problems"].append("#%d blamed a symptom: %s, which %s explains" % (i["id"], i["cause"], expected))
        else:
            v["notes"].append("#%d %s (%s) also opened, off %s's path" % (i["id"], i["cause"], i["confidence"], expected))
    v["ok"] = not v["problems"]
    return v


def quiet(component, incidents):
    """A control drill: nothing was injected, so no incident may blame component."""
    v = {"ok": True, "incident": None, "problems": [], "notes": []}
    for i in sorted(incidents, key=lambda i: i["created_at"]):
        if i["cause"] == component:
            v["problems"].append("#%d named %s (%s) with no fault injected" % (i["id"], component, i["confidence"]))
            v["incident"] = v["incident"] or i["id"]
        else:
            v["notes"].append("#%d %s (%s) also opened" % (i["id"], i["cause"], i["confidence"]))
    v["ok"] = not v["problems"]
    return v


def blind_seconds(log, since, until):
    """Seconds of since..until in which the engine's checks were failing, from its log (docker
    logs -t): it writes a line when checks start failing and one when they work again."""
    total, start = 0.0, None
    for line in log.splitlines():
        stamp, _, text = line.partition(" ")
        if "check failed" in text:
            if start is None:
                start = stamp_s(stamp)
        elif start is not None and ("checks working again" in text or "engine: checking every" in text):
            total += max(0.0, min(stamp_s(stamp), until) - max(start, since))
            start = None
    if start is not None:
        total += max(0.0, until - max(start, since))
    return total


def stamp_s(stamp):
    """Epoch seconds of Docker's 2026-12-25T21:10:03.094870722Z."""
    return datetime.datetime.fromisoformat(stamp[:19] + "+00:00").timestamp()


def blind_since(since):
    out = subprocess.run(["docker", "logs", "-t", ENGINE], capture_output=True, text=True, check=True)
    return blind_seconds("\n".join(sorted((out.stdout + out.stderr).splitlines())), since, time.time())


def settled(container):
    """True when the container's anon memory over the last 5 whole minutes (one-minute averages)
    spans under 1 MB: a restart's climb is over, so a leak can be told apart from it."""
    sql = ("SELECT round(max(m) - min(m), 2), count() FROM (SELECT toStartOfMinute(ts) AS b, avg(value) / 1048576 AS m "
           "FROM taproot.metrics WHERE metric = 'container_memory_anon_bytes' AND labels['container'] = '%s' "
           "AND ts >= toStartOfMinute(now()) - INTERVAL 5 MINUTE AND ts < toStartOfMinute(now()) GROUP BY b)" % container)
    out = subprocess.run(["curl", "-s", "-u", "taproot:taproot", "localhost:8123", "--data-binary", sql],
                         capture_output=True, text=True, check=True).stdout.split()
    span, n = float(out[0]), int(out[1])
    print("%s memory: %.2f MB range over the last %d minutes" % (container, span, n))
    return n == 5 and span < 1


def set_flag(name, variant):
    with open(FLAGS, encoding="utf-8") as f:
        d = json.load(f)
    if variant not in d["flags"][name]["variants"]:
        raise SystemExit("flag %s has no variant %r" % (name, variant))
    d["flags"][name]["defaultVariant"] = variant
    with open(FLAGS, "w", encoding="utf-8", newline="\n") as f:
        json.dump(d, f, indent=2)
        f.write("\n")


def incidents_since(flag_on):
    sql = ("SELECT coalesce(json_agg(json_build_object('id', id, 'cause', cause, 'confidence', confidence, "
           "'created_at', extract(epoch FROM created_at), 'started_at', extract(epoch FROM started_at), "
           "'explains', (SELECT coalesce(json_agg(e->>'Component'), '[]') FROM jsonb_array_elements(explains) e))), '[]') "
           "FROM incidents WHERE created_at >= to_timestamp(%f)" % flag_on)
    out = subprocess.run(["docker", "exec", PG, "psql", "-U", "taproot", "-d", "taproot", "-tA", "-c", sql],
                         capture_output=True, text=True, check=True).stdout
    return json.loads(out.strip() or "[]")


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "flag" and len(sys.argv) == 4:
        set_flag(sys.argv[2], sys.argv[3])
    elif cmd == "judge" and len(sys.argv) == 4:
        expected, flag_on = sys.argv[2], float(sys.argv[3])
        v = verdict(expected, flag_on, incidents_since(flag_on))
        print(json.dumps(v))
        sys.exit(0 if v["ok"] else 1)
    elif cmd == "quiet" and len(sys.argv) == 4:
        since = float(sys.argv[3])
        v = quiet(sys.argv[2], incidents_since(since))
        blind, watched = blind_since(since), time.time() - since
        if blind > MAX_BLIND * watched:
            v["ok"] = False
            v["problems"].append("the engine judged nothing for %d of %d s, so silence proves nothing" % (blind, watched))
        elif blind:
            v["notes"].append("the engine judged nothing for %d of %d s" % (blind, watched))
        print(json.dumps(v))
        sys.exit(0 if v["ok"] else 1)
    elif cmd == "blind" and len(sys.argv) == 3:
        print(round(blind_since(float(sys.argv[2]))))
    elif cmd == "settled" and len(sys.argv) == 3:
        sys.exit(0 if settled(sys.argv[2]) else 1)
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
