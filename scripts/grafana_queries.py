"""Runs Taproot's dashboard queries through Grafana's API, for scripts/check-grafana.sh.

    python scripts/grafana_queries.py panels <dashboard-uid>   # check 4: every panel query returns rows
    python scripts/grafana_queries.py graph                    # check 6: the graph shows checkout -> kafka -> fraud-detection
    python scripts/grafana_queries.py trace                    # check 7: the trace panel returns the whole trace

Each prints PASS/FAIL lines and exits 1 if anything failed. Queries go to each target's own data
source, and dashboard query variables ($trace_id) are resolved first by running the variable's
own query and taking its first value, the way the dashboard opens.

    GRAFANA_URL  (default http://localhost:3001)
    GRAFANA_AUTH (default admin:admin)
"""

import base64
import json
import os
import re
import sys
import time
import urllib.request

URL = os.environ.get("GRAFANA_URL", "http://localhost:3001")
AUTH = "Basic " + base64.b64encode(os.environ.get("GRAFANA_AUTH", "admin:admin").encode()).decode()
CLICKHOUSE = {"type": "grafana-clickhouse-datasource", "uid": "taproot-clickhouse"}

failed = False


def report(ok, name, detail=""):
    global failed
    print(("PASS  " if ok else "FAIL  ") + name + ("" if ok or not detail else ": " + detail))
    failed = failed or not ok


def call(path, body=None):
    """GET (or POST body as JSON) and decode; retries a blank or failed answer, as get() does."""
    last = None
    for _ in range(3):
        req = urllib.request.Request(URL + path, headers={"Authorization": AUTH, "Content-Type": "application/json"},
                                     data=None if body is None else json.dumps(body).encode())
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                text = r.read().decode()
            if text:
                return json.loads(text)
        except Exception as e:  # noqa: BLE001 - report whatever went wrong after the retries
            last = e
        time.sleep(1)
    raise RuntimeError("no answer from %s: %s" % (path, last))


def dashboard(uid):
    return call("/api/dashboards/uid/%s" % uid)["dashboard"]


def frames(target, frm="now-5m", to="now"):
    """Runs one target; returns (error, frames)."""
    q = dict(target, refId="A")
    res = call("/api/ds/query", {"queries": [q], "from": frm, "to": to})["results"]["A"]
    return res.get("error", ""), res.get("frames", [])


def rows(fs):
    return sum(len(f["data"]["values"][0]) for f in fs if f["data"]["values"])


def column(f, name):
    names = [x["name"] for x in f["schema"]["fields"]]
    return f["data"]["values"][names.index(name)] if name in names else None


def target_of(panel, t):
    """The target with its data source filled in: its own, else the panel's, else ClickHouse."""
    ds = t.get("datasource") or panel.get("datasource") or CLICKHOUSE
    return dict(t, datasource=ds)


def variables(dash):
    """name -> first value of each query variable, run through its own data source."""
    out = {}
    for v in dash.get("templating", {}).get("list", []):
        if v.get("type") != "query":
            continue
        q = v.get("query")
        sql = q.get("rawSql") or q.get("query") if isinstance(q, dict) else q
        t = {"datasource": v.get("datasource") or CLICKHOUSE, "rawSql": substitute(sql, out),
             "editorType": "sql", "format": 1, "queryType": "table"}
        err, fs = frames(t, "now-1h")
        vals = fs and fs[0]["data"]["values"] and fs[0]["data"]["values"][0]
        if err or not vals:
            report(False, "variable $%s" % v["name"], err or "its query returned no values")
            continue
        out[v["name"]] = str(vals[0])
    return out


def substitute(sql, vs):
    for name, val in vs.items():
        sql = sql.replace("${%s}" % name, val)
        sql = re.sub(r"\$%s\b" % re.escape(name), val, sql)
    return sql


def resolved_targets(dash):
    vs = variables(dash)
    for p in dash["panels"]:
        for t in p.get("targets", []):
            t = target_of(p, t)
            if "rawSql" in t:
                t["rawSql"] = substitute(t["rawSql"], vs)
            name = p["title"] + (" (%s)" % t["refId"] if len(p["targets"]) > 1 else "")
            yield p, t, name, vs


def check_panels(uid):
    dash = dashboard(uid)
    for _, t, name, _ in resolved_targets(dash):
        err, fs = frames(t)
        n = rows(fs)
        if err:
            report(False, "4 %s / %s" % (dash["title"], name), err)
        else:
            report(n > 0, "4 %s / %s returned %d rows" % (dash["title"], name, n),
                   "no rows in the last 5 minutes (is the pipeline running?)")


def check_graph():
    dash = dashboard("taproot-graph")
    edges = None
    for p, t, _, _ in resolved_targets(dash):
        if p["type"] == "nodeGraph" and t["refId"] == "edges":
            err, fs = frames(t)
            if err or not fs:
                report(False, "6 graph edges query", err or "no frames")
                return
            edges = set(zip(column(fs[0], "source") or [], column(fs[0], "target") or []))
    if edges is None:
        report(False, "6 graph edges query", "no node graph panel with an 'edges' query")
        return
    for pair in [("checkout", "kafka"), ("kafka", "fraud-detection")]:
        report(pair in edges, "6 graph shows %s -> %s" % pair, "%d edges, not this one" % len(edges))


def check_trace():
    dash = dashboard("taproot-trace")
    want = ["traceID", "spanID", "parentSpanID", "serviceName", "operationName", "startTime", "duration"]
    for p, t, _, vs in resolved_targets(dash):
        if p["type"] != "traces":
            continue
        tid = vs.get("trace_id")
        if not tid:
            report(False, "7 trace panel", "no trace_id to show")
            return
        err, fs = frames(t, "now-1h")
        if err or not fs:
            report(False, "7 trace panel", err or "no frames")
            return
        names = [x["name"] for x in fs[0]["schema"]["fields"]]
        missing = [w for w in want if w not in names]
        report(not missing, "7 trace frame has the trace view's fields", "missing %s (got %s)" % (missing, names))
        err, cfs = frames({"datasource": CLICKHOUSE, "editorType": "sql", "format": 1, "queryType": "table",
                           "rawSql": "SELECT count() FROM taproot.spans WHERE trace_id = '%s'" % tid}, "now-1h")
        stored = cfs[0]["data"]["values"][0][0] if not err and cfs else None
        report(stored is not None and rows(fs) == int(stored),
               "7 trace %s: %d spans shown, %s stored" % (tid, rows(fs), stored), "counts differ")
        return
    report(False, "7 trace panel", "no traces panel on the Trace dashboard")


if __name__ == "__main__":
    try:
        cmd = sys.argv[1]
        if cmd == "panels":
            check_panels(sys.argv[2])
        elif cmd == "graph":
            check_graph()
        elif cmd == "trace":
            check_trace()
        else:
            raise SystemExit(__doc__)
    except RuntimeError as e:
        report(False, " ".join(sys.argv[1:]), str(e))
    sys.exit(1 if failed else 0)
