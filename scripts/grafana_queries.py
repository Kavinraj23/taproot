"""Runs Taproot's dashboard queries through Grafana's API, for scripts/check-grafana.sh.

    python scripts/grafana_queries.py panels <dashboard-uid>   # check 4: every panel query returns rows
    python scripts/grafana_queries.py graph                    # check 6: the graph shows checkout -> kafka -> fraud-detection
    python scripts/grafana_queries.py trace                    # check 7: the trace panel returns the whole trace
    python scripts/grafana_queries.py incident [id]            # check 8: the incident view shows an incident's evidence (default newest)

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


def variables(dash, fixed=None, frm="now-1h", to="now"):
    """name -> first value of each query variable, run through its own data source. fixed gives
    some variables' values instead, the way a link with var-name=value opens the dashboard."""
    out = dict(fixed or {})
    for v in dash.get("templating", {}).get("list", []):
        if v.get("type") != "query" or v["name"] in out:
            continue
        q = v.get("query")
        sql = q.get("rawSql") or q.get("query") if isinstance(q, dict) else q
        ds = v.get("datasource") or CLICKHOUSE
        t = {"datasource": ds, "rawSql": substitute(sql, out), "editorType": "sql", "editorMode": "code",
             "rawQuery": True, "format": 1 if ds.get("uid") == CLICKHOUSE["uid"] else "table", "queryType": "table"}
        err, fs = frames(t, frm, to)
        vals = fs and fs[0]["data"]["values"] and fs[0]["data"]["values"][0]
        if err or not vals:
            report(False, "variable $%s" % v["name"], err or "its query returned no values")
            continue
        out[v["name"]] = str(vals[0])
    return out


def substitute(sql, vs):
    for name, val in vs.items():
        sql = re.sub(r"\$\{%s(:[a-z]+)?\}" % re.escape(name), lambda _: val, sql)
        sql = re.sub(r"\$%s\b" % re.escape(name), val, sql)
    return sql


def resolved_targets(dash, vs=None):
    vs = variables(dash) if vs is None else vs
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


POSTGRES = {"type": "grafana-postgresql-datasource", "uid": "taproot-postgres"}


def sql_rows(ds, sql, frm="now-1h", to="now"):
    """Runs one SQL query; returns a list of dicts, one per row."""
    err, fs = frames({"datasource": ds, "rawSql": sql, "editorType": "sql", "editorMode": "code",
                      "rawQuery": True, "format": 1 if ds.get("uid") == CLICKHOUSE["uid"] else "table", "queryType": "table"}, frm, to)
    if err:
        raise RuntimeError(err)
    return frame_rows(fs[0]) if fs else []


def frame_rows(f):
    names = [x["name"] for x in f["schema"]["fields"]]
    vals = f["data"]["values"] or [[] for _ in names]
    return [dict(zip(names, r)) for r in zip(*vals)]


def near(a, b):
    return abs(a - b) <= max(0.01, abs(b) * 0.01)


def check_incident(iid=None):
    """Check 8: the Incident dashboard, opened on incident iid (default: the newest whose raw
    data, kept 48 h, is still there), shows the record's own evidence: summary, path, timeline,
    charts, trace."""
    which = "id = %d" % int(iid) if iid else "started_at > now() - interval '47 hours'"
    recent = sql_rows(POSTGRES, """SELECT id, cause, confidence, explains::text AS explains, findings::text AS findings, logs::text AS logs,
  example_trace, (extract(epoch FROM started_at) * 1000)::bigint - 600000 AS frm,
  (extract(epoch FROM coalesce(ended_at, now())) * 1000)::bigint + 300000 AS to_ms,
  (extract(epoch FROM started_at) * 1000)::bigint AS started_ms
FROM incidents WHERE """ + which + """ ORDER BY id DESC LIMIT 1""")
    if not recent:
        if iid:
            report(False, "8 incident view", "no incident #%s" % iid)
        else:
            print("SKIP  8 incident view: no incident in the last 47 h (raw data is kept 48 h)")
        return
    inc = recent[0]
    iid, explains, findings = int(inc["id"]), json.loads(inc["explains"]), json.loads(inc["findings"])
    frm, to = str(inc["frm"]), str(inc["to_ms"])
    tag = "8 incident #%d (%s)" % (iid, inc["cause"])
    dash = dashboard("taproot-incident")
    vs = variables(dash, {"incident": str(iid)}, frm, to)
    vs.pop("finding", None)  # each chart is run once per finding below, as the repeated panels are
    panels = {}
    for p, t, name, _ in resolved_targets(dash, vs):
        panels.setdefault(re.split(r"[:$]", p["title"])[0].strip(), []).append((p, t))

    def run(title, ref=None):
        for p, t in panels.get(title, []):
            if ref is None or t["refId"] == ref:
                err, fs = frames(t, frm, to)
                if err:
                    raise RuntimeError("%s: %s" % (title, err))
                return [r for f in fs for r in frame_rows(f)]
        raise RuntimeError("no panel %r (ref %s)" % (title, ref))

    # 8a. Summary: the record itself.
    s = run("What happened")
    report(len(s) == 1 and s[0]["cause"] == inc["cause"] and s[0]["confidence"] == inc["confidence"],
           tag + " summary", "got %s" % s)

    # 8b. Graph: cause red, effects orange, the paths' arrows (either direction) highlighted and no others.
    nodes = {r["id"]: r for r in run("Broken path", "nodes")}
    edges = run("Broken path", "edges")
    roles_ok = nodes.get(inc["cause"], {}).get("detail__role") == "cause" and all(
        nodes.get(e["Component"], {}).get("detail__role") == "effect" for e in explains)
    report(roles_ok, tag + " graph marks the cause and %d effect(s)" % len(explains),
           "roles %s" % {k: v.get("detail__role") for k, v in nodes.items() if v.get("detail__role")})
    want = {frozenset(pair) for e in explains for pair in zip(e["Path"], e["Path"][1:])}
    lit = {frozenset((r["source"], r["target"])) for r in edges if r.get("highlighted")}
    report(lit == want, tag + " graph highlights exactly the path arrows %s" % sorted(map(sorted, want)),
           "highlighted %s" % sorted(map(sorted, lit)))

    # 8c. Timeline: the cause, then each effect, in time order, seconds after the cause.
    tl = run("Timeline")
    started = int(inc["started_ms"]) / 1000
    exp = sorted([(inc["cause"], 0.0)] + [(e["Component"], iso_s(e["Since"]) - started) for e in explains],
                 key=lambda x: x[1])
    got = [(r["component"], float(r["seconds after cause"])) for r in tl]
    report(len(got) == len(exp) and all(g[0] == e[0] and near(g[1], e[1]) for g, e in zip(got, exp)),
           tag + " timeline lists %d components in order" % len(exp), "got %s, want %s" % (got, exp))

    # 8d. Each of the cause's findings is charted, reaches its peak, with the record's normal lines.
    chart = panels.get("Against normal", [])
    for f in findings:
        key = "%s|%s|%s" % (f["Component"], f["Signal"], f["Detail"])
        series, lines = [], []
        for p, t in chart:
            t = dict(t, rawSql=substitute(t["rawSql"], {"finding": key}))
            err, fs = frames(t, frm, to)
            if err:
                report(False, tag + " chart " + key, err)
                break
            rs = [r for x in fs for r in frame_rows(x)]
            (series if t["refId"] == "A" else lines).extend(rs)
        vals = [float(r["value"]) for r in series if r.get("value") is not None]
        report(any(near(v, f["Peak"]) for v in vals), tag + " chart %s reaches its peak %.2f" % (key, f["Peak"]),
               "%d points, none near it (min %s, max %s)" % (len(vals), min(vals, default=None), max(vals, default=None)))
        ok = lines and all(near(float(r["normal"]), f["Mean"]) and
                           near(float(r["abnormal above"]), f["Mean"] + 4 * f["StdDev"]) for r in lines)
        report(bool(ok), tag + " chart %s draws normal %.2f and mean + 4 sd" % (key, f["Mean"]), "got %s" % lines)

    # 8e. The example trace, whole.
    if inc["example_trace"]:
        tr = run("Example trace")
        stored = sql_rows(CLICKHOUSE, "SELECT count() AS n FROM taproot.spans WHERE trace_id = '%s'" % inc["example_trace"])
        n = int(stored[0]["n"]) if stored else -1
        report(len(tr) == n and n > 0, tag + " example trace %s: %d spans shown, %d stored" % (inc["example_trace"], len(tr), n))
    else:
        print("SKIP  %s example trace: the record has none" % tag)

    # 8h (M8). The matching logs: the record's own, in its order, and every line of the example request.
    logs = json.loads(inc["logs"])
    shown = [(r["service"], r["message"], int(r["lines"])) for r in run("Matching logs")]
    report(shown == [(l["Service"], l["Body"], int(l["Count"])) for l in logs],
           tag + " shows its %d matching kinds of log line" % len(logs), "showed %d" % len(shown))
    if inc["example_trace"]:
        n = sql_rows(CLICKHOUSE, "SELECT count() AS n FROM taproot.logs WHERE trace_id = '%s'" % inc["example_trace"])
        got_logs = run("Logs written by this request")
        report(len(got_logs) == int(n[0]["n"]), tag + " example request's logs: %d shown, %s stored" % (len(got_logs), n[0]["n"]))

    # 8f. The list has it, and links to it.
    ids = [int(r["#"]) for r in run("All incidents")]
    links = json.dumps([p.get("fieldConfig") for p, _ in panels.get("All incidents", [])])
    report(iid in ids and "var-incident=${__value.raw}" in links, tag + " is in the list, with a link to open it",
           "ids %s" % ids[:10])

    # 8g. Annotations: the incident as a region, and one mark per component turning sick.
    for a in dash.get("annotations", {}).get("list", []):
        if a.get("name") == "Incident":
            rs = sql_rows(POSTGRES, substitute(a["target"]["rawSql"], vs), frm, to)
            report(len(rs) == 1 + len(explains), tag + " annotations: %d marks" % len(rs), "want %d" % (1 + len(explains)))
            break
    else:
        report(False, tag + " annotations", "no 'Incident' annotation")


def iso_s(ts):
    """Seconds since the epoch of an RFC 3339 time as Go's JSON writes it."""
    from datetime import datetime
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")  # paths are drawn with arrows; Windows' console default can't print them
    try:
        cmd = sys.argv[1]
        if cmd == "panels":
            check_panels(sys.argv[2])
        elif cmd == "graph":
            check_graph()
        elif cmd == "trace":
            check_trace()
        elif cmd == "incident":
            check_incident(sys.argv[2] if len(sys.argv) > 2 else None)
        else:
            raise SystemExit(__doc__)
    except RuntimeError as e:
        report(False, " ".join(sys.argv[1:]), str(e))
    sys.exit(1 if failed else 0)
