#!/usr/bin/env python3
"""
Mixed load and Python export (Sprint 6).

1. Mixed load: dashboard clients loop an index-answered query (per-region COUNT/SUM over a time
   slice of the 100M-row hits table) while heavy clients loop ClickBench GROUP BY queries over
   the 105-column Vortex import. Dashboard latency is measured alone, then under the heavy load
   with the server's heavy-query limit (SPEEDYDB_MAX_HEAVY_QUERIES) at its default and with the
   limit off. Heavy queries count as done only when they succeed.
2. Timeout: with SPEEDYDB_QUERY_TIMEOUT_MS=300 a long query is cancelled with a clear error and
   the server keeps answering.
3. Python: the `speedydb` client reads all 100M rows of the 4-column table as Arrow
   (one pyarrow.Table, no JSON) and the rows/s and bytes are reported.

    python bench/mixed_load_bench.py --bin /target/live/release/speedydb \
        --spdb /work/hits_M.spdb --vortex /work/hits_vx --out out.json
"""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import signal
import socket
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "python"))

HEAVY = [
    "SELECT \"SearchPhrase\", MIN(\"URL\"), COUNT(*) AS c FROM hits WHERE \"URL\" LIKE '%google%' AND \"SearchPhrase\" <> '' GROUP BY \"SearchPhrase\" ORDER BY c DESC LIMIT 10",
    "SELECT \"UserID\", \"SearchPhrase\", COUNT(*) FROM hits GROUP BY \"UserID\", \"SearchPhrase\" ORDER BY COUNT(*) DESC LIMIT 10",
    "SELECT \"RegionID\", SUM(\"AdvEngineID\"), COUNT(*) AS c, AVG(\"ResolutionWidth\"), COUNT(DISTINCT \"UserID\") FROM hits GROUP BY \"RegionID\" ORDER BY c DESC LIMIT 10",
    "SELECT \"WatchID\", \"ClientIP\", COUNT(*) AS c, SUM(\"IsRefresh\"), AVG(\"ResolutionWidth\") FROM hits WHERE \"SearchPhrase\" <> '' GROUP BY \"WatchID\", \"ClientIP\" ORDER BY c DESC LIMIT 10",
]


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, binary, spdb, vortex, env=None):
        port = free_port()
        self.url = f"http://127.0.0.1:{port}"
        self.log = open(f"/tmp/speedydb_mixed_{port}.log", "w")
        self.proc = subprocess.Popen([binary, "serve", spdb, "--http", f"127.0.0.1:{port}", "--memory-live", "--table", f"hits={vortex}"],
                                     stdout=self.log, stderr=subprocess.STDOUT, env={**os.environ, **(env or {})})
        while True:
            if self.proc.poll() is not None:
                raise RuntimeError("server exited")
            try:
                urllib.request.urlopen(self.url + "/health", timeout=1).read()
                break
            except OSError:
                time.sleep(0.2)
        tok = Path(spdb + ".tokens").read_text().split("\n")
        self.token = next(l.split()[1] for l in tok if l.startswith("reader "))

    def stop(self):
        if self.proc.poll() is not None:
            print(f"server had exited with {self.proc.returncode}; log tail:", Path(self.log.name).read_text()[-2000:], flush=True)
        self.proc.send_signal(signal.SIGTERM)
        self.proc.wait()


def post_sql(url, token, q, timeout=3600):
    req = urllib.request.Request(url + "/sql", data=q.encode(), method="POST", headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def dash_worker(args):
    url, token, deadline, k = args
    lat, errors = [], []
    i = k
    while time.time() < deadline:
        lo = 15800 + (i * 7) % 120
        q = f"SELECT region_id, COUNT(*), SUM(val) FROM t WHERE ts BETWEEN {lo} AND {lo + 10} GROUP BY region_id"
        t = time.perf_counter()
        try:
            post_sql(url, token, q)
            lat.append((time.perf_counter() - t) * 1e3)
        except Exception as e:  # recorded: a failed dashboard query is the result
            errors.append(repr(e)[:160])
            time.sleep(0.5)
        i += 1
        time.sleep(0.02)
    return lat, errors


def heavy_worker(args):
    url, token, deadline, k = args
    done, errors = 0, 0
    i = k
    while time.time() < deadline:
        try:
            post_sql(url, token, HEAVY[i % len(HEAVY)])
            done += 1
        except urllib.error.HTTPError as e:
            if e.code != 429:  # 429: over the per-user cap, expected under load
                raise RuntimeError(e.read()[:300])
            errors += 1
        except OSError:
            errors += 1  # connection reset: the server is out of memory or gone
            time.sleep(0.5)
        i += 1
    return done, errors


def pct(xs, p):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(len(xs) * p))], 2) if xs else None


def mixed(pool, srv, seconds, dash, heavy):
    import threading
    deadline = time.time() + seconds
    peak = [0]

    def sample():
        while time.time() < deadline and srv.proc.poll() is None:
            try:
                for l in open(f"/proc/{srv.proc.pid}/status"):
                    if l.startswith("VmRSS"):
                        peak[0] = max(peak[0], int(l.split()[1]) // 1024)
            except OSError:
                pass
            time.sleep(1)

    threading.Thread(target=sample, daemon=True).start()
    hj = pool.map_async(heavy_worker, [(srv.url, srv.token, deadline, k) for k in range(heavy)]) if heavy else None
    dres = pool.map(dash_worker, [(srv.url, srv.token, deadline, k) for k in range(dash)])
    lat = [x for r, _ in dres for x in r]
    derr = [e for _, es in dres for e in es]
    hres = hj.get() if hj else []
    return {"server_rss_peak_mb": peak[0], "server_alive": srv.proc.poll() is None, "dashboard_errors": len(derr), "dashboard_error_sample": derr[:2],"dashboard_clients": dash, "heavy_clients": heavy, "dashboard_queries": len(lat), "dashboard_p50_ms": pct(lat, 0.5),
            "dashboard_p99_ms": pct(lat, 0.99), "dashboard_max_ms": pct(lat, 1.0), "heavy_done": sum(d for d, _ in hres),
            "heavy_errors": sum(e for _, e in hres)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--spdb", required=True)
    ap.add_argument("--vortex", required=True)
    ap.add_argument("--seconds", type=float, default=40)
    ap.add_argument("--dash", type=int, default=4)
    ap.add_argument("--heavy", type=int, default=8)
    ap.add_argument("--out", default="")
    a = ap.parse_args()
    res = {"mixed": [], "cores": os.cpu_count()}
    pool = mp.get_context("fork").Pool(a.dash + a.heavy)
    try:
        for label, env in [("default limit", {}), ("no limit", {"SPEEDYDB_MAX_HEAVY_QUERIES": "1000"})]:
            srv = Server(a.bin, a.spdb, a.vortex, env)
            try:
                for i, (d, h) in enumerate([(a.dash, 0), (a.dash, a.heavy)]):
                    if label == "no limit" and h == 0:
                        continue
                    r = mixed(pool, srv, a.seconds if h else a.seconds / 2, d, h)
                    r["setting"] = label if h else "dashboard alone"
                    r["heavy_limit"] = "off"
                    try:
                        m = json.loads(urllib.request.urlopen(urllib.request.Request(srv.url + "/metrics", headers={"Authorization": f"Bearer {srv.token}"})).read())
                        r["heavy_limit"] = m["sql_heavy_limit"] if label == "default limit" else "off"
                        r["heavy_waited_total"] = m["sql_heavy_waited"]
                    except OSError:
                        pass
                    print(json.dumps(r), flush=True)
                    res["mixed"].append(r)
            finally:
                srv.stop()

        # 2. Timeout
        srv = Server(a.bin, a.spdb, a.vortex, {"SPEEDYDB_QUERY_TIMEOUT_MS": "300"})
        try:
            t0 = time.perf_counter()
            try:
                post_sql(srv.url, srv.token, HEAVY[1])
                msg = "not cancelled"
            except urllib.error.HTTPError as e:
                msg = json.loads(e.read())["error"]
            ms = (time.perf_counter() - t0) * 1e3
            ok = post_sql(srv.url, srv.token, "SELECT COUNT(*) FROM t")["rows"][0][0]
            res["timeout"] = {"error": msg, "answered_after_ms": round(ms), "server_still_answers": int(ok) > 0}
            print(json.dumps(res["timeout"]), flush=True)
        finally:
            srv.stop()

        # 3. Python reads every row as Arrow
        import speedydb
        srv = Server(a.bin, a.spdb, a.vortex)
        try:
            db = speedydb.connect(srv.url, srv.token)
            n = int(db.sql_json("SELECT COUNT(*) FROM t")["rows"][0][0])
            t0 = time.perf_counter()
            tbl = db.sql("SELECT ts, series_id, region_id, val FROM t")
            s = time.perf_counter() - t0
            assert tbl.num_rows == n
            res["python_arrow"] = {"rows": tbl.num_rows, "bytes": tbl.nbytes, "seconds": round(s, 2), "rows_per_s": round(n / s),
                                   "mb_per_s": round(tbl.nbytes / s / 2**20), "columns": tbl.column_names}
            print(json.dumps(res["python_arrow"]), flush=True)
            del tbl
            t0 = time.perf_counter()
            j = db.sql_json("SELECT ts, series_id, region_id, val FROM t LIMIT 1000000")
            res["python_json_1m_rows_s"] = round((time.perf_counter() - t0), 2)
        finally:
            srv.stop()
    finally:
        pool.terminate()
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(json.dumps(res, indent=2) + "\n")
        print("Wrote", a.out)


if __name__ == "__main__":
    main()
