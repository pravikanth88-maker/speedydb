#!/usr/bin/env python3
"""
ClickHouse's home ground, same work: durable ingest, merges under ingest, concurrent queries.

Both servers run on one machine and are reached over localhost by the same multi-process
HTTP client (run this inside a container that shares ClickHouse's network namespace,
`docker run --network container:<clickhouse>`; SpeedyDB is started by this script there).

1. Ingest. Clients POST the same CSV batches (ts,series_id,region_id,val) to
     speedydb    POST /ingest            (WAL fsync before every ack)
     ch_default  INSERT ... FORMAT CSV   (MergeTree defaults: acked from the page cache, no fsync)
     ch_fsync    same, table SETTINGS fsync_after_insert=1, fsync_part_directory=1
     ch_async    async_insert=1, wait_for_async_insert=1 (100-row batches only; ClickHouse's
                 advice for small inserts)
   on top of the same 8M-row base table. Rows/s and request p50/p99 are reported. After each
   run, COUNT(*) and SUM(val) must equal base + every acknowledged batch (each engine against
   what the client knows it sent). For ClickHouse, active parts are counted at the end of
   ingest and polled until merges settle.
2. Queries during ingest: one extra process runs the dashboard query every 50 ms during the
   4-client 10k-row run; latency is compared with the same query on an idle server.
2b. Sustained ingest (--sustained-rows): 16 clients send N rows of 10k-row batches to each of
   speedydb, ch_fsync and ch_default; rows/s per 5 s window, the dashboard query every 250 ms,
   and ClickHouse's active parts (SpeedyDB's live segments) sampled every second, then the
   time ClickHouse needs to merge down after the last insert.
3. Concurrency: 1/4/16 clients loop dashboard queries on the 100M-row hits table for a few
   seconds each; QPS and latency. Answers are compared between the engines first.

    python bench/ingest_compare.py --ch-env ch.env --base /work/bls_M.spdb --ch-base bls_m \
        --hits /work/hits_M.spdb --ch-hits hits_m --out bench_results/ingest/<machine>.json
"""
from __future__ import annotations

import argparse
import base64
import json
import multiprocessing as mp
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tests"))
from spdb_testutil import find_binary  # noqa: E402

N_BODIES = 8
TS0 = 3_000_000  # ingested rows sit after both base tables' time ranges


# ---------------------------------------------------------------- payloads

def make_body(batch: int, k: int) -> tuple[bytes, float]:
    lines, s = [], 0.0
    for i in range(batch):
        v = (i % 997) * 0.25 + k
        s += v
        lines.append(f"{TS0 + (k * batch + i) // 1000},{(k * 7 + i) % 5000},{i % 64},{v}")
    return ("\n".join(lines) + "\n").encode(), s


# ---------------------------------------------------------------- targets

def http(url: str, data: bytes | None, headers: dict, timeout=120) -> bytes:
    req = urllib.request.Request(url, data=data, method="POST" if data is not None else "GET", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{url[:80]}: HTTP {e.code}: {e.read()[:300]!r}") from None


class Target:
    """Picklable description of where to send inserts and queries."""

    def __init__(self, kind: str, url: str, auth: str, table: str = "t", insert_params: str = ""):
        self.kind, self.url, self.auth, self.table, self.insert_params = kind, url, auth, table, insert_params

    def headers(self):
        return {"Authorization": self.auth}

    def insert(self, body: bytes):
        if self.kind == "speedydb":
            http(self.url + "/ingest", body, self.headers())
        else:
            q = urllib.parse.quote(f"INSERT INTO {self.table} FORMAT CSV")
            http(f"{self.url}/?query={q}{self.insert_params}", body, self.headers())

    def sql(self, q: str):
        if self.kind == "speedydb":
            return json.loads(http(self.url + "/sql", q.encode(), self.headers()))["rows"]
        out = json.loads(http(f"{self.url}/?default_format=JSONCompact", q.encode(), self.headers()))
        return out["data"]


def ch_target(env: dict, table: str, params: str = "") -> Target:
    auth = "Basic " + base64.b64encode(f"{env['CH_USER']}:{env['CH_PASSWORD']}".encode()).decode()
    return Target("clickhouse", env.get("CH_LOCAL_URL", "http://127.0.0.1:8123"), auth, table, params)


def ch_exec(t: Target, q: str):
    http(t.url + "/", q.encode(), t.headers())


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class SpeedyServer:
    def __init__(self, binary: str, base: str, work: Path, durable=True, wipe=True):
        port = free_port()
        self.tok = work / "tokens"
        live = work / "live"
        if wipe:
            shutil.rmtree(live, ignore_errors=True)
        args = [binary, "serve", base, "--http", f"127.0.0.1:{port}", "--token-file", str(self.tok),
                "--live-dir", str(live)]
        if not durable:
            args.append("--memory-live")
        self.proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        self.url = f"http://127.0.0.1:{port}"
        for _ in range(1200):
            if self.proc.poll() is not None:
                raise RuntimeError("speedydb serve exited")
            try:
                urllib.request.urlopen(self.url + "/health", timeout=2).read()
                break
            except OSError:
                time.sleep(0.1)
        admin = next(l.split()[1] for l in self.tok.read_text().splitlines() if l.startswith("admin "))
        self.target = Target("speedydb", self.url, f"Bearer {admin}")

    def stop(self):
        self.proc.kill()
        self.proc.wait()


# ---------------------------------------------------------------- workers

def ingest_worker(args):
    target, batch, client, clients, deadline, max_requests, start_at = args
    bodies = [make_body(batch, k) for k in range(N_BODIES)]
    while time.time() < start_at:
        time.sleep(0.001)
    lat, acked_sum, acked_rows, n = [], 0.0, 0, 0
    acks = []
    seq = client
    while time.time() < deadline and n < max_requests:
        body, s = bodies[seq % N_BODIES]
        t = time.perf_counter()
        target.insert(body)
        lat.append((time.perf_counter() - t) * 1000)
        acks.append(time.time())
        acked_rows += batch
        acked_sum += s
        n += 1
        seq += clients
    return lat, acked_rows, acked_sum, acks


def sample_worker(args):
    """Every `every` s until `deadline`: (t, active parts) for ClickHouse, (t, live segments) for SpeedyDB."""
    target, deadline, every = args[:3]
    stop = args[3] if len(args) > 3 else None
    out = []
    while time.time() < deadline and not (stop and stop.is_set()):
        try:
            if target.kind == "speedydb":
                h = json.loads(http(target.url + "/health", None, {}))
                v = h.get("live_segments", h.get("tail_rows"))
            else:
                v = ch_parts(target)
            out.append((time.time(), v))
        except Exception:
            pass
        time.sleep(every)
    return out


def query_worker(args):
    target, queries, deadline, start_at, interval = args[:5]
    stop = args[5] if len(args) > 5 else None
    while time.time() < start_at:
        time.sleep(0.001)
    lat, k = [], 0
    while time.time() < deadline and not (stop and stop.is_set()):
        t = time.perf_counter()
        target.sql(queries[k % len(queries)])
        lat.append((time.perf_counter() - t) * 1000)
        k += 1
        if interval:
            time.sleep(interval)
    return lat


def pct(xs, p):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(len(xs) * p))], 2) if xs else None


def dash_query(table: str) -> str:
    return f"SELECT region_id, COUNT(*), SUM(val) FROM {table} WHERE ts >= 0 GROUP BY region_id ORDER BY region_id"


# ---------------------------------------------------------------- phases

def totals(t: Target):
    (c, s), = t.sql(f"SELECT COUNT(*), SUM(val) FROM {t.table}")
    return int(c), float(s)


def run_ingest(pool, target: Target, clients: int, batch: int, seconds: float, max_rows: int, monitor: bool):
    start_at = time.time() + 0.5
    deadline = start_at + seconds
    per_client = max(1, max_rows // batch // clients)
    jobs = [(target, batch, c, clients, deadline, per_client, start_at) for c in range(clients)]
    mon = None
    if monitor:
        mon = pool.apply_async(query_worker, ((target, [dash_query(target.table)], deadline, start_at, 0.05),))
    res = pool.map(ingest_worker, jobs)
    elapsed = max(time.time(), start_at) - start_at
    lat = [x for r in res for x in r[0]]
    rows = sum(r[1] for r in res)
    out = {"clients": clients, "batch_rows": batch, "rows": rows, "seconds": round(min(elapsed, seconds + 60), 2),
           "rows_per_s": round(rows / elapsed), "requests": len(lat), "p50_ms": pct(lat, 0.5), "p99_ms": pct(lat, 0.99)}
    if mon:
        q = mon.get()
        out["query_during_ingest"] = {"n": len(q), "p50_ms": pct(q, 0.5), "p99_ms": pct(q, 0.99), "max_ms": pct(q, 1.0)}
    return out, rows, sum(r[2] for r in res)


def ch_parts(t: Target) -> int:
    (n,), = t.sql(f"SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '{t.table}' AND active")
    return int(n)


def ch_settle(t: Target, limit_s=180):
    t0, parts = time.time(), ch_parts(t)
    first = parts
    while parts > 12 and time.time() - t0 < limit_s:
        time.sleep(0.5)
        parts = ch_parts(t)
    return {"parts_at_end": first, "parts_after": parts, "settle_s": round(time.time() - t0, 1)}


def run_sustained(pool, stop, target: Target, total_rows: int, clients=16, batch=10_000, limit_s=600):
    start_at = time.time() + 0.5
    deadline = start_at + limit_s
    per_client = total_rows // batch // clients
    stop.clear()
    mon = pool.apply_async(query_worker, ((target, [dash_query(target.table)], deadline, start_at, 0.25, stop),))
    smp = pool.apply_async(sample_worker, ((target, deadline, 1.0, stop),))
    res = pool.map(ingest_worker, [(target, batch, c, clients, deadline, per_client, start_at) for c in range(clients)])
    stop.set()
    end = max(a for r in res for a in r[3])
    acks = sorted(a for r in res for a in r[3])
    rows = len(acks) * batch
    windows = []
    t = start_at
    while t < end:
        n = sum(1 for a in acks if t <= a < t + 5) * batch
        windows.append(round(n / 5))
        t += 5
    lat = [x for r in res for x in r[0]]
    out = {"clients": clients, "batch_rows": batch, "rows": rows, "seconds": round(end - start_at, 1),
           "rows_per_s": round(rows / (end - start_at)), "p50_ms": pct(lat, 0.5), "p99_ms": pct(lat, 0.99),
           "rows_per_s_by_5s": windows}
    return out, rows, sum(r[2] for r in res), end, mon, smp


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ch-env", required=True)
    ap.add_argument("--base", required=True, help=".spdb base table for ingest runs")
    ap.add_argument("--ch-base", required=True, help="ClickHouse table with the same rows")
    ap.add_argument("--hits", help=".spdb table for the concurrency phase")
    ap.add_argument("--ch-hits", help="ClickHouse table with the same rows")
    ap.add_argument("--out", required=True)
    ap.add_argument("--clients", default="1,4,16")
    ap.add_argument("--seconds", type=float, default=6)
    ap.add_argument("--max-rows", type=int, default=24_000_000)
    ap.add_argument("--only", default="ingest,concurrency")
    ap.add_argument("--sustained-rows", type=int, default=0)
    ap.add_argument("--sustained-limit", type=float, default=300, help="longest a sustained run may take, s")
    args = ap.parse_args()
    env = dict(l.strip().split("=", 1) for l in Path(args.ch_env).read_text().splitlines() if "=" in l)
    binary = find_binary()
    work = Path(tempfile.mkdtemp(prefix="speedydb_ingest_cmp_"))
    base_copy = work / "base.spdb"
    shutil.copy(args.base, base_copy)
    clients = [int(x) for x in args.clients.split(",")]
    res = {"base": args.base, "ingest": [], "concurrency": [], "notes": []}
    pool = mp.Pool(max(clients + [16]) + 3)
    mgr = mp.Manager()
    stop = mgr.Event()
    try:
        if "ingest" in args.only:
            ch_admin = ch_target(env, args.ch_base)
            modes = [("speedydb", None), ("ch_default", ""), ("ch_fsync", "SETTINGS fsync_after_insert = 1, fsync_part_directory = 1"),
                     ("ch_async", "")]
            for c in clients:
                for batch in (100, 10_000):
                    for mode, table_settings in modes:
                        if mode == "ch_async" and batch != 100:
                            continue
                        srv = None
                        if mode == "speedydb":
                            srv = SpeedyServer(binary, str(base_copy), work)
                            t = srv.target
                        else:
                            t = ch_target(env, "ingest_t", "&async_insert=1&wait_for_async_insert=1" if mode == "ch_async" else "")
                            ch_exec(ch_admin, "DROP TABLE IF EXISTS ingest_t SYNC")
                            ch_exec(ch_admin, "CREATE TABLE ingest_t (ts UInt32, series_id UInt32, region_id UInt32, val Float32) "
                                              f"ENGINE = MergeTree ORDER BY ts {table_settings}")
                            ch_exec(ch_admin, f"INSERT INTO ingest_t SELECT ts, series_id, region_id, val FROM {args.ch_base}")
                            ch_exec(ch_admin, "OPTIMIZE TABLE ingest_t FINAL")
                        base_c, base_s = totals(t)
                        monitor = (c == 4 and batch == 10_000)
                        idle = None
                        if monitor:
                            q = query_worker((t, [dash_query(t.table)], time.time() + 2, 0, 0.05))
                            idle = {"p50_ms": pct(q, 0.5), "p99_ms": pct(q, 0.99)}
                        r, rows, s = run_ingest(pool, t, c, batch, args.seconds, args.max_rows, monitor)
                        r["mode"] = mode
                        if idle:
                            r["query_idle"] = idle
                        got_c, got_s = totals(t)
                        ok = got_c == base_c + rows and abs(got_s - (base_s + s)) <= 1e-9 * max(1.0, abs(base_s + s)) + 1e-3
                        r["answers"] = "equal" if ok else f"DIFFERENT: count {got_c} vs {base_c + rows}, sum {got_s} vs {base_s + s}"
                        if mode != "speedydb":
                            r["merges"] = ch_settle(t)
                        print(json.dumps(r), flush=True)
                        res["ingest"].append(r)
                        if srv:
                            srv.stop()
            ch_exec(ch_admin, "DROP TABLE IF EXISTS ingest_t SYNC")

        if args.sustained_rows:
            res["sustained"] = []
            ch_admin = ch_target(env, args.ch_base)
            for mode, table_settings in [("speedydb", None), ("ch_fsync", "SETTINGS fsync_after_insert = 1, fsync_part_directory = 1"), ("ch_default", "")]:
                srv = None
                if mode == "speedydb":
                    srv = SpeedyServer(binary, str(base_copy), work)
                    t = srv.target
                else:
                    t = ch_target(env, "ingest_t")
                    ch_exec(ch_admin, "DROP TABLE IF EXISTS ingest_t SYNC")
                    ch_exec(ch_admin, "CREATE TABLE ingest_t (ts UInt32, series_id UInt32, region_id UInt32, val Float32) "
                                      f"ENGINE = MergeTree ORDER BY ts {table_settings}")
                    ch_exec(ch_admin, f"INSERT INTO ingest_t SELECT ts, series_id, region_id, val FROM {args.ch_base}")
                    ch_exec(ch_admin, "OPTIMIZE TABLE ingest_t FINAL")
                base_c, base_s = totals(t)
                r, rows, s, end, mon, smp = run_sustained(pool, stop, t, args.sustained_rows, limit_s=args.sustained_limit)
                r["mode"] = mode
                q = mon.get()
                samples = smp.get()
                r["query_during_ingest"] = {"n": len(q), "p50_ms": pct(q, 0.5), "p99_ms": pct(q, 0.99), "max_ms": pct(q, 1.0)}
                r["parts_or_segments_max"] = max((v for _, v in samples), default=None)
                r["parts_or_segments_by_s"] = [v for _, v in samples]
                got_c, got_s = totals(t)
                ok = got_c == base_c + rows and abs(got_s - (base_s + s)) <= 1e-9 * max(1.0, abs(base_s + s)) + 1e-3
                r["answers"] = "equal" if ok else f"DIFFERENT: count {got_c} vs {base_c + rows}, sum {got_s} vs {base_s + s}"
                if mode != "speedydb":
                    r["merges_after"] = ch_settle(t, limit_s=600)
                else:
                    h = json.loads(http(srv.url + "/health", None, {}))
                    r["live_segments"] = h.get("live_segments", h.get("tail_rows"))
                    t0 = time.perf_counter()
                    srv.stop()
                    srv = SpeedyServer(binary, str(base_copy), work, wipe=False)
                    r["restart_s"] = round(time.perf_counter() - t0, 2)
                    rc, _ = totals(srv.target)
                    r["restart_recovered_all"] = rc == got_c
                print(json.dumps(r), flush=True)
                res["sustained"].append(r)
                if srv:
                    srv.stop()
            ch_exec(ch_admin, "DROP TABLE IF EXISTS ingest_t SYNC")

        if "concurrency" in args.only and args.hits:
            srv = SpeedyServer(binary, args.hits, work)
            sd = srv.target
            ch = ch_target(env, args.ch_hits)
            (lo, hi), = ch.sql(f"SELECT min(ts), max(ts) FROM {args.ch_hits}")
            lo, hi = int(lo), int(hi)
            span = hi - lo
            def qs(table):
                return [
                    dash_query(table),
                    f"SELECT region_id, COUNT(*), SUM(val) FROM {table} WHERE ts BETWEEN {lo + span // 2} AND {lo + span // 2 + span // 10} GROUP BY region_id ORDER BY region_id",
                ]
            # Answers first.
            for a, b in zip(qs("t"), qs(args.ch_hits)):
                ra, rb = sd.sql(a), ch.sql(b)
                same = len(ra) == len(rb) and all(
                    int(x[0]) == int(y[0]) and int(x[1]) == int(y[1]) and abs(float(x[2]) - float(y[2])) <= 1e-6 * max(1, abs(float(y[2])))
                    for x, y in zip(ra, rb))
                res["notes"].append(f"answers {'equal' if same else 'DIFFERENT'}: {a[:70]}")
            for name, t, q in [("speedydb", sd, qs("t")), ("clickhouse", ch, qs(args.ch_hits))]:
                for c in clients:
                    start_at = time.time() + 0.5
                    deadline = start_at + args.seconds
                    lats = pool.map(query_worker, [(t, q, deadline, start_at, 0) for _ in range(c)])
                    lat = [x for l in lats for x in l]
                    r = {"engine": name, "clients": c, "queries": len(lat), "qps": round(len(lat) / args.seconds, 1),
                         "p50_ms": pct(lat, 0.5), "p99_ms": pct(lat, 0.99)}
                    print(json.dumps(r), flush=True)
                    res["concurrency"].append(r)
            srv.stop()
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(res, indent=2))
        print(json.dumps(res["notes"]))
    finally:
        pool.terminate()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
