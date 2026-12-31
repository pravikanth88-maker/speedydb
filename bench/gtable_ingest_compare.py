#!/usr/bin/env python3
"""
Sustained ingest into a general table, SpeedyDB vs ClickHouse, same work.

Schema (trades): ts timestamp ns, sym string (500 symbols), venue string (8), price f64,
size i64. 16 client processes POST the same CSV batches of 10k rows to
  speedydb    POST /t/trades/ingest      (WAL fsync before every ack; rows fold to Vortex parts
                                          on disk, small parts merge; memory is bounded)
  ch_fsync    INSERT ... FORMAT CSV      (MergeTree ORDER BY (sym, ts), fsync_after_insert=1,
                                          fsync_part_directory=1)
  ch_default  same, MergeTree defaults (acked from the page cache, no fsync)
until N rows are in. Every second: resident memory of the server process (SpeedyDB /metrics;
ClickHouse system.asynchronous_metrics MemoryResident) and parts. Every 250 ms: a dashboard
query (per-symbol COUNT/SUM(price) over the last part of the time range). At the end, COUNT and
SUM(price) must equal what the clients know they sent; SpeedyDB is restarted and must recover
every row.

    python bench/gtable_ingest_compare.py --ch-env ch.env --rows 500000000 --out out.json

QuestDB (mode `questdb`, --qdb-url): the same rows as line protocol over HTTP (POST /write,
acknowledged once committed), into a WAL table `gtrades` (sym and venue as SYMBOL, PARTITION BY
DAY). Its durability is a server setting, so run it twice with the container started each way:
    docker run -d --name qdb -p 9000:9000 questdb/questdb                                # default
    docker run -d --name qdb -p 9000:9000 -e QDB_CAIRO_COMMIT_MODE=sync questdb/questdb  # fsync
and pass --qdb-label default|sync. Totals are read once the WAL is applied (polled).
"""
from __future__ import annotations
import os
import re

import argparse
import json
import multiprocessing as mp
import shutil
import signal
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tests"))
from ingest_compare import Target, ch_exec, ch_settle, ch_target, free_port, http, pct  # noqa: E402
from spdb_testutil import find_binary, write_spdb  # noqa: E402

import numpy as np  # noqa: E402

N_BODIES = 8
TS0 = 1_700_000_000_000_000_000
SCHEMA = "ts:ts_ns,sym:str,venue:str,price:f64,size:i64"


def make_body(batch: int, k: int) -> tuple[bytes, float]:
    lines, s = [], 0.0
    for i in range(batch):
        p = 100.0 + ((k * 31 + i * 7) % 4000) * 0.25
        s += p
        lines.append(f"{TS0 + (k * batch + i) * 1000},S{(k * 13 + i) % 500:03d},V{i % 8},{p},{(i % 50 + 1) * 100}")
    return ("\n".join(lines) + "\n").encode(), s


# SpeedyDB's request body: "csv" (as ClickHouse gets) or "arrow" (an Arrow IPC stream of the
# same rows, no CSV parse on the server). Set from --speedydb-format before the workers fork.
SPEEDYDB_FORMAT = "csv"


def csv_to_arrow(body: bytes) -> bytes:
    import io
    import pyarrow as pa
    import pyarrow.csv as pcsv
    names = ["ts", "sym", "venue", "price", "size"]
    types = {"ts": pa.int64(), "sym": pa.string(), "venue": pa.string(), "price": pa.float64(), "size": pa.int64()}
    t = pcsv.read_csv(io.BytesIO(body), read_options=pcsv.ReadOptions(column_names=names), convert_options=pcsv.ConvertOptions(column_types=types))
    t = t.set_column(0, "ts", t.column("ts").cast(pa.timestamp("ns")))
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, t.schema) as w:
        w.write_table(t)
    return sink.getvalue()


def csv_to_ilp(body: bytes) -> bytes:
    """The rows as InfluxDB line protocol for QuestDB (nanosecond timestamps)."""
    out = []
    for line in body.decode().splitlines():
        ts, sym, venue, price, size = line.split(",")
        out.append(f"gtrades,sym={sym},venue={venue} price={price},size={size}i {ts}")
    return ("\n".join(out) + "\n").encode()


class GTarget(Target):
    def sql(self, q: str):
        if self.kind == "questdb":
            out = json.loads(http(f"{self.url}/exec?query={urllib.parse.quote(q)}", None, {}))
            if "error" in out:
                raise RuntimeError(f"QuestDB: {out['error']}")
            return out.get("dataset", [])
        return super().sql(q)

    def insert(self, body: bytes):
        if self.kind == "questdb":
            http(self.url + "/write?precision=n", body, {})
            return
        if self.kind == "speedydb":
            h = self.headers()
            if SPEEDYDB_FORMAT == "arrow":
                h = dict(h, **{"Content-Type": "application/vnd.apache.arrow.stream"})
            while True:
                try:
                    http(self.url + "/t/trades/ingest", body, h)
                    return
                except RuntimeError as e:
                    if "HTTP 503" not in str(e):
                        raise
                    # The server says when a fold will have made room (capped: other clients
                    # may free it sooner).
                    m = re.search(r"retry_after_ms=(\d+)", str(e))
                    time.sleep(min(int(m.group(1)), 200) / 1000 if m else 0.005)
        super().insert(body)


def ingest_worker(args):
    target, batch, client, clients, deadline, max_requests, start_at = args
    bodies = [make_body(batch, k) for k in range(N_BODIES)]
    if target.kind == "speedydb" and SPEEDYDB_FORMAT == "arrow":
        bodies = [(csv_to_arrow(b), s) for b, s in bodies]
    if target.kind == "questdb":
        bodies = [(csv_to_ilp(b), s) for b, s in bodies]
    while time.time() < start_at:
        time.sleep(0.001)
    lat, acked_sum, n, acks = [], 0.0, 0, []
    seq = client
    while time.time() < deadline and n < max_requests:
        body, s = bodies[seq % N_BODIES]
        t = time.perf_counter()
        target.insert(body)
        lat.append((time.perf_counter() - t) * 1000)
        acks.append(time.time())
        acked_sum += s
        n += 1
        if ACKED is not None:
            with ACKED.get_lock():
                ACKED.value += batch
        seq += clients
    return lat, n * batch, acked_sum, acks


def dash_sql(table: str) -> str:
    return f"SELECT sym, COUNT(*), SUM(price) FROM {table} WHERE sym IN ('S001', 'S002', 'S003') GROUP BY sym ORDER BY sym"


# Rows acknowledged so far, across the client processes (created before the pool: inherited).
ACKED = None


def fmt_s(x: float) -> str:
    x = max(0, int(x))
    return f"{x // 60}m{x % 60:02d}s" if x >= 60 else f"{x}s"


def dump_server(pid: int, url: str, headers: dict, out: Path):
    """Thread stacks (gdb, if present) and table info of a stalled server, into `out`."""
    import shutil
    import subprocess
    with open(out, "w") as f:
        f.write(f"stall dump at {time.strftime('%H:%M:%S')}, server pid {pid}\n\n")
        try:
            f.write("info: " + http(url + "/t/trades/info", None, headers, timeout=3).decode() + "\n\n")
        except Exception as e:
            f.write(f"info: no answer ({e})\n\n")
        if shutil.which("gdb"):
            r = subprocess.run(["gdb", "-p", str(pid), "-batch", "-ex", "thread apply all bt 25"], capture_output=True, text=True, timeout=120)
            # Threads grouped by their innermost frames: a deadlock shows as a few groups waiting
            # on locks (their callers name the code holding them).
            groups: dict[str, int] = {}
            for t in r.stdout.split("\nThread ")[1:]:
                frames = [re.sub(r"^#\d+\s+(0x\w+ in )?", "", l).split(" (")[0] for l in t.splitlines()[1:] if l.startswith("#")]
                frames = [re.sub(r"\[[0-9a-f]{16}\]", "", x) for x in frames if x and "??" not in x]
                k = "\n      <- ".join(frames[:8])
                groups[k] = groups.get(k, 0) + 1
            f.write("threads by stack (most first):\n")
            for k, n in sorted(groups.items(), key=lambda x: -x[1]):
                f.write(f"  {n:3d} x {k}\n\n")
            f.write("\nfull stacks:\n" + r.stdout)
        else:
            f.write("gdb not installed: no stacks (use bench/run.sh, whose image has gdb)\n")


def watch_ingest(job, rows_target: int, start_at: float, deadline: float, stall_s: float, on_stall):
    """Wait for the client pool, printing progress every 5 s; call `on_stall` (and stop waiting)
    if no rows were acknowledged for `stall_s` seconds."""
    last_rows, last_t, shown = -1, time.time(), 0.0
    while not job.ready():
        job.wait(1)
        now = time.time()
        if now < start_at:
            continue
        rows = ACKED.value
        if rows != last_rows:
            last_rows, last_t = rows, now
        elif now - last_t > stall_s:
            print(f"\nSTALL: no rows acknowledged for {now - last_t:.0f} s at {rows:,} rows", flush=True)
            on_stall()
            return False
        if now - shown >= 5:
            shown = now
            el = now - start_at
            rate = rows / el if el > 0 else 0
            frac = min(1.0, rows / rows_target)
            eta = (rows_target - rows) / rate if rate > 0 else float("inf")
            bar = "#" * int(frac * 30)
            print(f"  [{bar:<30}] {frac * 100:5.1f}% {rows / 1e6:7.1f}M/{rows_target / 1e6:.0f}M rows  {rate / 1e6:5.2f}M/s  "
                  f"elapsed {fmt_s(el)}  eta {fmt_s(min(eta, deadline - now))}", flush=True)
    return True


def query_worker(args):
    target, deadline, start_at, interval, stop = args
    while time.time() < start_at:
        time.sleep(0.001)
    lat = []
    while time.time() < deadline and not stop.is_set():
        t = time.perf_counter()
        target.sql(dash_sql(target.table))
        lat.append((time.perf_counter() - t) * 1000)
        time.sleep(interval)
    return lat


def brush_worker(args):
    """A dashboard brush dragged while rows stream in: every `interval` s a new random window
    (SpeedyDB only). Returns (latency ms, cached, granules scanned) per call."""
    import random
    target, deadline, start_at, interval, stop = args
    rnd = random.Random(7)
    while time.time() < start_at:
        time.sleep(0.001)
    out = []
    while time.time() < deadline and not stop.is_set():
        try:
            full = json.loads(http(target.url + "/t/trades/brush", b",,,64", target.headers()))
            o, w = full["bin_origin"], full["bin_width"]
            hi = o + w * 64
            a = rnd.randrange(o, hi)
            b = rnd.randrange(a, hi)
            t = time.perf_counter()
            r = json.loads(http(target.url + "/t/trades/brush", f"{a},{b},,64".encode(), target.headers()))
            out.append(((time.perf_counter() - t) * 1000, bool(r["cached"]), int(r["granules_scanned"]), float(r.get("ms", 0)), r.get("stages_ms", {})))
        except Exception:
            pass
        time.sleep(interval)
    return out


def sample_worker(args):
    target, deadline, stop = args
    out = []
    while time.time() < deadline and not stop.is_set():
        try:
            if target.kind == "questdb":
                out.append((time.time(), 0.0, 0, 0))
            elif target.kind == "speedydb":
                m = json.loads(http(target.url + "/metrics", None, target.headers()))
                i = json.loads(http(target.url + "/t/trades/info", None, target.headers()))
                out.append((time.time(), m["memory"]["rss_mb"], i["parts"], i["tail_rows"]))
            else:
                (rss,), = target.sql("SELECT value FROM system.asynchronous_metrics WHERE metric = 'MemoryResident'")
                (parts,), = target.sql(f"SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '{target.table}' AND active")
                out.append((time.time(), float(rss) / 2**20, int(parts), 0))
        except Exception:
            pass
        time.sleep(1.0)
    return out


class Speedy:
    def __init__(self, binary: str, work: Path, wipe: bool):
        port = free_port()
        base = work / "base.spdb"
        if not base.exists():
            ids = np.arange(1000, dtype=np.uint32)
            write_spdb(base, 1000 + ids, ids, ids % 64, ids.astype(np.float32))
        if wipe:
            shutil.rmtree(work / "data", ignore_errors=True)
        self.proc = subprocess_popen([binary, "serve", str(base), "--http", f"127.0.0.1:{port}", "--memory-live", "--data-dir", str(work / "data")])
        self.url = f"http://127.0.0.1:{port}"
        for _ in range(3000):
            if self.proc.poll() is not None:
                raise RuntimeError("speedydb serve exited")
            try:
                urllib.request.urlopen(self.url + "/health", timeout=2).read()
                break
            except OSError:
                time.sleep(0.1)
        admin = next(l.split()[1] for l in Path(str(base) + ".tokens").read_text().splitlines() if l.startswith("admin "))
        self.target = GTarget("speedydb", self.url, f"Bearer {admin}", "trades")
        if wipe:
            http(self.url + "/t/trades/create", f"time=ts;value=price,size;group=sym,venue;schema={SCHEMA}".encode(), self.target.headers())

    def stop(self):
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait()


def subprocess_popen(args):
    import subprocess
    # SPEEDYDB_BENCH_LOG=<file> keeps the server's output (e.g. with SPEEDYDB_FOLD_TRACE=1).
    log = os.environ.get("SPEEDYDB_BENCH_LOG")
    out = open(log, "ab") if log else subprocess.DEVNULL
    return subprocess.Popen(args, stdout=out, stderr=subprocess.STDOUT)


def totals(t: Target):
    (c, s), = t.sql(f"SELECT COUNT(*), SUM(price) FROM {t.table}")
    return int(c), float(s or 0)


def qdb_settle(t: Target, rows: int, limit_s: float = 900) -> float:
    """Seconds until QuestDB's WAL is applied (the row count reaches `rows` or stops moving)."""
    t0, last, same = time.time(), -1, 0
    while time.time() - t0 < limit_s:
        c, _ = totals(t)
        if c >= rows:
            break
        same = same + 1 if c == last else 0
        if same >= 30:
            break
        last = c
        time.sleep(1.0)
    return round(time.time() - t0, 1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ch-env", default="")
    ap.add_argument("--rows", type=int, default=500_000_000)
    ap.add_argument("--clients", type=int, default=16)
    ap.add_argument("--batch", type=int, default=10_000)
    ap.add_argument("--limit", type=float, default=1800, help="longest a run may take, s")
    ap.add_argument("--modes", default="speedydb,ch_fsync,ch_default")
    ap.add_argument("--out", required=True)
    ap.add_argument("--speedydb-format", choices=["csv", "arrow"], default="csv")
    ap.add_argument("--qdb-url", default="http://127.0.0.1:9000")
    ap.add_argument("--qdb-label", default="default", help="how the QuestDB server was started (default, sync)")
    a = ap.parse_args()
    global SPEEDYDB_FORMAT
    SPEEDYDB_FORMAT = a.speedydb_format
    env = {}
    if a.ch_env:
        for line in Path(a.ch_env).read_text().splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    binary = find_binary()
    work = Path(tempfile.mkdtemp(prefix="speedydb_gingest_", dir="/work" if Path("/work").exists() else None))
    res = {"rows_target": a.rows, "clients": a.clients, "batch_rows": a.batch, "schema": SCHEMA, "runs": []}
    ctx = mp.get_context("fork")
    global ACKED
    ACKED = ctx.Value("q", 0)
    pool = ctx.Pool(a.clients + 3)
    mgr = ctx.Manager()
    stop = mgr.Event()
    try:
        for mode in a.modes.split(","):
            srv = None
            if mode == "speedydb":
                srv = Speedy(binary, work, wipe=True)
                t = srv.target
            elif mode == "questdb":
                t = GTarget("questdb", a.qdb_url, "", "gtrades")
                t.sql("DROP TABLE IF EXISTS gtrades")
                t.sql("CREATE TABLE gtrades (ts TIMESTAMP, sym SYMBOL, venue SYMBOL, price DOUBLE, size LONG) TIMESTAMP(ts) PARTITION BY DAY WAL")
            else:
                settings = "SETTINGS fsync_after_insert = 1, fsync_part_directory = 1" if mode == "ch_fsync" else ""
                t = ch_target(env, "gtrades")
                t.__class__ = GTarget
                ch_exec(t, "DROP TABLE IF EXISTS gtrades SYNC")
                ch_exec(t, "CREATE TABLE gtrades (ts DateTime64(9), sym String, venue String, price Float64, size Int64) "
                           f"ENGINE = MergeTree ORDER BY (sym, ts) {settings}")
            start_at = time.time() + 1.0
            deadline = start_at + a.limit
            per_client = a.rows // a.batch // a.clients
            stop.clear()
            mon = pool.apply_async(query_worker, ((t, deadline, start_at, 0.25, stop),))
            smp = pool.apply_async(sample_worker, ((t, deadline, stop),))
            brw = pool.apply_async(brush_worker, ((t, deadline, start_at, 0.25, stop),)) if mode == "speedydb" else None
            ACKED.value = 0
            job = pool.map_async(ingest_worker, [(t, a.batch, c, a.clients, deadline, per_client, start_at) for c in range(a.clients)])
            stall_s = float(os.environ.get("SPEEDYDB_STALL_S", "30"))

            def on_stall():
                if srv is not None:
                    dump = Path(a.out).with_suffix(".stall.txt")
                    dump_server(srv.proc.pid, srv.url, t.headers(), dump)
                    print(f"stacks and table info written to {dump}", flush=True)

            if not watch_ingest(job, per_client * a.clients * a.batch, start_at, deadline, stall_s, on_stall):
                stop.set()
                if srv is not None:
                    srv.stop()
                pool.terminate()
                sys.exit(3)
            out = job.get()
            end = max(x for r in out for x in r[3])
            stop.set()
            rows = sum(r[1] for r in out)
            sent_sum = sum(r[2] for r in out)
            acks = sorted(x for r in out for x in r[3])
            windows, w = [], start_at
            while w < end:
                windows.append(round(sum(1 for x in acks if w <= x < w + 10) * a.batch / 10))
                w += 10
            lat = [x for r in out for x in r[0]]
            q = mon.get()
            samples = smp.get()
            br = brw.get() if brw else []
            if mode == "questdb":
                settle = qdb_settle(t, rows)
            r = {"mode": mode + ("_arrow" if mode == "speedydb" and SPEEDYDB_FORMAT == "arrow" else "") + (f"_{a.qdb_label}" if mode == "questdb" else ""), "rows": rows, "seconds": round(end - start_at, 1), "rows_per_s": round(rows / (end - start_at)),
                 "insert_p50_ms": pct(lat, 0.5), "insert_p99_ms": pct(lat, 0.99), "rows_per_s_by_10s": windows,
                 "query_during_ingest": {"n": len(q), "p50_ms": pct(q, 0.5), "p99_ms": pct(q, 0.99), "max_ms": pct(q, 1.0)},
                 "brush_during_ingest": {"n": len(br), "p50_ms": pct([x[0] for x in br], 0.5), "p99_ms": pct([x[0] for x in br], 0.99),
                                         "max_ms": pct([x[0] for x in br], 1.0), "cached_share": round(sum(x[1] for x in br) / max(1, len(br)), 3),
                                         "granules_scanned_p50": pct([x[2] for x in br], 0.5),
                                         "server_p50_ms": pct([x[3] for x in br], 0.5), "server_p99_ms": pct([x[3] for x in br], 0.99),
                                         "stages_p50_ms": {k: pct([x[4].get(k, 0) for x in br], 0.5) for k in (br[0][4] or {})},
                                         "stages_p99_ms": {k: pct([x[4].get(k, 0) for x in br], 0.99) for k in (br[0][4] or {})}} if br else None,
                 "rss_mb_max": round(max((s[1] for s in samples), default=0)), "rss_mb_by_10s": [round(s[1]) for s in samples[::10]],
                 "parts_max": max((s[2] for s in samples), default=None), "parts_by_10s": [s[2] for s in samples[::10]]}
            got_c, got_s = totals(t)
            ok = got_c == rows and abs(got_s - sent_sum) <= 1e-9 * max(1.0, abs(sent_sum))
            r["answers"] = "equal" if ok else f"DIFFERENT: count {got_c} vs {rows}, sum {got_s} vs {sent_sum}"
            if mode == "speedydb":
                info = json.loads(http(t.url + "/t/trades/info", None, t.headers()))
                r["parts_at_end"], r["folds"], r["merges"], r["busy_rejections"] = info["parts"], info["folds"], info["merges"], info["busy_rejections"]
                r["disk_bytes"] = sum(p.stat().st_size for p in (work / "data" / "trades").rglob("*") if p.is_file())
                t0 = time.perf_counter()
                srv.stop()
                srv = Speedy(binary, work, wipe=False)
                r["restart_s"] = round(time.perf_counter() - t0, 2)
                rc, rs = totals(srv.target)
                r["restart_recovered_all"] = rc == got_c and abs(rs - got_s) <= 1e-9 * max(1.0, abs(got_s))
                srv.stop()
            elif mode == "questdb":
                r["wal_apply_s_after"] = settle
                t.sql("DROP TABLE IF EXISTS gtrades")
            else:
                r["merges_after"] = ch_settle(t, limit_s=900)
                (b,), = t.sql("SELECT sum(bytes_on_disk) FROM system.parts WHERE database = currentDatabase() AND table = 'gtrades' AND active")
                r["disk_bytes"] = int(b)
                ch_exec(t, "DROP TABLE IF EXISTS gtrades SYNC")
            print(json.dumps(r), flush=True)
            res["runs"].append(r)
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(json.dumps(res, indent=2) + "\n")
        print("Wrote", a.out)
    finally:
        pool.terminate()
        if os.environ.get("SPEEDYDB_BENCH_KEEP"):  # keep the data for inspection
            print("kept", work)
        else:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
