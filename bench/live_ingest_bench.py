#!/usr/bin/env python3
"""
Live ingest throughput: durable (WAL fsync before each ack) vs --memory-live, over HTTP.

For each mode and client count, clients POST /ingest batches of --batch rows for --seconds;
reports acknowledged rows/s and per-request p50/p99. Then, in durable mode, measures:
  * SQL over base + live rows (fast-path aggregate and a general GROUP BY), and
  * restart time (replaying the WAL / loading live parts).

    python bench/live_ingest_bench.py --base data/bls_M.spdb --out bench_results/live/laptop.json
"""
from __future__ import annotations

import argparse
import json
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tests"))
from spdb_testutil import find_binary  # noqa: E402


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, binary, base: Path, extra: list[str]):
        port = free_port()
        self.url = f"http://127.0.0.1:{port}"
        t0 = time.perf_counter()
        self.proc = subprocess.Popen([binary, "serve", str(base), "--http", f"127.0.0.1:{port}", *extra],
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        while True:
            if self.proc.poll() is not None:
                raise RuntimeError(self.proc.stdout.read())
            try:
                urllib.request.urlopen(self.url + "/health", timeout=2).read()
                break
            except OSError:
                time.sleep(0.05)
        self.start_s = time.perf_counter() - t0
        lines = Path(str(base) + ".tokens").read_text().splitlines()
        self.admin = next(l.split()[1] for l in lines if l.startswith("admin "))

    def post(self, path, body):
        req = urllib.request.Request(self.url + path, data=body.encode(), method="POST",
                                     headers={"Authorization": f"Bearer {self.admin}"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"{path}: {e.code} {e.read()[:300]!r}") from None

    def stop(self):
        self.proc.kill()
        self.proc.wait()


def body(n: int, k: int) -> str:
    return "\n".join(f"{20000 + (k * n + i) // 1000},{(k * 7 + i) % 5000},{i % 64},{(i % 997) * 0.25}" for i in range(n))


def run_load(srv: Server, clients: int, batch: int, seconds: float):
    payloads = [body(batch, k) for k in range(8)]
    lat: list[float] = []
    rows = [0]
    lock = threading.Lock()
    stop = time.perf_counter() + seconds

    def worker(c):
        k = c
        while time.perf_counter() < stop:
            t = time.perf_counter()
            srv.post("/ingest", payloads[k % len(payloads)])
            dt = time.perf_counter() - t
            with lock:
                lat.append(dt * 1000)
                rows[0] += batch
            k += clients

    t0 = time.perf_counter()
    th = [threading.Thread(target=worker, args=(c,)) for c in range(clients)]
    for t in th:
        t.start()
    for t in th:
        t.join()
    el = time.perf_counter() - t0
    lat.sort()
    return {"clients": clients, "batch_rows": batch, "rows": rows[0], "seconds": round(el, 2),
            "rows_per_s": round(rows[0] / el), "requests": len(lat),
            "p50_ms": round(lat[len(lat) // 2], 2), "p99_ms": round(lat[int(len(lat) * 0.99)], 2)}


def sql_ms(srv: Server, q: str, reps=5) -> float:
    srv.post("/sql", q)
    best = 1e9
    for _ in range(reps):
        t = time.perf_counter()
        srv.post("/sql", q)
        best = min(best, (time.perf_counter() - t) * 1000)
    return round(best, 2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--seconds", type=float, default=4)
    ap.add_argument("--batch", type=int, default=10_000)
    ap.add_argument("--clients", default="1,4")
    args = ap.parse_args()
    binary = find_binary()
    tmp = Path(tempfile.mkdtemp(prefix="speedydb_live_bench_"))
    base = tmp / "base.spdb"
    shutil.copy(args.base, base)
    res = {"base": args.base, "ingest": [], "sql": {}, "restart": {}}
    try:
        for mode, extra in [("memory", ["--memory-live"]), ("durable", [])]:
            shutil.rmtree(str(base) + ".live", ignore_errors=True)
            srv = None
            for c in [int(x) for x in args.clients.split(",")]:
                for batch in [100, args.batch]:
                    # A fresh server (and live dir) per run keeps memory mode under the live-row cap.
                    if srv:
                        srv.stop()
                    shutil.rmtree(str(base) + ".live", ignore_errors=True)
                    srv = Server(binary, base, extra)
                    r = run_load(srv, c, batch, args.seconds)
                    r["mode"] = mode
                    res["ingest"].append(r)
                    print(json.dumps(r), flush=True)
            if mode == "durable":
                live_rows = json.load(urllib.request.urlopen(srv.url + "/health"))["rows"]
                queries = {
                    "fast_path_group": "SELECT region_id, COUNT(*), SUM(val) FROM t WHERE ts >= 0 GROUP BY region_id",
                    "general_group": "SELECT series_id % 100 AS s, MAX(val), COUNT(*) FROM t GROUP BY s ORDER BY s",
                }
                res["sql"] = {"live_rows": live_rows, **{k: sql_ms(srv, q) for k, q in queries.items()}}
                print(json.dumps(res["sql"]), flush=True)
                srv.stop()
                time.sleep(3)
                srv2 = Server(binary, base, [])
                h = json.load(urllib.request.urlopen(srv2.url + "/health"))
                res["restart"] = {"live_rows": h["rows"], "start_s": round(srv2.start_s, 2),
                                  "recovered_all": h["rows"] == live_rows}
                print(json.dumps(res["restart"]), flush=True)
                srv2.stop()
            else:
                srv.stop()
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(res, indent=2))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
