#!/usr/bin/env python3
"""
Live-row durability test: SIGKILL `speedydb serve` while clients POST /ingest, restart, check.

Each iteration:
  1. Start the server on a small base table (live rows go to `<base>.spdb.live/`).
  2. Two client threads send batches. Batch b has `1 + b % 300` rows, all with
     series_id = 1_000_000 + b, ts = 5000 + b % 1000, region = row % 64, val = row * 0.5.
     A batch counts as acknowledged only after a 200 response.
  3. SIGKILL the server at a random moment, restart it, and read the live rows back through
     SQL (`POST /sql`), which must now see them:
       - every acknowledged batch is present, complete, with the right SUM(val) (durability);
       - every present batch is complete (atomicity), and no batch appears that was never sent;
       - /health rows equals the rows SQL sees (the .spdb file is served as general table t).
Rows accumulate across iterations, so later iterations also test replay of earlier ones.

SIGKILL keeps the OS page cache, so this does not simulate power loss.

    python tests/live_crash_test.py --iters 20
    python tests/live_crash_test.py --iters 10 --scale 100   # millions of rows: folds, compactions
"""
from __future__ import annotations

import argparse
import json
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from spdb_testutil import find_binary, write_spdb  # noqa: E402

SERIES0 = 1_000_000
SCALE = 1  # rows per batch = 1 + (b % 300) * SCALE; --scale 100 reaches folds and compactions


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def batch_rows(b: int) -> int:
    return 1 + (b % 300) * SCALE


def batch_body(b: int) -> str:
    return "\n".join(f"{5000 + b % 1000},{SERIES0 + b},{i % 64},{i * 0.5}" for i in range(batch_rows(b)))


def batch_sum(b: int) -> float:
    n = batch_rows(b)
    return 0.5 * n * (n - 1) / 2


class Server:
    def __init__(self, binary: str, base: Path, port: int):
        self.url = f"http://127.0.0.1:{port}"
        self.proc = subprocess.Popen(
            [binary, "serve", str(base), "--http", f"127.0.0.1:{port}"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        deadline = time.time() + 60
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"server exited: {self.proc.stdout.read()}")
            try:
                with urllib.request.urlopen(self.url + "/health", timeout=2) as r:
                    self.health = json.load(r)
                    break
            except OSError:
                time.sleep(0.1)
        else:
            raise RuntimeError("server did not start")
        tokens = Path(str(base) + ".tokens").read_text().split("\n")
        self.admin = next(line.split()[1] for line in tokens if line.startswith("admin "))

    def post(self, path: str, body: str, timeout=30):
        req = urllib.request.Request(self.url + path, data=body.encode(), method="POST",
                                     headers={"Authorization": f"Bearer {self.admin}"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.load(r)

    def get_health(self):
        with urllib.request.urlopen(self.url + "/health", timeout=10) as r:
            return json.load(r)

    def kill(self):
        self.proc.send_signal(signal.SIGKILL) if hasattr(signal, "SIGKILL") else self.proc.kill()
        self.proc.wait()


def check(srv: Server, acked: set[int], sent: set[int]) -> int:
    out = srv.post("/sql", f"SELECT series_id, COUNT(*), SUM(val) FROM t WHERE series_id >= {SERIES0} "
                           "GROUP BY series_id ORDER BY series_id")
    present = {}
    for sid, cnt, s in out["rows"]:
        present[int(sid) - SERIES0] = (int(cnt), float(s))
    for b in acked:
        assert b in present, f"acknowledged batch {b} lost"
    for b, (cnt, s) in present.items():
        assert b in sent, f"batch {b} was never sent"
        assert cnt == batch_rows(b), f"batch {b}: {cnt} of {batch_rows(b)} rows (torn batch)"
        assert abs(s - batch_sum(b)) < 1e-6 * max(1.0, batch_sum(b)), f"batch {b}: sum {s} != {batch_sum(b)}"
    rows = sum(c for c, _ in present.values())
    h = srv.get_health()
    total = int(srv.post("/sql", "SELECT COUNT(*) FROM t")["rows"][0][0])
    assert h["rows"] == total, f"/health rows {h['rows']} != SQL {total}"
    assert h["durable"] is True and h["default_table"] == "t"
    return rows


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--iters", type=int, default=20)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--scale", type=int, default=1)
    args = ap.parse_args()
    global SCALE
    SCALE = args.scale
    rnd = random.Random(args.seed)
    binary = find_binary()
    tmp = Path(tempfile.mkdtemp(prefix="speedydb_live_crash_"))
    try:
        base = tmp / "base.spdb"
        n = 10_000
        ids = np.arange(n, dtype=np.uint32)
        write_spdb(base, 1000 + ids // 10, ids % 100, ids % 64, (ids % 997).astype(np.float32))
        acked: set[int] = set()
        sent: set[int] = set()
        next_b = [0]
        lock = threading.Lock()
        port = free_port()
        for it in range(args.iters):
            srv = Server(binary, base, port)
            rows = check(srv, acked, sent)
            stop = threading.Event()

            def client():
                while not stop.is_set():
                    with lock:
                        b = next_b[0]
                        next_b[0] += 1
                        sent.add(b)
                    try:
                        srv.post("/ingest", batch_body(b), timeout=10)
                    except Exception:
                        return  # server killed mid-request: not acknowledged
                    with lock:
                        acked.add(b)

            threads = [threading.Thread(target=client) for _ in range(2)]
            for t in threads:
                t.start()
            time.sleep(rnd.uniform(0.05, 1.5))
            srv.kill()
            stop.set()
            for t in threads:
                t.join()
            print(f"iter {it + 1}/{args.iters}: {rows} live rows recovered and checked; "
                  f"{len(acked)} batches acknowledged so far", flush=True)
        srv = Server(binary, base, port)
        rows = check(srv, acked, sent)
        srv.kill()
        print(f"PASS: {args.iters} kills, {len(acked)} acknowledged batches, {rows} live rows, all present and whole")
        return 0
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
