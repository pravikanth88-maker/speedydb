#!/usr/bin/env python3
"""
General-table durability test: SIGKILL `speedydb serve` while clients POST rows to a general
table (strings, nanosecond timestamps, two value columns), restart, check.

The server runs with small fold and merge thresholds, so kills land before, during and after
folds (Vortex part + .dash file + MANIFEST + WAL pruning) and merges. Each iteration:
  1. Start the server; the table `g` is created on the first start and reopened after.
  2. Two clients send CSV batches. Batch b has `1 + b % 300` (x scale) rows with
     batch = b, ts = 1e18 + b * 1e6 + row, sym = "S<row % 7>", price = row * 0.5, size = row,
     note = "b<b>", cost and fee two decimals made of the row number. A batch counts as acknowledged only after a 200 response; a 503 (busy) is
     retried.
  3. SIGKILL at a random moment, restart, and read back through SQL (`POST /sql`):
       - every acknowledged batch is present, complete, with the right SUM(price), SUM(size)
         (durability); every present batch is complete (atomicity) and was sent;
       - the index agrees: /t/g/info rows == SQL rows, and /t/g/agg totals == SQL totals.
SIGKILL keeps the OS page cache, so this does not simulate power loss.

    python tests/gtable_crash_test.py --iters 20
    python tests/gtable_crash_test.py --iters 10 --scale 100
"""
from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from decimal import Decimal, getcontext
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from spdb_testutil import find_binary, write_spdb  # noqa: E402

SCALE = 1
getcontext().prec = 60
TS0 = 10**18
# cost and fee: decimals stored as 64-bit and as 128-bit whole numbers
CREATE = ("CREATE TABLE g (batch BIGINT, ts TIMESTAMP, sym TEXT, price DOUBLE, size BIGINT, note TEXT, cost DECIMAL(18,2), fee DECIMAL(38,6)) "
          "WITH (time = 'ts', value = 'price,size,cost', group = 'sym,note')")


# a second table with list columns (CSV has no lists): batches written by SQL INSERT
CREATE_LISTS = ("CREATE TABLE h (batch BIGINT, ts TIMESTAMP, sym TEXT, id BIGINT, tags TEXT[], nums BIGINT[], prices DECIMAL(18,2)[]) "
                "WITH (time = 'ts', value = 'id', group = 'sym')")


def insert_lists(b: int) -> str:
    n = batch_rows(b)
    return (f"INSERT INTO h SELECT {b}, to_timestamp_nanos({TS0 + b * 1_000_000} + value), 'S' || (value % 7), value, "
            f"CASE WHEN value % 4 = 0 THEN NULL WHEN value % 4 = 1 THEN [] ELSE ['b{b}', 'x' || value] END, [value, NULL, {b}], "
            f"[value::DECIMAL(18,2) / 4] FROM generate_series(0, {n - 1})")


def check_lists(srv, acked: set[int], sent: set[int]) -> int:
    out = srv.req("POST", "/sql", "SELECT batch, COUNT(*), COUNT(tags), COUNT(tags[1]), COUNT(DISTINCT tags[1]), MIN(tags[1]), SUM(nums[1]), COUNT(nums[2]), "
                                  "SUM(nums[3]), SUM(prices[1]), SUM(CASE WHEN tags[2] = 'x' || id THEN 1 ELSE 0 END) FROM h GROUP BY batch")
    present = {int(r[0]): r[1:] for r in out["rows"]}
    assert acked <= present.keys() <= sent, f"list batches: lost {acked - present.keys()}, never sent {present.keys() - sent}"
    for b, r in present.items():
        n = batch_rows(b)
        some = sum(1 for i in range(n) if i % 4 >= 2)
        total = n * (n - 1) // 2
        want = [n, n - (n + 3) // 4, some, min(some, 1), f"b{b}" if some else None, total, 0, n * b]
        assert [x if x is None or isinstance(x, str) else int(x) for x in r[:8]] == want, f"list batch {b}: {r} != {want}"
        assert abs(float(r[8]) - total / 4) < 0.01 * n and int(r[9]) == some, f"list batch {b}: {r}"
    return sum(int(r[0]) for r in present.values())


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def batch_rows(b: int) -> int:
    return 1 + (b % 300) * SCALE


def fee(i: int) -> str:
    return "" if i % 5 == 0 else f"-{i}000000000000000000000.000001"


def batch_body(b: int) -> str:
    return "\n".join(f"{b},{TS0 + b * 1_000_000 + i},S{i % 7},{i * 0.5},{i},b{b},{i}.07,{fee(i)}" for i in range(batch_rows(b))) + "\n"


def batch_sums(b: int) -> tuple[float, int]:
    n = batch_rows(b)
    return 0.5 * n * (n - 1) / 2, n * (n - 1) // 2


class Server:
    def __init__(self, binary: str, base: Path, data: Path, port: int, extra: list[str] | None = None, env_extra: dict | None = None):
        self.url = f"http://127.0.0.1:{port}"
        env = {"SPEEDYDB_FOLD_ROWS": str(2000 * SCALE), "SPEEDYDB_MERGE_SMALL_ROWS": str(20_000 * SCALE),
               "SPEEDYDB_MAX_TAIL_ROWS": str(200_000 * SCALE), "PATH": "/usr/bin:/bin"}
        import os
        env = {**os.environ, **env, **(env_extra or {})}
        self.proc = subprocess.Popen(
            [binary, "serve", str(base), "--http", f"127.0.0.1:{port}", "--memory-live", "--data-dir", str(data), *(extra or [])],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env,
        )
        deadline = time.time() + 60
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"server exited: {self.proc.stdout.read()}")
            try:
                with urllib.request.urlopen(self.url + "/health", timeout=2):
                    break
            except OSError:
                time.sleep(0.1)
        else:
            raise RuntimeError("server did not start")
        tokens = Path(str(base) + ".tokens").read_text().split("\n")
        self.admin = next(line.split()[1] for line in tokens if line.startswith("admin "))

    def req(self, method: str, path: str, body: str | None = None, timeout=30):
        req = urllib.request.Request(self.url + path, data=body.encode() if body is not None else None, method=method,
                                     headers={"Authorization": f"Bearer {self.admin}"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.load(r, parse_float=Decimal)  # decimals digit for digit

    def kill(self):
        self.proc.send_signal(signal.SIGKILL) if hasattr(signal, "SIGKILL") else self.proc.kill()
        self.proc.wait()


def check(srv: Server, acked: set[int], sent: set[int]) -> int:
    out = srv.req("POST", "/sql", "SELECT batch, COUNT(*), SUM(price), SUM(size), COUNT(DISTINCT note), MIN(note), SUM(cost), SUM(fee), COUNT(fee) FROM g GROUP BY batch ORDER BY batch")
    present = {int(r[0]): r[1:] for r in out["rows"]}
    for b in acked:
        assert b in present, f"acknowledged batch {b} lost"
    tot_rows, tot_price = 0, 0.0
    for b, (cnt, sp, ss, nd, note, cost, fees, nfee) in present.items():
        assert b in sent, f"batch {b} was never sent"
        cnt = int(cnt)
        assert cnt == batch_rows(b), f"batch {b}: {cnt} of {batch_rows(b)} rows (torn batch)"
        wp, ws = batch_sums(b)
        assert abs(float(sp) - wp) < 1e-6 * max(1.0, wp) and int(ss) == ws, f"batch {b}: sums {sp},{ss} != {wp},{ws}"
        assert int(nd) == 1 and note == f"b{b}", f"batch {b}: note column {nd} {note}"
        nf = sum(1 for i in range(cnt) if i % 5)
        assert Decimal(str(cost)) == ws + Decimal("0.07") * cnt, f"batch {b}: cost {cost}"
        assert int(nfee) == nf and (nf == 0 or Decimal(str(fees)) == -(sum(i for i in range(cnt) if i % 5) * 10**21 + nf * Decimal("0.000001"))), f"batch {b}: fee {fees}"
        tot_rows += cnt
        tot_price += wp
    info = srv.req("GET", "/t/g/info")
    assert info["rows"] == tot_rows, f"/t/g/info rows {info['rows']} != SQL {tot_rows}"
    agg = srv.req("GET", "/t/g/agg?v=price")
    cnt = sum(c[2] for c in agg["cells"])
    s = float(sum(c[3] for c in agg["cells"] if c[3] is not None))
    assert cnt == tot_rows and abs(s - tot_price) < 1e-6 * max(1.0, tot_price), f"index totals {cnt},{s} != SQL {tot_rows},{tot_price}"
    return tot_rows


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--iters", type=int, default=20)
    ap.add_argument("--seed", type=int, default=11)
    ap.add_argument("--scale", type=int, default=1)
    args = ap.parse_args()
    global SCALE
    SCALE = args.scale
    rnd = random.Random(args.seed)
    binary = find_binary()
    tmp = Path(tempfile.mkdtemp(prefix="speedydb_gtable_crash_"))
    try:
        base = tmp / "base.spdb"
        ids = np.arange(1000, dtype=np.uint32)
        write_spdb(base, 1000 + ids, ids, ids % 64, ids.astype(np.float32))
        data = tmp / "data"
        acked: set[int] = set()
        sent: set[int] = set()
        lacked: set[int] = set()
        lsent: set[int] = set()
        next_b = [0]
        lock = threading.Lock()
        port = free_port()
        folds = merges = 0
        for it in range(args.iters):
            srv = Server(binary, base, data, port)
            if it == 0:
                srv.req("POST", "/sql", CREATE)
                srv.req("POST", "/sql", CREATE_LISTS)
            rows = check(srv, acked, sent)
            check_lists(srv, lacked, lsent)
            info = srv.req("GET", "/t/g/info")
            stop = threading.Event()

            def client():
                while not stop.is_set():
                    with lock:
                        b = next_b[0]
                        next_b[0] += 1
                        sent.add(b)
                    while True:
                        try:
                            srv.req("POST", "/t/g/ingest", batch_body(b), timeout=10)
                            break
                        except urllib.error.HTTPError as e:
                            if e.code == 503 and not stop.is_set():
                                time.sleep(0.01)
                                continue
                            return
                        except Exception:
                            return  # server killed mid-request: not acknowledged
                    with lock:
                        acked.add(b)

            def lists():
                while not stop.is_set():
                    b = len(lsent)
                    lsent.add(b)
                    try:
                        srv.req("POST", "/sql", insert_lists(b), timeout=10)
                        lacked.add(b)
                    except urllib.error.HTTPError as e:
                        if e.code != 503:
                            errors.append(e.read().decode()[:300])
                        time.sleep(0.01)
                    except Exception:
                        return  # server killed mid-request: not acknowledged

            errors: list[str] = []
            threads = [threading.Thread(target=client) for _ in range(2)] + [threading.Thread(target=lists)]
            for t in threads:
                t.start()
            time.sleep(rnd.uniform(0.05, 1.5))
            try:
                i2 = srv.req("GET", "/t/g/info", timeout=2)
                folds, merges = folds + i2["folds"], merges + i2["merges"]
            except Exception:
                pass
            srv.kill()
            stop.set()
            for t in threads:
                t.join()
            assert not errors, f"list inserts refused: {errors[0]}"
            print(f"iter {it + 1}/{args.iters}: {rows} rows recovered and checked ({info['parts']} parts, "
                  f"{info['tail_rows']} tail rows at start); {len(acked)} batches acknowledged so far", flush=True)
        srv = Server(binary, base, data, port)
        rows = check(srv, acked, sent)
        lrows = check_lists(srv, lacked, lsent)
        info = srv.req("GET", "/t/g/info")
        srv.kill()
        # the parts written are SPB, or Vortex when asked for (the switch reached the server)
        want = ".vortex" if os.environ.get("SPEEDYDB_PART_FORMAT", "").lower() == "vortex" else ".spb"
        kinds = sorted({f.suffix for f in tmp.rglob("part-*") if f.suffix in (".spb", ".vortex")})
        if kinds not in ([], [want]):
            print(f"FAIL: part files {kinds}, expected {want}")
            return 1
        print(f"part files: {kinds or 'none'}")
        print(f"PASS: {args.iters} kills, {len(acked)} acknowledged batches, {rows} rows in {info['parts']} parts "
              f"+ {info['tail_rows']} tail rows, all present and whole; {len(lacked)} batches with lists, {lrows} rows (seen during runs: {folds} folds, {merges} merges)")
        return 0
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
