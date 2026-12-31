"""N4: SQL answers are the same with the GPU path required and with it off.

Runs wherever wgpu finds an adapter; in Docker that is lavapipe, a software rasterizer, so this
checks correctness only (`SPEEDYDB_GPU_ALLOW_SOFTWARE=1`). Skipped without any adapter."""
from __future__ import annotations

import json
import shutil
import sys
import tempfile
import urllib.request
from pathlib import Path

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from gtable_crash_test import Server, free_port  # noqa: E402
from spdb_testutil import find_binary, write_spdb  # noqa: E402

SCHEMA = "ts:ts_ns,sym:str,price:f64,size:i64,note:str"
T0 = 10**18


def rows(n0: int, n: int) -> str:
    out = []
    for i in range(n0, n0 + n):
        price = "NaN" if i % 389 == 0 else f"{(100 + (i * 37) % 1000 * 0.25) * (-1 if i % 5 == 0 else 1)}"
        out.append(f"{T0 + i * 1000 + (i * 7919 % 13) * 10},S{(i * 31) % 7},{price},{(i * 13) % 500 + 1},n{i % 3}\n")
    return "".join(out)


QUERIES = [
    "SELECT sym, COUNT(*), SUM(price), MIN(price), MAX(price), AVG(size) FROM g GROUP BY sym ORDER BY sym",
    "SELECT sym, COUNT(*), SUM(size), MIN(price), MAX(price) FROM g WHERE ts >= {a} AND ts <= {b} GROUP BY sym ORDER BY sym",
    "SELECT COUNT(*), SUM(price), MIN(price), MAX(price) FROM g WHERE ts BETWEEN {a} AND {b} AND price >= 150",
    "SELECT sym, COUNT(*), SUM(price) FROM g WHERE sym IN ('S1', 'S4') AND ts > {a} GROUP BY sym ORDER BY sym",
    "SELECT date_bin(INTERVAL '7 milliseconds', ts) AS b, COUNT(*), SUM(size), MAX(price) FROM g WHERE ts < {b} GROUP BY b ORDER BY b",
    "SELECT sym, date_bin(INTERVAL '50 milliseconds', ts) AS b, COUNT(*), MIN(price) FROM g GROUP BY sym, b ORDER BY sym, b",
    "SELECT COUNT(*) FROM g WHERE ts BETWEEN {a} AND {b}",
]


def close(x, y) -> bool:
    if x == y:
        return True
    try:
        fx, fy = float(x), float(y)
    except (TypeError, ValueError):
        return False
    return abs(fx - fy) <= 1e-9 * max(abs(fx), 1.0)


def test_gpu_and_cpu_answer_alike():
    tmp = Path(tempfile.mkdtemp(prefix="speedydb_gpu_"))
    servers = []
    try:
        base = tmp / "base.spdb"
        ids = np.arange(100, dtype=np.uint32)
        write_spdb(base, 1000 + ids, ids, ids % 8, ids.astype(np.float32))
        try:
            gpu = Server(find_binary(), base, tmp / "g", free_port(), env_extra={"SPEEDYDB_GPU": "required", "SPEEDYDB_GPU_ALLOW_SOFTWARE": "1"})
        except RuntimeError as e:
            # only a missing adapter skips; any other start-up failure is a failure
            if "no GPU adapter found" in str(e) or "error: SPEEDYDB_GPU=required" in str(e):
                pytest.skip(f"no GPU adapter: {e}")
            raise
        servers.append(gpu)
        cpu = Server(find_binary(), base, tmp / "c", free_port(), env_extra={"SPEEDYDB_GPU": "off"})
        servers.append(cpu)
        n, step = 200_000, 20_000
        for s in servers:
            s.req("POST", "/t/g/create", f"time=ts;value=price,size;group=sym;schema={SCHEMA}")
            for k in range(0, n, step):
                assert s.req("POST", "/t/g/ingest", rows(k, step))["accepted"] == step
        a, b = T0 + 31_000 * 1000 + 7, T0 + 170_000 * 1000 + 3
        for q in QUERIES:
            q = q.format(a=f"arrow_cast({a}, 'Timestamp(Nanosecond, None)')", b=f"arrow_cast({b}, 'Timestamp(Nanosecond, None)')")
            x, y = (s.req("POST", "/sql", q)["rows"] for s in servers)
            assert len(x) == len(y) and len(x) > 0, (q, len(x), len(y))
            for rx, ry in zip(x, y):
                assert all(close(p, r) for p, r in zip(rx, ry)), (q, rx, ry)
        with urllib.request.urlopen(urllib.request.Request(gpu.url + "/metrics", headers={"Authorization": f"Bearer {gpu.admin}"})) as r:
            m = json.load(r)["gpu"]
        assert m["mode"] == "Required" and m["queries"] > 0 and m["fallbacks"] == 0, m
    finally:
        for s in servers:
            s.kill()
        shutil.rmtree(tmp, ignore_errors=True)
