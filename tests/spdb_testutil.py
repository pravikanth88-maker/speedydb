"""Shared helpers for the SpeedyDB test-suite: write .spdb files and locate the binary."""

import os
import shutil
import struct
import zlib
from pathlib import Path

import numpy as np

GRANULE = 8192
ROOT = Path(__file__).resolve().parent.parent


def build_zones(ts, series, val):
    n = len(ts)
    zc = (n + GRANULE - 1) // GRANULE
    zones = np.zeros((zc, 8), dtype=np.uint32)
    for z in range(zc):
        s, e = z * GRANULE, min((z + 1) * GRANULE, n)
        v = val[s:e]
        finite = v[~np.isnan(v)]
        vmin = np.float32(finite.min()) if len(finite) else np.float32(np.inf)
        vmax = np.float32(finite.max()) if len(finite) else np.float32(-np.inf)
        zones[z] = [ts[s:e].min(), ts[s:e].max(), vmin.view(np.uint32), vmax.view(np.uint32),
                    s, e - s, series[s:e].min(), series[s:e].max()]
    return zones


def write_spdb(path, ts, series, region, val, series_count=None, footer=True):
    ts = np.ascontiguousarray(ts, dtype=np.uint32)
    series = np.ascontiguousarray(series, dtype=np.uint32)
    region = np.ascontiguousarray(region, dtype=np.uint32)
    val = np.ascontiguousarray(val, dtype=np.float32)
    zones = build_zones(ts, series, val)
    sc = int(series.max()) + 1 if series_count is None and len(series) else (series_count or 0)
    parts = [b"SPDB0001", struct.pack("<QII", len(ts), sc, len(zones)), zones.tobytes(),
             ts.tobytes(), series.tobytes(), region.tobytes(), val.tobytes()]
    crc = 0
    for b in parts:
        crc = zlib.crc32(b, crc)
    with open(path, "wb") as f:
        for b in parts:
            f.write(b)
        if footer:
            f.write(b"SPDBCRC1" + struct.pack("<II", crc, 0))


def find_binary():
    env = os.environ.get("SPEEDYDB_BIN")
    if env:
        return env
    candidates = [
        ROOT / "target" / "release" / "speedydb.exe",
        ROOT / "target" / "release" / "speedydb",
        Path(os.environ.get("CARGO_TARGET_DIR", "/nonexistent")) / "release" / "speedydb.exe",
        Path(os.environ.get("CARGO_TARGET_DIR", "/nonexistent")) / "release" / "speedydb",
    ]
    for c in candidates:
        if c.exists():
            return str(c)
    return shutil.which("speedydb")


def speedydb_sql(binary, spdb_path, queries, extra=()):
    """Runs `queries` through `speedydb sql-batch <file.spdb>` (the file is served as general
    table `t`, imported next to it on first use); one JSON answer per query."""
    import json
    import subprocess
    proc = subprocess.run([binary, "sql-batch", str(spdb_path), *extra], input="\n".join(queries) + "\n",
                          capture_output=True, text=True, timeout=1800)
    assert proc.returncode == 0, proc.stderr
    out = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
    assert len(out) == len(queries), (len(out), len(queries), proc.stderr[-2000:])
    return out


def rows_match(got, want, rel=1e-9):
    """Same rows in the same order; integers exact, floats within `rel` (NaN equals NaN)."""
    import math
    if len(got) != len(want):
        return False
    for rg, rw in zip(got, want):
        if len(rg) != len(rw):
            return False
        for x, y in zip(rg, rw):
            if x is None or y is None:
                if x is not y:
                    return False
                continue
            x, y = (float(x), float(y)) if isinstance(x, (int, float, str)) and isinstance(y, (int, float)) else (x, y)
            if isinstance(x, float) and isinstance(y, float):
                if math.isnan(x) or math.isnan(y):
                    if not (math.isnan(x) and math.isnan(y)):
                        return False
                elif not math.isclose(x, y, rel_tol=rel, abs_tol=1e-9):
                    return False
            elif x != y:
                return False
    return True
