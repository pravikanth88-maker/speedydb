"""
SpeedyDB v0.4 Benchmark — ACID control plane + Epoch Cache + Tiering plan + DBSP Delta Cube +
per-series AI/ML features. Runs against data_bls.spdb (create it with bench_compare.py).
"""

import os
import struct
import tempfile
import time
from pathlib import Path
import numpy as np
from speedydb_core import (
    AcidControlPlane,
    EpochLRUCache,
    IncrementalCubeEngine,
    TierBudgetsMB,
    TieredStorageManager,
    build_ml_features_arrow,
)

SPDB_PATH = Path("data_bls.spdb")


def load_spdb(path: Path):
    with open(path, "rb") as f:
        assert f.read(8) == b"SPDB0001"
        n, _sc, zc = struct.unpack("<QII", f.read(16))
        f.seek(zc * 32, 1)
        ts = np.fromfile(f, dtype=np.uint32, count=n)
        series = np.fromfile(f, dtype=np.uint32, count=n)
        region = np.fromfile(f, dtype=np.uint32, count=n)
        val = np.fromfile(f, dtype=np.float32, count=n)
    return n, ts, series, region, val


def main():
    if not SPDB_PATH.exists():
        print("data_bls.spdb missing — run python bench_compare.py first.")
        return

    n, ts, series, region, val = load_spdb(SPDB_PATH)
    print("==================================================================")
    print(f"  SpeedyDB v0.4 Core Engine Benchmark ({n:,} base rows)")
    print("==================================================================")

    # 1. ACID control plane on a real file (WAL + synchronous=FULL), not ':memory:'
    with tempfile.TemporaryDirectory() as tmp, AcidControlPlane(os.path.join(tmp, "control.db")) as acid:
        t0 = time.perf_counter()
        acid.create_user("demo", "demo-pass-123", role="admin")
        t_user = time.perf_counter()
        ok_good = acid.verify_user("demo", "demo-pass-123")
        ok_bad = acid.verify_user("demo", "wrong-pass")
        ok_missing = acid.verify_user("nobody", "x")
        t_auth = time.perf_counter()
        assert ok_good and not ok_bad and not ok_missing
        ep1 = acid.commit_part("part_0001", "bls", "VRAM", n, 62 * 1024 * 1024, int(ts.min()), int(ts.max()))
        t_commit = time.perf_counter()
        print(
            f"[ACID]     durable={acid.durable} | PBKDF2 x{acid.iterations:,}: create {1e3*(t_user-t0):.0f} ms, "
            f"3 verifies {1e3*(t_auth-t_user):.0f} ms (unknown user costs the same) | "
            f"fsync'd commit -> epoch={ep1} in {1e3*(t_commit-t_auth):.1f} ms"
        )

        # 2. Tiering plan (hits per MB)
        tier_mgr = TieredStorageManager(TierBudgetsMB(vram_mb=6000, ram_mb=20000, nvme_mb=40000))
        plan = tier_mgr.recommend_placement([
            ("bls_2026_hot", 4_500, 920),
            ("bls_2025_warm", 12_000, 410),
            ("bls_2020_2024", 35_000, 80),
            ("bls_archive_1990s", 120_000, 3),
        ])
        print(f"[Tiering]  Placement plan (plan only, nothing is moved yet): {plan}")

        # 3. DBSP incremental cube: delta cost scales with the delta, not the history
        cube = IncrementalCubeEngine.for_range(int(ts.min()), int(ts.max()))
        t_full = time.perf_counter()
        cube.apply_delta(ts, region, val, sign=1)
        full_ms = (time.perf_counter() - t_full) * 1000.0
        print(f"[Cube]     Initial {n:,}-row cube build:   {full_ms:>8.2f} ms")

        rng = np.random.default_rng(7)
        d_n = 10_000
        d_ts = np.full(d_n, int(ts.max()), dtype=np.uint32)
        d_reg = rng.integers(0, 64, size=d_n, dtype=np.uint32)
        d_val = (150.0 + rng.random(d_n, dtype=np.float32) * 20.0).astype(np.float32)

        t_d = time.perf_counter()
        cube.apply_delta(d_ts, d_reg, d_val, sign=1)
        delta_ms = (time.perf_counter() - t_d) * 1000.0
        ep2 = acid.commit_part("part_0002_delta", "bls", "NVME", d_n, d_n * 16, int(ts.max()), int(ts.max()))
        print(
            f"[DBSP]     +{d_n:,}-row delta update:      {delta_ms:>8.3f} ms "
            f"(cost ~ delta size: {d_n:,} vs {n:,} rows) | epoch={ep2}"
        )

        cube.apply_delta(d_ts, d_reg, d_val, sign=-1)
        assert cube.row_count == n, "Retract mismatch!"
        print(f"[DBSP]     Retract restored row_count to {cube.row_count:,} | clamped rows: {cube.clamped_rows}")

    # 4. Epoch-versioned LRU cache
    cache = EpochLRUCache(max_entries=256)
    cache.set(ep1, ("cube", "band8", "year8"), cube.cube_sums)
    assert cache.get(ep1, ("cube", "band8", "year8")) is not None  # hit
    assert cache.get(ep2, ("cube", "band8", "year8")) is None      # new epoch -> miss
    t_c = time.perf_counter()
    for _ in range(10_000):
        cache.get(ep1, ("cube", "band8", "year8"))
    hit_us = ((time.perf_counter() - t_c) * 1e6) / 10_000
    print(f"[Cache]    Epoch LRU hit (in-process dict lookup): {hit_us:.3f} us | stale epoch -> miss: OK")

    # 5. Per-series ML features -> Arrow
    t_ml = time.perf_counter()
    arrow_tbl = build_ml_features_arrow(ts, val, series=series, window=24)
    ml_ms = (time.perf_counter() - t_ml) * 1000.0
    print(
        f"[AI/ML]    {n:,} rows, per-series lag1 + pct + MA24 -> Arrow ({arrow_tbl.num_columns} cols): "
        f"{ml_ms:>8.1f} ms ({n/(ml_ms/1000)/1e6:.1f}M rows/s)"
    )
    print("==================================================================")


if __name__ == "__main__":
    main()
