"""Unit tests for speedydb_core.py (the v0.3 bugs found in review, each pinned by a test)."""

import os
import threading

import numpy as np
import pandas as pd
import pytest

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from speedydb_core import (  # noqa: E402
    AcidControlPlane,
    EpochLRUCache,
    IncrementalCubeEngine,
    TierBudgetsMB,
    TieredStorageManager,
    build_ml_features_arrow,
)


# ---------------- ML features ----------------
def pandas_reference(ts, val, series, window):
    df = pd.DataFrame({"ts": ts, "val": val.astype(np.float64), "series": series})
    df["_i"] = np.arange(len(df))
    df = df.sort_values(["series", "ts"], kind="stable")
    g = df.groupby("series")["val"]
    df["lag1"] = g.shift(1)
    df["pct"] = np.where(df["lag1"] == 0, np.nan, (df["val"] - df["lag1"]) / df["lag1"])
    roll = g.rolling(window, min_periods=1).mean().reset_index(level=0, drop=True)
    pos = df.groupby("series").cumcount()
    df["roll"] = np.where(pos >= window - 1, roll, np.nan)
    return df.sort_values("_i")


def test_features_are_per_series_on_interleaved_rows():
    rng = np.random.default_rng(0)
    n = 5_000
    series = np.arange(n) % 37                      # interleaved like the BLS data
    ts = (np.arange(n) // 37).astype(np.uint32)
    val = rng.normal(100, 10, n).astype(np.float32)
    val[rng.integers(0, n, 40)] = np.nan
    t = build_ml_features_arrow(ts, val, series=series, window=5)
    ref = pandas_reference(ts, val, series, 5)
    for col, rcol in (("lag1", "lag1"), ("pct_change", "pct"), ("roll_mean_5", "roll")):
        np.testing.assert_allclose(
            t.column(col).to_numpy(zero_copy_only=False).astype(np.float64),
            ref[rcol].to_numpy(), rtol=1e-5, atol=1e-6, equal_nan=True, err_msg=col,
        )


def test_lag_never_crosses_series():
    series = np.array([0, 1, 0, 1, 0, 1])
    ts = np.array([1, 1, 2, 2, 3, 3], np.uint32)
    val = np.array([10, 99, 11, 98, 12, 97], np.float32)
    lag = build_ml_features_arrow(ts, val, series=series, window=2).column("lag1").to_numpy(zero_copy_only=False)
    np.testing.assert_array_equal(lag, [np.nan, np.nan, 10, 99, 11, 98])


def test_single_nan_does_not_poison_rolling_mean():
    val = np.ones(10, np.float32)
    val[2] = np.nan
    roll = build_ml_features_arrow(np.arange(10, dtype=np.uint32), val, window=3).column("roll_mean_3")
    out = roll.to_numpy(zero_copy_only=False)
    assert np.all(out[2:] == 1.0), out  # v0.3: every value after the NaN became NaN


def test_empty_input():
    t = build_ml_features_arrow(np.array([], np.uint32), np.array([], np.float32))
    assert t.num_rows == 0


# ---------------- Incremental cube ----------------
def test_retracting_missing_rows_is_rejected_and_state_unchanged():
    c = IncrementalCubeEngine()
    c.apply_delta(np.array([15_000], np.uint32), np.array([2], np.uint32), np.array([5.0], np.float32))
    with pytest.raises(ValueError):
        c.apply_delta(np.array([15_000], np.uint32), np.array([3], np.uint32), np.array([5.0], np.float32), sign=-1)
    assert c.row_count == 1 and c.reg_counts.min() == 0


def test_cube_buckets_follow_data_and_report_clamping():
    c = IncrementalCubeEngine.for_range(20_000, 20_799)  # real-ish dates, not day 10,000
    c.apply_delta(np.array([20_000, 20_799, 30_000], np.uint32), np.zeros(3, np.uint32), np.ones(3, np.float32))
    assert c.cube_counts[0, 0] == 1 and c.cube_counts[0, 7] == 2
    assert c.clamped_rows == 1


def test_region_ids_above_63_are_rejected():
    with pytest.raises(ValueError):
        IncrementalCubeEngine().apply_delta(np.array([1], np.uint32), np.array([64], np.uint32), np.array([1.0], np.float32))


# ---------------- ACID control plane ----------------
def test_control_plane_is_durable_threadsafe_and_bumps_epoch(tmp_path):
    a = AcidControlPlane(str(tmp_path / "c.db"), pbkdf2_iterations=1_000)
    assert a.durable
    a.create_user("u", "pw")
    assert a.verify_user("u", "pw") and not a.verify_user("u", "nope") and not a.verify_user("ghost", "pw")
    errors = []

    def worker(i):
        try:
            a.commit_part(f"p{i}", "d", "RAM", 1, 1, 0, 0)
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert a.get_epoch() == 21
    assert not AcidControlPlane(":memory:", pbkdf2_iterations=1_000).durable


# ---------------- Cache & tiering ----------------
def test_cache_hit_on_cached_none_and_epoch_isolation():
    c = EpochLRUCache()
    c.set(1, ("k",), None)
    sentinel = object()
    assert c.get(1, ("k",), default=sentinel) is None and c.hits == 1
    assert c.get(2, ("k",), default=sentinel) is sentinel
    assert c.evict_older_than(2) == 1


def test_tiering_ranks_by_hits_per_mb():
    plan = TieredStorageManager(TierBudgetsMB(vram_mb=6000, ram_mb=1, nvme_mb=1)).recommend_placement(
        [("huge", 5_900, 1_000)] + [(f"s{i}", 100, 999) for i in range(50)]
    )
    assert plan["huge"] != "VRAM"
    assert sum(v == "VRAM" for v in plan.values()) == 50
