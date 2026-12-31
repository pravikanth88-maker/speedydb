"""
Phase 0.5 importer differential tests.
Imports synthetic, unsorted, and real-schema-shaped local Parquet/CSV fixtures
through tools/import_dataset.py and verifies SpeedyDB agrees with DuckDB native
on BOTH COUNT (exact) and SUM (rel err < 1e-9 of bin absolute mass).
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).parent))
from spdb_testutil import find_binary, rows_match, speedydb_sql  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
IMPORTER = ROOT / "tools" / "import_dataset.py"
BIN = Path(find_binary() or ROOT / "target" / "release" / "speedydb")


def _run_importer(args: list[str]):
    res = subprocess.run([sys.executable, str(IMPORTER), *args], capture_output=True, text=True, check=True)
    return res.stdout


def _verify_against_duckdb(spdb: Path, duck: Path, queries: list[dict]):
    """Each query's per-region COUNT and SUM through SpeedyDB (the .spdb served as general
    table `t`) equal DuckDB's on its native copy (`mapped`)."""
    pairs = []
    for q in queries:
        where = f"ts >= {q['ts_lo']} AND ts <= {q['ts_hi']} AND val >= CAST({float(q['val_min'])!r} AS FLOAT)"
        sql = f"SELECT region_id, COUNT(*), SUM(CAST(val AS DOUBLE)) FROM {{}} WHERE {where} GROUP BY region_id ORDER BY region_id"
        pairs.append((sql.format("t"), sql.format("mapped")))
    got = speedydb_sql(str(BIN), spdb, [p[0] for p in pairs])
    con = duckdb.connect(str(duck), read_only=True)
    for (q, dq), g in zip(pairs, got):
        want = [list(r) for r in con.execute(dq).fetchall()]
        assert "error" not in g, f"{q}: {g}"
        assert rows_match(g["rows"], want), f"{q}\n  duckdb: {want[:4]}\n  speedydb: {g['rows'][:4]}"
    con.close()


def test_import_synthetic_sorted_and_unsorted(tmp_path: Path):
    for unsorted in (False, True):
        suffix = "unsorted" if unsorted else "sorted"
        spdb = tmp_path / f"syn_{suffix}.spdb"
        cmd = ["--dataset", "synthetic", "--out", str(spdb), "--limit", "50000"]
        if unsorted:
            cmd.append("--unsorted")
        _run_importer(cmd)
        assert spdb.exists()
        assert spdb.with_suffix(".duckdb").exists()
        queries = [
            {"name": "full", "ts_lo": 0, "ts_hi": 40000, "val_min": -1e6, "row_dim": 0, "col_dim": 0},
            {"name": "slice", "ts_lo": 12000, "ts_hi": 14000, "val_min": 90.0, "row_dim": 1, "col_dim": 1},
        ]
        _verify_against_duckdb(spdb, spdb.with_suffix(".duckdb"), queries)


def test_import_nyc_taxi_schema_with_dirty_rows(tmp_path: Path):
    import datetime as dt

    raw = tmp_path / "taxi"
    raw.mkdir()
    tbl = pa.table({
        "tpep_pickup_datetime": [
            dt.datetime(2023, 1, 1, 8, 0),
            dt.datetime(2023, 1, 2, 9, 0),
            dt.datetime(1969, 12, 31, 23, 0),  # pre-epoch: must be dropped & reported
            dt.datetime(2023, 1, 3, 10, 0),
            dt.datetime(2023, 1, 4, 11, 0),
        ],
        "PULocationID": [10, 20, 30, 40, 50],
        "DOLocationID": [1, 65, 3, 127, None],
        "fare_amount": [15.5, -10.0, 99.0, float("nan"), 42.25],
    })
    pq.write_table(tbl, raw / "yellow_tripdata_2023-01.parquet")

    spdb = tmp_path / "taxi.spdb"
    out = _run_importer(["--dataset", "nyc_taxi", "--src", str(raw), "--out", str(spdb)])
    assert "dropped_pre_epoch=1" in out

    queries = [
        {"name": "all_fares", "ts_lo": 0, "ts_hi": 40000, "val_min": -1e6, "row_dim": 0, "col_dim": 0},
        {"name": "positive_only", "ts_lo": 0, "ts_hi": 40000, "val_min": 0.0, "row_dim": 2, "col_dim": 2},
    ]
    _verify_against_duckdb(spdb, spdb.with_suffix(".duckdb"), queries)


def test_import_ghcn_negative_temps(tmp_path: Path):
    raw = tmp_path / "ghcn"
    raw.mkdir()
    (raw / "2023.csv").write_text(
        "USW00014732,20230101,TMAX,-45,,,N,0830\n"
        "USW00014732,20230101,TMIN,-120,,,N,0830\n"  # filtered out (not TMAX)
        "CA006158350,20230102,TMAX,120,,,N,0700\n"
        "NO000001234,16991231,TMAX,-10,,,N,0700\n"   # pre-1700 epoch: dropped
    )
    spdb = tmp_path / "ghcn.spdb"
    out = _run_importer(["--dataset", "ghcn", "--src", str(raw), "--out", str(spdb)])
    assert "dropped_pre_epoch=1" in out
    con = duckdb.connect(str(spdb.with_suffix(".duckdb")), read_only=True)
    assert con.execute("SELECT COUNT(*) FROM mapped").fetchone()[0] == 2
    con.close()
    _verify_against_duckdb(
        spdb,
        spdb.with_suffix(".duckdb"),
        [{"name": "all_tmax", "ts_lo": 0, "ts_hi": 200000, "val_min": -1000.0, "row_dim": 0, "col_dim": 0}],
    )
