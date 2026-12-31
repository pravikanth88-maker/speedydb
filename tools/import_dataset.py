#!/usr/bin/env python3
"""
SpeedyDB Phase 0.5 — Real-Data Streaming Importer
Uses DuckDB to read Parquet/CSV, map columns onto the 4-column SPDB0001 schema
(see docs/PROJECT_STATUS.md section 8.3), optionally sort out of core, and write:
  1. <out>.spdb    — atomic (tmp + fsync + rename) with zones + SPDBCRC1 footer
  2. <out>.duckdb  — native DuckDB table with the EXACT same mapped rows

Note: --unsorted preserves source order to measure zone-map degradation.
"""

from __future__ import annotations

import argparse
import os
import struct
import sys
import time
import zlib
from pathlib import Path

import duckdb
import numpy as np

MAGIC = b"SPDB0001"
FOOTER_MAGIC = b"SPDBCRC1"
GRANULE = 8192


def peak_rss_mb() -> float:
    if os.name == "nt":
        try:
            import ctypes
            from ctypes import wintypes

            class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("cb", wintypes.DWORD),
                    ("PageFaultCount", wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            pmc = PROCESS_MEMORY_COUNTERS()
            pmc.cb = ctypes.sizeof(pmc)
            handle = ctypes.windll.kernel32.GetCurrentProcess()
            if ctypes.windll.psapi.GetProcessMemoryInfo(handle, ctypes.byref(pmc), pmc.cb):
                return pmc.PeakWorkingSetSize / (1024 * 1024)
        except Exception:
            return -1.0
        return -1.0
    import resource as _res
    return _res.getrusage(_res.RUSAGE_SELF).ru_maxrss / 1024.0


def build_source_sql(dataset: str, src: Path, epoch: str, limit: int | None) -> tuple[str, str]:
    """Returns (raw_mapped_sql, pre_epoch_dropped_sql) using DuckDB SQL."""
    lim = f"LIMIT {int(limit)}" if limit is not None else ""
    if dataset == "nyc_taxi":
        glob = str((src / "*.parquet").as_posix()) if src.is_dir() else src.as_posix()
        base = f"""
            SELECT
                CAST(COALESCE(PULocationID, 0) AS UINTEGER) AS series_id,
                CAST(datediff('day', DATE '{epoch}', CAST(tpep_pickup_datetime AS DATE)) AS BIGINT) AS ts_signed,
                CAST(abs(CAST(COALESCE(DOLocationID, 0) AS BIGINT)) % 64 AS UINTEGER) AS region_id,
                CAST(COALESCE(fare_amount, 0.0) AS FLOAT) AS val
            FROM read_parquet('{glob}', union_by_name=true)
            WHERE tpep_pickup_datetime IS NOT NULL
            {lim}
        """
    elif dataset == "ghcn":
        glob = str((src / "*.csv*").as_posix()) if src.is_dir() else src.as_posix()
        base = f"""
            SELECT
                CAST(hash(column0) % 4294967296 AS UINTEGER) AS series_id,
                CAST(datediff('day', DATE '{epoch}', strptime(CAST(column1 AS VARCHAR), '%Y%m%d')::DATE) AS BIGINT) AS ts_signed,
                CAST(hash(substr(column0, 1, 2)) % 64 AS UINTEGER) AS region_id,
                CAST(column3 AS FLOAT) AS val
            FROM read_csv('{glob}', header=false, delim=',', auto_detect=false, columns={{
                'column0':'VARCHAR','column1':'VARCHAR','column2':'VARCHAR','column3':'DOUBLE',
                'column4':'VARCHAR','column5':'VARCHAR','column6':'VARCHAR','column7':'VARCHAR'
            }}, ignore_errors=true)
            WHERE column2 = 'TMAX' AND column3 IS NOT NULL
            {lim}
        """
    elif dataset == "hits":
        glob = str((src / "*.parquet").as_posix()) if src.is_dir() else src.as_posix()
        base = f"""
            SELECT
                CAST(abs(CAST(COALESCE(CounterID, 0) AS BIGINT)) % 4294967296 AS UINTEGER) AS series_id,
                CAST(EventDate AS BIGINT) AS ts_signed,
                CAST(abs(CAST(COALESCE(RegionID, 0) AS BIGINT)) % 64 AS UINTEGER) AS region_id,
                CAST(COALESCE(ResolutionWidth, 0.0) AS FLOAT) AS val
            FROM read_parquet('{glob}')
            WHERE EventDate IS NOT NULL
            {lim}
        """
    elif dataset == "bls":
        glob = str((src / "*").as_posix()) if src.is_dir() else src.as_posix()
        base = f"""
            SELECT
                CAST(hash(trim(series_id)) % 4294967296 AS UINTEGER) AS series_id,
                CASE
                    WHEN trim(period) LIKE 'M%' AND try_cast(substr(trim(period), 2, 2) AS INTEGER) BETWEEN 1 AND 12
                    THEN CAST(datediff('day', DATE '{epoch}', make_date(CAST(year AS INTEGER), try_cast(substr(trim(period), 2, 2) AS INTEGER), 1)) AS BIGINT)
                    ELSE NULL
                END AS ts_signed,
                CAST(hash(substr(trim(series_id), 4, 2)) % 64 AS UINTEGER) AS region_id,
                try_cast(trim(value) AS FLOAT) AS val
            FROM read_csv('{glob}', delim='\\t', header=true, ignore_errors=true)
            WHERE trim(period) LIKE 'M%' AND try_cast(substr(trim(period), 2, 2) AS INTEGER) BETWEEN 1 AND 12
              AND try_cast(trim(value) AS FLOAT) IS NOT NULL
            {lim}
        """
    elif dataset == "synthetic":
        n = int(limit if limit is not None else 1_000_000)
        base = f"""
            SELECT
                CAST(i % 50000 AS UINTEGER) AS series_id,
                CAST(10000 + (i * 10000) // {max(n, 1)} AS BIGINT) AS ts_signed,
                CAST((i % 50000) % 64 AS UINTEGER) AS region_id,
                CAST(100.0 + ((i % 50000) % 64) * 1.5 + (((i * 2654435761) & 65535) / 65535.0 - 0.5) * 80.0 AS FLOAT) AS val
            FROM range({n}) t(i)
        """
    else:
        raise ValueError(f"Unsupported dataset: {dataset}")

    dropped_sql = f"SELECT COUNT(*) FROM ({base}) WHERE ts_signed < 0 OR ts_signed > 4294967295"
    mapped_sql = f"""
        SELECT
            CAST(ts_signed AS UINTEGER) AS ts,
            series_id,
            region_id,
            val
        FROM ({base})
        WHERE ts_signed >= 0 AND ts_signed <= 4294967295
    """
    return mapped_sql, dropped_sql


def write_spdb_streaming(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    out_path: Path,
) -> tuple[int, int, int]:
    """
    Streams 4 columns from DuckDB table into a pre-sized .spdb file with atomic
    tmp + fsync + rename and an incremental SPDBCRC1 footer.
    Uses bounded RAM (one batch of rows at a time).
    """
    row_count, series_count = con.execute(
        f"SELECT COUNT(*), COUNT(DISTINCT series_id) FROM {table_name}"
    ).fetchone()
    row_count = int(row_count)
    series_count = int(series_count)
    zone_count = (row_count + GRANULE - 1) // GRANULE if row_count > 0 else 0

    header_size = 8 + 8 + 4 + 4
    zones_off = header_size
    ts_off = zones_off + zone_count * 32
    ser_off = ts_off + row_count * 4
    reg_off = ser_off + row_count * 4
    val_off = reg_off + row_count * 4
    body_end = val_off + row_count * 4

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_name(out_path.name + ".tmp")

    zones = np.zeros((zone_count, 8), dtype=np.uint32)
    with open(tmp_path, "wb+") as f:
        f.truncate(body_end)
        f.seek(0)
        f.write(MAGIC)
        f.write(struct.pack("<QII", row_count, series_count, zone_count))

        # Stream in exact multiples of GRANULE so each batch maps cleanly onto zones
        batch_rows = GRANULE * 64  # 524,288 rows per chunk (~8 MiB)
        offset = 0
        rel = con.cursor().sql(f"SELECT ts, series_id, region_id, val FROM {table_name}")
        reader = rel.to_arrow_reader(batch_size=batch_rows)
        for batch in reader:
            n = batch.num_rows
            if n == 0:
                continue
            ts = batch.column(0).to_numpy(zero_copy_only=False).astype(np.uint32, copy=False)
            ser = batch.column(1).to_numpy(zero_copy_only=False).astype(np.uint32, copy=False)
            reg = batch.column(2).to_numpy(zero_copy_only=False).astype(np.uint32, copy=False)
            val = batch.column(3).to_numpy(zero_copy_only=False).astype(np.float32, copy=False)

            if np.any(reg >= 64):
                raise ValueError("region_id >= 64 encountered after mapping")

            f.seek(ts_off + offset * 4)
            f.write(ts.tobytes())
            f.seek(ser_off + offset * 4)
            f.write(ser.tobytes())
            f.seek(reg_off + offset * 4)
            f.write(reg.tobytes())
            f.seek(val_off + offset * 4)
            f.write(val.tobytes())

            # Update granule zone maps
            pos = 0
            while pos < n:
                g_idx = (offset + pos) // GRANULE
                g_end = min(n, ((offset + pos) // GRANULE + 1) * GRANULE - offset)
                gts = ts[pos:g_end]
                gser = ser[pos:g_end]
                gval = val[pos:g_end]
                valid = gval[~np.isnan(gval)]
                vmin = float(valid.min()) if len(valid) else float("inf")
                vmax = float(valid.max()) if len(valid) else float("-inf")
                g_start_abs = g_idx * GRANULE
                g_len = min(GRANULE, row_count - g_start_abs)
                zones[g_idx, 0] = int(gts.min())
                zones[g_idx, 1] = int(gts.max())
                zones[g_idx, 2] = np.float32(vmin).view(np.uint32)
                zones[g_idx, 3] = np.float32(vmax).view(np.uint32)
                zones[g_idx, 4] = g_start_abs
                zones[g_idx, 5] = g_len
                zones[g_idx, 6] = int(gser.min())
                zones[g_idx, 7] = int(gser.max())
                pos = g_end
            offset += n

        # Write finalized zone table
        f.seek(zones_off)
        f.write(zones.tobytes())

        # Streaming CRC32 over the entire body -> append SPDBCRC1 footer
        f.seek(0)
        crc = 0
        remaining = body_end
        while remaining > 0:
            chunk = f.read(min(8 * 1024 * 1024, remaining))
            if not chunk:
                break
            crc = zlib.crc32(chunk, crc)
            remaining -= len(chunk)
        f.seek(body_end)
        f.write(FOOTER_MAGIC)
        f.write(struct.pack("<II", crc & 0xFFFFFFFF, 0))
        f.flush()
        os.fsync(f.fileno())

    os.replace(tmp_path, out_path)
    return row_count, series_count, zone_count


def main():
    ap = argparse.ArgumentParser(description="Import real public datasets into .spdb + native .duckdb")
    ap.add_argument("--dataset", required=True, choices=["nyc_taxi", "ghcn", "hits", "bls", "synthetic"])
    ap.add_argument("--src", type=Path, default=Path("."))
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--epoch", default=None, help="Origin date YYYY-MM-DD (default: 1700-01-01 for ghcn, 1970-01-01 otherwise)")
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--unsorted", action="store_true", help="Keep source order (measure zone-map degradation)")
    ap.add_argument(
        "--sort-order",
        choices=["ts_series", "year_series_ts", "unsorted"],
        default="ts_series",
        help="Row sort order inside .spdb (year_series_ts groups series within each year for better ALP/RLE)",
    )
    ap.add_argument("--temp-dir", type=Path, default=None, help="NVMe directory for DuckDB out-of-core sort spill")
    args = ap.parse_args()

    epoch = args.epoch or ("1700-01-01" if args.dataset == "ghcn" else "1970-01-01")
    duck_path = args.out.with_suffix(".duckdb")
    if duck_path.exists():
        duck_path.unlink()

    t0 = time.perf_counter()
    con = duckdb.connect(str(duck_path))
    if args.temp_dir:
        args.temp_dir.mkdir(parents=True, exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{args.temp_dir.as_posix()}'")

    mapped_sql, dropped_sql = build_source_sql(args.dataset, args.src, epoch, args.limit)
    dropped = int(con.execute(dropped_sql).fetchone()[0])
    sort_mode = "unsorted" if args.unsorted else args.sort_order
    if sort_mode == "unsorted":
        order_clause = ""
    elif sort_mode == "year_series_ts":
        order_clause = "ORDER BY (ts // 365), series_id, ts"
    else:
        order_clause = "ORDER BY ts, series_id"
    con.execute(f"CREATE TABLE mapped AS {mapped_sql} {order_clause}")

    row_count, series_count, zone_count = write_spdb_streaming(con, "mapped", args.out)
    con.close()

    elapsed = time.perf_counter() - t0
    size_mb = args.out.stat().st_size / (1024 * 1024)
    print(
        f"[Import] dataset={args.dataset} rows={row_count:,} series={series_count:,} zones={zone_count:,} "
        f"dropped_pre_epoch={dropped:,} unsorted={args.unsorted} "
        f"size={size_mb:.1f} MB time={elapsed:.2f}s peak_rss={peak_rss_mb():.1f} MB"
    )
    print(f"[Import] Wrote {args.out} and {duck_path}")


if __name__ == "__main__":
    main()
