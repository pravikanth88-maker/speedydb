"""
SpeedyDB v0.1 — Apples-to-Apples Competitor Benchmark
Generates/loads 10,000,000 BLS-style time-series rows in exact SPDB0001 format
(matching src/format.rs), then races:
  - DuckDB 1.5.3: native table (its normal, fast path) AND a registered Arrow table
  - ClickHouse 25.8 (Docker @ 127.0.0.1:8123, MergeTree)
  - NumPy 2.4.4 (vectorized mask + bincount)
  - Pandas 3.0.2 (filter + groupby)
  - SQLite 3 (ingest reference on 100k rows)
"""

import io
import os
import struct
import subprocess
import time
import sqlite3
import zlib
import urllib.request
import urllib.parse
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import duckdb

SPDB_PATH = Path("data_bls.spdb")
GRANULE_SIZE = 8192
CH_URL = os.environ.get("CH_URL", "http://127.0.0.1:8123")
CH_USER = os.environ.get("CH_USER", "")
CH_PASSWORD = os.environ.get("CH_PASSWORD", "")
CH_CONTAINER = os.environ.get("CH_CONTAINER", "as-clickhouse")
CH_MODE = "http"  # auto-switches to "docker" if HTTP returns 401


def generate_and_save_spdb(path: Path, row_count: int = 10_000_000, series_count: int = 50_000):
    print(f"[Generate] Creating {row_count:,} BLS-style time-series rows -> {path}...")
    t0 = time.perf_counter()

    idx = np.arange(row_count, dtype=np.uint64)
    ts = (10_000 + (idx * 10_000) // max(row_count, 1)).astype(np.uint32)
    series = (idx % series_count).astype(np.uint32)
    region = (series % 64).astype(np.uint32)

    rng = np.random.default_rng(0x5EEDCAFE)
    noise = rng.random(row_count, dtype=np.float32)
    val = (
        100.0
        + region.astype(np.float32) * 1.5
        + (ts - 10_000).astype(np.float32) * 0.005
        + (noise - 0.5) * 40.0
    ).astype(np.float32)

    # Build sparse 8,192-row GranuleZone table (32 bytes each, matches src/format.rs)
    num_zones = (row_count + GRANULE_SIZE - 1) // GRANULE_SIZE
    zones = np.empty((num_zones, 8), dtype=np.uint32)
    for z in range(num_zones):
        s = z * GRANULE_SIZE
        e = min(s + GRANULE_SIZE, row_count)
        zones[z, 0] = ts[s:e].min()
        zones[z, 1] = ts[s:e].max()
        zones[z, 2] = np.float32(val[s:e].min()).view(np.uint32)
        zones[z, 3] = np.float32(val[s:e].max()).view(np.uint32)
        zones[z, 4] = s
        zones[z, 5] = e - s
        zones[z, 6] = series[s:e].min()
        zones[z, 7] = series[s:e].max()

    t_save = time.perf_counter()
    write_spdb(path, series_count, zones, ts, series, region, val)

    size_mb = path.stat().st_size / (1024 * 1024)
    write_ms = (time.perf_counter() - t_save) * 1000.0
    print(
        f"[Storage]  Generated in {(t_save - t0)*1000:.0f} ms | "
        f"Saved {size_mb:.1f} MB in {write_ms:.1f} ms ({size_mb/(write_ms/1000):.0f} MB/s)"
    )
    return row_count, ts, series, region, val


def write_spdb(path: Path, series_count, zones, ts, series, region, val):
    """SPDB0001 + CRC32 footer, written to a temp file, fsync'd and renamed (matches format.rs)."""
    parts = [
        b"SPDB0001",
        struct.pack("<QII", len(ts), series_count, len(zones)),
        np.ascontiguousarray(zones, dtype=np.uint32).tobytes(),
        np.ascontiguousarray(ts, dtype=np.uint32).tobytes(),
        np.ascontiguousarray(series, dtype=np.uint32).tobytes(),
        np.ascontiguousarray(region, dtype=np.uint32).tobytes(),
        np.ascontiguousarray(val, dtype=np.float32).tobytes(),
    ]
    crc = 0
    for b in parts:
        crc = zlib.crc32(b, crc)
    tmp = path.with_suffix(".spdb.tmp")
    with open(tmp, "wb") as f:
        for b in parts:
            f.write(b)
        f.write(b"SPDBCRC1" + struct.pack("<II", crc, 0))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def load_spdb(path: Path):
    with open(path, "rb") as f:
        magic = f.read(8)
        assert magic == b"SPDB0001", f"Bad magic: {magic}"
        row_count, series_count, zone_count = struct.unpack("<QII", f.read(16))
        f.seek(zone_count * 32, 1)
        ts = np.fromfile(f, dtype=np.uint32, count=row_count)
        series = np.fromfile(f, dtype=np.uint32, count=row_count)
        region = np.fromfile(f, dtype=np.uint32, count=row_count)
        val = np.fromfile(f, dtype=np.float32, count=row_count)
    return row_count, ts, series, region, val


def ch_query(sql: str, data: bytes | None = None, timeout: int = 120) -> bytes:
    if CH_MODE == "docker":
        res = subprocess.run(
            ["docker", "exec", "-i", CH_CONTAINER, "clickhouse-client", "--query", sql],
            input=data,
            capture_output=True,
            timeout=timeout,
            check=True,
        )
        return res.stdout
    params = {"query": sql}
    if CH_USER:
        params["user"] = CH_USER
    if CH_PASSWORD:
        params["password"] = CH_PASSWORD
    url = f"{CH_URL}/?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url, data=data, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def ch_available() -> tuple[bool, str]:
    global CH_MODE
    try:
        CH_MODE = "http"
        ver = ch_query("SELECT version()", timeout=3).decode().strip()
        return True, f"{ver} (HTTP @ {CH_URL})"
    except Exception:
        try:
            CH_MODE = "docker"
            ver = ch_query("SELECT version()", timeout=5).decode().strip()
            return True, f"{ver} (docker exec {CH_CONTAINER})"
        except Exception as e:
            return False, str(e)


def bench(label: str, runs: int, fn):
    res = fn()  # Warmup
    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        res = fn()
        samples.append((time.perf_counter() - t0) * 1000.0)
    samples.sort()
    med = samples[len(samples) // 2]
    print(f"  {label:<40} {med:>8.2f} ms")
    return med, res


def main():
    if not SPDB_PATH.exists():
        n, ts, series, region, val = generate_and_save_spdb(SPDB_PATH)
    else:
        t0 = time.perf_counter()
        n, ts, series, region, val = load_spdb(SPDB_PATH)
        size_mb = SPDB_PATH.stat().st_size / (1024 * 1024)
        load_ms = (time.perf_counter() - t0) * 1000.0
        print(f"[Storage]  Reloaded {size_mb:.1f} MB .spdb in {load_ms:.1f} ms ({size_mb/(load_ms/1000):.0f} MB/s)")

    print("==================================================================")
    print(f"  SpeedyDB v0.1 Competitor Benchmark | Rows: {n:,}")
    print("==================================================================")

    # DuckDB two ways: a registered Arrow table (scan through the Arrow bridge) and its
    # native columnar table (row-group zone maps, parallel scan) — the fair baseline.
    tbl = pa.table({"ts": ts, "region": region, "val": val})
    con = duckdb.connect()
    con.register("bls_arrow", tbl)
    t_dn = time.perf_counter()
    con.execute("CREATE TABLE bls AS SELECT * FROM bls_arrow")
    print(f"[Ingest]   DuckDB native table from Arrow ({n:,} rows): {(time.perf_counter()-t_dn)*1000:>8.1f} ms")

    # Parquet in-memory buffer for apples-to-apples ClickHouse ingest
    df = pd.DataFrame({"ts": ts, "region": region, "val": val})

    # SQLite ingest reference (100k rows)
    s_n = min(100_000, n)
    scon = sqlite3.connect(":memory:")
    scon.execute("CREATE TABLE bls (ts INTEGER, series INTEGER, region INTEGER, val REAL)")
    rows = list(zip(ts[:s_n].tolist(), series[:s_n].tolist(), region[:s_n].tolist(), val[:s_n].tolist()))
    t_sq = time.perf_counter()
    scon.executemany("INSERT INTO bls VALUES (?,?,?,?)", rows)
    scon.commit()
    sq_ms = (time.perf_counter() - t_sq) * 1000.0
    print(f"\n[Ingest]   SQLite 3 ({s_n:,} rows):      {sq_ms:>8.1f} ms (~{sq_ms * (n / s_n) / 1000:.1f} s for {n:,} rows)")

    # ClickHouse 25.8 check & ingest
    has_ch, ch_info = ch_available()
    ch_table = "speedydb_bench_tmp"
    if has_ch:
        print(f"[CH]       Connected to ClickHouse {ch_info}")
        pq_buf = io.BytesIO()
        pq.write_table(tbl, pq_buf, compression="snappy")
        pq_bytes = pq_buf.getvalue()
        print(f"[Storage]  Parquet (snappy) size:         {len(pq_bytes)/(1024*1024):>8.1f} MB")

        ch_query(f"DROP TABLE IF EXISTS {ch_table}")
        ch_query(f"""
            CREATE TABLE {ch_table} (
                ts UInt32,
                region UInt32,
                val Float32
            ) ENGINE = MergeTree()
            ORDER BY (ts, region)
        """)
        t_ch_in = time.perf_counter()
        ch_query(f"INSERT INTO {ch_table} FORMAT Parquet", data=pq_bytes)
        ch_in_ms = (time.perf_counter() - t_ch_in) * 1000.0
        print(f"[Ingest]   ClickHouse MergeTree ({n:,}): {ch_in_ms:>8.1f} ms ({n / (ch_in_ms / 1000) / 1e6:.2f}M rows/s)")
    else:
        print(f"[CH]       Unavailable ({ch_info})")

    # Run analytical queries
    queries = [
        ("Query A: Full Scan Filter + GROUP BY region", 10_000, 20_000, 120.0),
        ("Query B: 10% Time-Window Slice + GROUP BY region", 15_000, 15_999, 120.0),
    ]

    try:
        for title, ts_lo, ts_hi, val_min in queries:
            print(f"\n--- {title} ---")
            q_duck = f"""
                SELECT region, COUNT(*), SUM(val::DOUBLE)
                FROM bls
                WHERE ts >= {ts_lo} AND ts <= {ts_hi} AND val >= {val_min}
                GROUP BY region ORDER BY region
            """
            _, r_duck = bench("DuckDB 1.5.3 (native table)", 7, lambda: con.execute(q_duck).fetchall())
            q_duck_arrow = q_duck.replace("FROM bls", "FROM bls_arrow")
            bench("DuckDB 1.5.3 (registered Arrow table)", 7, lambda: con.execute(q_duck_arrow).fetchall())

            if has_ch:
                q_ch = f"""
                    SELECT region, count(), sum(val)
                    FROM {ch_table}
                    WHERE ts >= {ts_lo} AND ts <= {ts_hi} AND val >= {val_min}
                    GROUP BY region
                    FORMAT TSV
                """
                _, r_ch_raw = bench(f"ClickHouse 25.8 ({CH_MODE})", 7, lambda: ch_query(q_ch))
                ch_count = sum(int(line.split("\t")[1]) for line in r_ch_raw.decode().strip().splitlines() if line)
                # Also grab server-side execution time from system.query_log-free JSON output
                q_ch_json = q_ch.replace("FORMAT TSV", "FORMAT JSON")
                import json as _json
                meta = _json.loads(ch_query(q_ch_json).decode())["statistics"]
                print(f"    (CH server-side elapsed: {meta['elapsed']*1000:.2f} ms | rows_read: {meta['rows_read']:,})")
            else:
                ch_count = None

            _, r_np = bench("NumPy 2.4.4 (mask + bincount)", 7, lambda: (
                lambda m: (
                    np.bincount(region[m], minlength=64),
                    np.bincount(region[m], weights=val[m], minlength=64),
                )
            )((ts >= ts_lo) & (ts <= ts_hi) & (val >= val_min)))

            _, r_pd = bench("Pandas 3.0.2 (filter + groupby)", 3, lambda: (
                df[(df["ts"] >= ts_lo) & (df["ts"] <= ts_hi) & (df["val"] >= val_min)]
                .groupby("region")["val"]
                .agg(["count", "sum"])
            ))

            matched = sum(r[1] for r in r_duck)
            assert matched == int(r_np[0].sum()) == int(r_pd["count"].sum()), "COUNT mismatch!"
            if ch_count is not None:
                assert matched == ch_count, f"CH mismatch: {matched} vs {ch_count}"
            # SUMs must agree too (v0.3 only compared counts, which hid a wrong GPU SUM).
            duck_sums = np.zeros(64)
            for reg, _c, sm in r_duck:
                duck_sums[reg] = sm
            np_sums = np.bincount(
                region[(ts >= ts_lo) & (ts <= ts_hi) & (val >= val_min)],
                weights=val[(ts >= ts_lo) & (ts <= ts_hi) & (val >= val_min)].astype(np.float64),
                minlength=64,
            )
            rel = float(np.max(np.abs(duck_sums - np_sums) / np.maximum(np.abs(np_sums), 1.0)))
            assert rel < 1e-9, f"SUM mismatch DuckDB vs NumPy: {rel:e}"
            print(f"  -> Matched rows: {matched:,} | COUNT exact, SUM max rel diff {rel:.1e} (DuckDB vs NumPy)")
    finally:
        if has_ch:
            ch_query(f"DROP TABLE IF EXISTS {ch_table}")
            print(f"\n[CH]       Cleaned up temporary table {ch_table}")

    print("==================================================================")


if __name__ == "__main__":
    main()
