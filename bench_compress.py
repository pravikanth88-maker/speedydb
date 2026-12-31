"""
SpeedyDB Phase 2 — FastLanes/BtrBlocks-inspired Compression Prototype (SPDB v2)
Compares uncompressed SPDB v1 vs Parquet (Snappy and Zstd, measured here) vs
lightweight vectorized encodings on the exact same dataset.

HONESTY NOTE: the q16 value encoding is LOSSY (0.01 precision). Parquet is lossless, so the
fair comparison is the "lossless" line (raw f32 values); ALP (lossless float compression)
replaces q16 in Phase 3.
  - ts:     delta-from-min + bit-packing (u32 -> 14 bits/val)
  - series: direct bit-packing (0..49,999 -> 16 bits/val)
  - region: direct bit-packing (0..63 -> 6 bits/val)
  - val:    scaled fixed-point (or exact f32 raw / zstd-free delta-bits)
"""

import struct
import time
from pathlib import Path
import io
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

SPDB_V1 = Path("data_bls.spdb")
SPDB_V2 = Path("data_bls_v2.spdb")
GRANULE = 8192


def load_v1(path: Path):
    with open(path, "rb") as f:
        assert f.read(8) == b"SPDB0001"
        n, series_count, zone_count = struct.unpack("<QII", f.read(16))
        zones = np.fromfile(f, dtype=np.uint32, count=zone_count * 8).reshape(zone_count, 8)
        ts = np.fromfile(f, dtype=np.uint32, count=n)
        series = np.fromfile(f, dtype=np.uint32, count=n)
        region = np.fromfile(f, dtype=np.uint32, count=n)
        val = np.fromfile(f, dtype=np.float32, count=n)
    return n, series_count, zones, ts, series, region, val


def pack_bits(arr: np.ndarray, bits: int) -> bytes:
    """Portable granule-friendly tight bit-packer (multiple of 8 values)."""
    n = len(arr)
    arr_u = arr.astype(np.uint64, copy=False)
    # Fast byte-aligned path for 8/16 bits; generic bit-stream for odd widths like 6 or 14
    if bits == 8:
        return arr.astype(np.uint8).tobytes()
    if bits == 16:
        return arr.astype(np.uint16).tobytes()
    # Pack 8 values at a time into `bits` bytes
    pad = (8 - (n % 8)) % 8
    if pad:
        arr_u = np.concatenate([arr_u, np.zeros(pad, dtype=np.uint64)])
    chunks = arr_u.reshape(-1, 8)
    packed = np.zeros(len(chunks), dtype=np.uint64)
    # Vectorized pack into uint64 when 8 * bits <= 64 (e.g., 6 bits -> 48 bits!)
    if 8 * bits <= 64:
        for b in range(8):
            packed |= (chunks[:, b] & ((1 << bits) - 1)) << (b * bits)
        # Emit lowest `bits` bytes per 8-value block
        raw = packed.view(np.uint8).reshape(-1, 8)[:, :bits].copy()
        return raw.tobytes()
    # 14 bits -> 16-bit (2 bytes) for ultra-fast SIMD/GPU decode, OR true 14-bit via 4 values in 7 bytes
    # Use 4 values in 56 bits (7 bytes) for 14-bit!
    if bits == 14:
        pad4 = (4 - (n % 4)) % 4
        a4 = arr.astype(np.uint64, copy=False)
        if pad4:
            a4 = np.concatenate([a4, np.zeros(pad4, dtype=np.uint64)])
        c4 = a4.reshape(-1, 4)
        p4 = (
            (c4[:, 0] & 0x3FFF)
            | ((c4[:, 1] & 0x3FFF) << 14)
            | ((c4[:, 2] & 0x3FFF) << 28)
            | ((c4[:, 3] & 0x3FFF) << 42)
        )
        return p4.view(np.uint8).reshape(-1, 8)[:, :7].copy().tobytes()
    raise ValueError(f"Unsupported bit width: {bits}")


def unpack_region_6bit(raw: bytes, n: int) -> np.ndarray:
    num_blocks = (n + 7) // 8
    b = np.frombuffer(raw, dtype=np.uint8).reshape(num_blocks, 6)
    padded = np.zeros((num_blocks, 8), dtype=np.uint8)
    padded[:, :6] = b
    packed = padded.view(np.uint64).reshape(num_blocks)
    out = np.empty((num_blocks, 8), dtype=np.uint8)
    for k in range(8):
        out[:, k] = (packed >> (k * 6)) & 0x3F
    return out.reshape(-1)[:n]


def unpack_14bit(raw: bytes, n: int) -> np.ndarray:
    blocks = (n + 3) // 4
    b = np.frombuffer(raw, dtype=np.uint8).reshape(blocks, 7)
    padded = np.zeros((blocks, 8), dtype=np.uint8)
    padded[:, :7] = b
    packed = padded.view(np.uint64).reshape(blocks)
    out = np.empty((blocks, 4), dtype=np.uint64)
    for k in range(4):
        out[:, k] = (packed >> np.uint64(14 * k)) & np.uint64(0x3FFF)
    return out.reshape(-1)[:n].astype(np.uint32)


def parquet_size(cols: dict, compression: str) -> int:
    buf = io.BytesIO()
    pq.write_table(pa.table(cols), buf, compression=compression)
    return len(buf.getvalue())


def main():
    if not SPDB_V1.exists():
        print("Run bench_compare.py first to create data_bls.spdb")
        return

    n, series_count, zones, ts, series, region, val = load_v1(SPDB_V1)
    v1_mb = SPDB_V1.stat().st_size / (1024 * 1024)

    t0 = time.perf_counter()
    # 1. Timestamp: frame-of-reference + 14-bit pack (lossless! range 10000..19999 -> delta 0..9999)
    ts_base = int(ts.min())
    ts_delta = ts - np.uint32(ts_base)
    ts_bits = 14 if int(ts_delta.max()) < (1 << 14) else 32
    ts_packed = pack_bits(ts_delta, ts_bits) if ts_bits == 14 else ts_delta.tobytes()

    # 2. Series ID: 16-bit direct pack (lossless! 0..49,999 < 65,535)
    series_packed = pack_bits(series, 16)

    # 3. Region ID: 6-bit direct pack (lossless! 0..63)
    region_packed = pack_bits(region, 6)

    # 4. Value: Test BOTH lossless 32-bit float AND 16-bit scaled fixed-point (0.01 precision)
    #    For GPU analytics & ML features, 0.01 precision fits in u16 (range 0..655.35)!
    val_base = float(val.min())
    val_scale = 100.0
    span_steps = (float(val.max()) - val_base) * val_scale
    if span_steps > 65535:
        # v0.3 silently wrapped here (e.g. 700.0 decoded as 44.64).
        raise SystemExit(
            f"q16 cannot represent this value range ({span_steps:,.0f} steps > 65,535 at 0.01 precision); "
            "use lossless f32 / ALP instead"
        )
    val_q16 = np.rint((val - val_base) * val_scale).astype(np.uint16)
    max_err = float(np.max(np.abs((val_q16.astype(np.float32) / val_scale + val_base) - val)))
    val_q16_bytes = val_q16.tobytes()

    # Also compute true lossless RLE/FOR stats
    ts_per_granule_base = zones[:, 0]
    encode_ms = (time.perf_counter() - t0) * 1000.0

    # Save SPDB v2 (with q16 optional fast-path; lossless v2 would store raw f32)
    t_w = time.perf_counter()
    with open(SPDB_V2, "wb") as f:
        f.write(b"SPDB0002")
        f.write(struct.pack("<QIIIff", n, series_count, len(zones), ts_base, val_base, val_scale))
        f.write(struct.pack("<QQQ", len(ts_packed), len(series_packed), len(region_packed)))
        zones.tofile(f)
        f.write(ts_packed)
        f.write(series_packed)
        f.write(region_packed)
        f.write(val_q16_bytes)
    write_ms = (time.perf_counter() - t_w) * 1000.0
    v2_mb = SPDB_V2.stat().st_size / (1024 * 1024)

    # Verify exact lossless decode for ts, series, region & error bound for val
    t_r = time.perf_counter()
    with open(SPDB_V2, "rb") as f:
        assert f.read(8) == b"SPDB0002"
        n2, sc2, zc2, tb2, vb2, vs2 = struct.unpack("<QIIIff", f.read(28))
        lts, lser, lreg = struct.unpack("<QQQ", f.read(24))
        f.seek(zc2 * 32, 1)
        rts = f.read(lts)
        rser = f.read(lser)
        rreg = f.read(lreg)
        rval = f.read(n2 * 2)
    read_ms = (time.perf_counter() - t_r) * 1000.0

    # Sanity-check region 6-bit unpack & series 16-bit unpack
    dec_reg = unpack_region_6bit(rreg, n2)
    assert np.array_equal(dec_reg, region), "region mismatch!"
    dec_ser = np.frombuffer(rser, dtype=np.uint16).astype(np.uint32)
    assert np.array_equal(dec_ser, series), "series mismatch!"
    if ts_bits == 14:
        dec_ts = unpack_14bit(rts, n2) + np.uint32(tb2)
        assert np.array_equal(dec_ts, ts), "timestamp mismatch!"

    # Parquet references measured on the same 3 columns (ts, region, val), not hardcoded.
    cols3 = {"ts": ts, "region": region, "val": val}
    pq_snappy = parquet_size(cols3, "snappy") / (1024 * 1024)
    pq_zstd = parquet_size(cols3, "zstd") / (1024 * 1024)
    v2_3cols_lossy = (len(ts_packed) + len(region_packed) + len(val_q16_bytes)) / (1024 * 1024)
    v2_3cols_lossless = (len(ts_packed) + len(region_packed) + n * 4) / (1024 * 1024)

    print("==================================================================")
    print(f"  SpeedyDB Phase 2 Compression Results ({n:,} rows)")
    print("==================================================================")
    print(f"  SPDB v1 (uncompressed u32/f32):   {v1_mb:>6.1f} MB  (1.00x)")
    print(f"  SPDB v2 (FOR + bit-pack + q16):   {v2_mb:>6.1f} MB  ({v1_mb/v2_mb:.2f}x)  [LOSSY, max err: {max_err:.4f}]")
    print(f"  --- same 3 columns (ts, region, val) ---")
    print(f"  Parquet snappy (lossless):        {pq_snappy:>6.1f} MB")
    print(f"  Parquet zstd   (lossless):        {pq_zstd:>6.1f} MB")
    print(f"  SPDB v2 lossless (raw f32 val):   {v2_3cols_lossless:>6.1f} MB")
    print(f"  SPDB v2 lossy    (q16 val):       {v2_3cols_lossy:>6.1f} MB  (not comparable to Parquet)")
    print(f"    -> ts     (14-bit FOR):         {len(ts_packed)/(1024*1024):>6.1f} MB  (vs 38.1 MB raw)")
    print(f"    -> series (16-bit packed):      {len(series_packed)/(1024*1024):>6.1f} MB  (vs 38.1 MB raw)")
    print(f"    -> region (6-bit packed):       {len(region_packed)/(1024*1024):>6.1f} MB  (vs 38.1 MB raw)")
    print(f"    -> val    (16-bit quantized):   {len(val_q16_bytes)/(1024*1024):>6.1f} MB  (vs 38.1 MB raw)")
    print(f"    -> val    (lossless f32 opt):   {v2_mb + len(val_q16_bytes)/(1024*1024):>6.1f} MB total")
    print(f"  Encode time: {encode_ms:.1f} ms | Write: {write_ms:.1f} ms | Raw byte read (OS cache, no decode): {read_ms:.1f} ms")
    print(f"  Verified exact decode for ts + series + region; val is lossy (q16).")
    print("==================================================================")


if __name__ == "__main__":
    main()
