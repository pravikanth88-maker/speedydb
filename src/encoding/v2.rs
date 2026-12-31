// SpeedyDB SPDB0002 — Lossless Per-Granule Compressed Columnar Format (Opt 2)
//
// Upgrades from Opt 1:
//   1. Adaptive per-granule codec selection for u32 columns (picks smallest of:
//      Constant (0), RLE (1), FOR (2), Delta+FOR (3)) — 100% lossless!
//   2. Bit-exact ALP (Adaptive Lossless Floating-Point) for f32 values.
//   3. Byte-offset directory per granule so `load_spdb_v2` decodes ALL granules
//      in parallel across CPU cores via `rayon` (huge decode throughput jump!).
//   4. Trailing 16-byte SPDBCRC1 footer verified against entire body.

use crate::encoding::{decode_alp_f32, decode_delta, decode_for, decode_rle, AlpBlock, DeltaBlock, ForBlock, RleBlock};
#[cfg(test)]
use crate::encoding::{encode_alp_f32, encode_delta, encode_for, encode_rle};
use crate::format::{ColumnTable, GranuleZone, FOOTER_LEN, FOOTER_MAGIC, GRANULE_SIZE};
use bytemuck::Zeroable;
use rayon::prelude::*;
use std::fs::File;
use std::io::Read;
#[cfg(test)]
use std::io::{BufWriter, Write};
use std::path::Path;

pub const MAGIC_V2: &[u8; 8] = b"SPDB0003";

const TAG_CONST: u8 = 0;
const TAG_RLE: u8 = 1;
const TAG_FOR: u8 = 2;
const TAG_DELTA: u8 = 3;

#[cfg(test)]
fn put_u32_vec(out: &mut Vec<u8>, b: &ForBlock) {
    out.extend_from_slice(&b.base.to_le_bytes());
    out.push(b.width);
    out.extend_from_slice(&(b.count as u32).to_le_bytes());
    out.extend_from_slice(&(b.data.len() as u32).to_le_bytes());
    out.extend_from_slice(&b.data);
}

fn get_for(cur: &mut &[u8]) -> std::io::Result<ForBlock> {
    let base = read_u32(cur)?;
    let width = read_u8(cur)?;
    let count = read_u32(cur)? as usize;
    let dlen = read_u32(cur)? as usize;
    if cur.len() < dlen {
        return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated FOR data"));
    }
    let data = cur[..dlen].to_vec();
    *cur = &cur[dlen..];
    Ok(ForBlock { base, width, count, data })
}

fn read_u8(cur: &mut &[u8]) -> std::io::Result<u8> {
    if cur.is_empty() {
        return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated u8"));
    }
    let v = cur[0];
    *cur = &cur[1..];
    Ok(v)
}

fn read_u32(cur: &mut &[u8]) -> std::io::Result<u32> {
    if cur.len() < 4 {
        return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated u32"));
    }
    let v = u32::from_le_bytes(cur[..4].try_into().unwrap());
    *cur = &cur[4..];
    Ok(v)
}

#[cfg(test)]
/// Picks the smallest lossless encoding among Constant, RLE, FOR, and Delta+FOR.
fn encode_u32_adaptive(values: &[u32], prefer_delta: bool) -> Vec<u8> {
    let mut best: Vec<u8> = Vec::new();
    if values.is_empty() {
        best.push(TAG_CONST);
        best.extend_from_slice(&0u32.to_le_bytes());
        best.extend_from_slice(&0u32.to_le_bytes());
        return best;
    }

    // Candidate 0: Constant
    let first = values[0];
    if values.iter().all(|&v| v == first) {
        best.push(TAG_CONST);
        best.extend_from_slice(&first.to_le_bytes());
        best.extend_from_slice(&(values.len() as u32).to_le_bytes());
        return best;
    }

    // Candidate 1: FOR
    let for_b = encode_for(values);
    let mut cand_for = Vec::with_capacity(14 + for_b.data.len());
    cand_for.push(TAG_FOR);
    put_u32_vec(&mut cand_for, &for_b);
    best = cand_for;

    // Candidate 2: Delta+FOR (great for sorted timestamps / monotonic IDs)
    if prefer_delta {
        let d_b = encode_delta(values);
        let mut cand_d = Vec::with_capacity(18 + d_b.deltas.data.len());
        cand_d.push(TAG_DELTA);
        cand_d.extend_from_slice(&d_b.first.to_le_bytes());
        put_u32_vec(&mut cand_d, &d_b.deltas);
        if cand_d.len() < best.len() {
            best = cand_d;
        }
    }

    // Candidate 3: RLE (great for repeated dates, states, or categorical bursts)
    let rle_b = encode_rle(values);
    if rle_b.values.len() * 8 + 5 < best.len() {
        let vf = encode_for(&rle_b.values);
        let lf = encode_for(&rle_b.lengths);
        let mut cand_rle = Vec::with_capacity(28 + vf.data.len() + lf.data.len());
        cand_rle.push(TAG_RLE);
        put_u32_vec(&mut cand_rle, &vf);
        put_u32_vec(&mut cand_rle, &lf);
        if cand_rle.len() < best.len() {
            best = cand_rle;
        }
    }

    best
}

fn decode_u32_adaptive(cur: &mut &[u8]) -> std::io::Result<Vec<u32>> {
    let tag = read_u8(cur)?;
    match tag {
        TAG_CONST => {
            let val = read_u32(cur)?;
            let cnt = read_u32(cur)? as usize;
            Ok(vec![val; cnt])
        }
        TAG_FOR => Ok(decode_for(&get_for(cur)?)),
        TAG_DELTA => {
            let first = read_u32(cur)?;
            let deltas = get_for(cur)?;
            Ok(decode_delta(&DeltaBlock { first, deltas }))
        }
        TAG_RLE => {
            let values = decode_for(&get_for(cur)?);
            let lengths = decode_for(&get_for(cur)?);
            Ok(decode_rle(&RleBlock { values, lengths }))
        }
        other => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unknown u32 codec tag {other}"),
        )),
    }
}

#[cfg(test)]
fn encode_alp_bytes(values: &[f32]) -> Vec<u8> {
    let b = encode_alp_f32(values);
    let mut out = Vec::with_capacity(18 + b.encoded.data.len() + b.exc_positions.len() * 8);
    out.push(b.exp);
    out.extend_from_slice(&(b.count as u32).to_le_bytes());
    put_u32_vec(&mut out, &b.encoded);
    out.extend_from_slice(&(b.exc_positions.len() as u32).to_le_bytes());
    out.extend_from_slice(bytemuck::cast_slice(&b.exc_positions));
    out.extend_from_slice(bytemuck::cast_slice(&b.exc_bits));
    out
}

fn decode_alp_bytes(cur: &mut &[u8]) -> std::io::Result<Vec<f32>> {
    let exp = read_u8(cur)?;
    let count = read_u32(cur)? as usize;
    let encoded = get_for(cur)?;
    let exc_n = read_u32(cur)? as usize;
    let need = exc_n * 8;
    if cur.len() < need {
        return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated ALP exceptions"));
    }
    let exc_positions: Vec<u32> = cur[..exc_n * 4]
        .chunks_exact(4)
        .map(|c| u32::from_le_bytes(c.try_into().unwrap()))
        .collect();
    *cur = &cur[exc_n * 4..];
    let exc_bits: Vec<u32> = cur[..exc_n * 4]
        .chunks_exact(4)
        .map(|c| u32::from_le_bytes(c.try_into().unwrap()))
        .collect();
    *cur = &cur[exc_n * 4..];
    Ok(decode_alp_f32(&AlpBlock {
        exp,
        count,
        encoded,
        exc_positions,
        exc_bits,
    }))
}

#[cfg(test)]
/// Parallel-encode all granules into self-contained compressed blobs.
pub fn save_spdb_v2(table: &ColumnTable, path: &Path) -> std::io::Result<u64> {
    let blobs: Vec<Vec<u8>> = table
        .zones
        .par_iter()
        .map(|z| {
            let s = z.row_start as usize;
            let e = s + z.row_count as usize;
            let ts = encode_u32_adaptive(&table.timestamp[s..e], true);
            let ser = encode_u32_adaptive(&table.series_id[s..e], false);
            let reg = encode_u32_adaptive(&table.region_id[s..e], false);
            let val = encode_alp_bytes(&table.value[s..e]);
            let mut blob = Vec::with_capacity(ts.len() + ser.len() + reg.len() + val.len());
            blob.extend_from_slice(&ts);
            blob.extend_from_slice(&ser);
            blob.extend_from_slice(&reg);
            blob.extend_from_slice(&val);
            blob
        })
        .collect();

    // Build byte-offset directory relative to start of payload section
    let mut offsets = Vec::with_capacity(blobs.len() + 1);
    let mut off = 0u64;
    offsets.push(off);
    for b in &blobs {
        off += b.len() as u64;
        offsets.push(off);
    }

    let tmp = path.with_extension("spdbv2.tmp");
    {
        let file = File::create(&tmp)?;
        let mut bw = BufWriter::with_capacity(8 * 1024 * 1024, file);
        let mut hasher = crc32fast::Hasher::new();

        let mut write_h = |bytes: &[u8]| -> std::io::Result<()> {
            hasher.update(bytes);
            bw.write_all(bytes)
        };

        write_h(MAGIC_V2)?;
        write_h(&(table.row_count as u64).to_le_bytes())?;
        write_h(&table.series_count.to_le_bytes())?;
        write_h(&(table.zones.len() as u32).to_le_bytes())?;
        write_h(bytemuck::cast_slice(&table.zones))?;
        write_h(bytemuck::cast_slice(&offsets))?;
        for b in &blobs {
            write_h(b)?;
        }

        let crc = hasher.finalize();
        bw.write_all(FOOTER_MAGIC)?;
        bw.write_all(&crc.to_le_bytes())?;
        bw.write_all(&0u32.to_le_bytes())?;
        bw.flush()?;
        bw.get_ref().sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    crate::format::fsync_parent(path)?;
    Ok(std::fs::metadata(path)?.len())
}

/// Parallel `rayon` decode of all granules after single CRC32-verified burst read.
pub fn load_spdb_v2(path: &Path) -> std::io::Result<ColumnTable> {
    let mut raw = Vec::new();
    File::open(path)?.read_to_end(&mut raw)?;
    if raw.len() < 24 + FOOTER_LEN as usize {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "file too short"));
    }
    let body_end = raw.len() - FOOTER_LEN as usize;
    let body = &raw[..body_end];
    let footer = &raw[body_end..];
    if &footer[..8] != FOOTER_MAGIC {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "missing SPDBCRC1 footer"));
    }
    let stored_crc = u32::from_le_bytes(footer[8..12].try_into().unwrap());
    let computed_crc = crc32fast::hash(body);
    if stored_crc != computed_crc {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("CRC mismatch: stored {stored_crc:#010x}, computed {computed_crc:#010x}"),
        ));
    }

    if &body[..8] != MAGIC_V2 {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "not SPDB0003"));
    }
    let row_count = u64::from_le_bytes(body[8..16].try_into().unwrap()) as usize;
    let series_count = u32::from_le_bytes(body[16..20].try_into().unwrap());
    let zone_count = u32::from_le_bytes(body[20..24].try_into().unwrap()) as usize;

    if zone_count != row_count.div_ceil(GRANULE_SIZE) {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "zone_count mismatch"));
    }

    let z_bytes = zone_count * std::mem::size_of::<GranuleZone>();
    let o_bytes = (zone_count + 1) * 8;
    let z_start = 24;
    let o_start = z_start + z_bytes;
    let p_start = o_start + o_bytes;

    let mut zones = vec![GranuleZone::zeroed(); zone_count];
    bytemuck::cast_slice_mut(&mut zones).copy_from_slice(&body[z_start..o_start]);

    let offsets: Vec<u64> = body[o_start..p_start]
        .chunks_exact(8)
        .map(|c| u64::from_le_bytes(c.try_into().unwrap()))
        .collect();
    let payload = &body[p_start..];

    // Decode all granules in parallel across CPU cores!
    let decoded: Result<Vec<(Vec<u32>, Vec<u32>, Vec<u32>, Vec<f32>)>, std::io::Error> = (0..zone_count)
        .into_par_iter()
        .map(|z| {
            let s = offsets[z] as usize;
            let e = offsets[z + 1] as usize;
            let mut cur = &payload[s..e];
            let ts = decode_u32_adaptive(&mut cur)?;
            let ser = decode_u32_adaptive(&mut cur)?;
            let reg = decode_u32_adaptive(&mut cur)?;
            let val = decode_alp_bytes(&mut cur)?;
            Ok((ts, ser, reg, val))
        })
        .collect();
    let decoded = decoded?;

    let mut timestamp = Vec::with_capacity(row_count);
    let mut series_id = Vec::with_capacity(row_count);
    let mut region_id = Vec::with_capacity(row_count);
    let mut value = Vec::with_capacity(row_count);
    for (ts, ser, reg, val) in decoded {
        timestamp.extend(ts);
        series_id.extend(ser);
        region_id.extend(reg);
        value.extend(val);
    }

    let aggs = crate::format::build_granule_aggs(&timestamp, &region_id, &value);
    Ok(ColumnTable {
        row_count,
        series_count,
        series_id,
        timestamp,
        region_id,
        value,
        zones,
        aggs,
    })
}

/// Auto-detect SPDB0001 / SPDB0003 / SPDB0004 by magic bytes.
pub fn load_any(path: &Path) -> std::io::Result<ColumnTable> {
    let mut f = File::open(path)?;
    let mut magic = [0u8; 8];
    f.read_exact(&mut magic)?;
    drop(f);
    if &magic == crate::encoding::v4::MAGIC_V4 {
        crate::encoding::v4::load_spdb_v4(path)
    } else if &magic == MAGIC_V2 {
        load_spdb_v2(path)
    } else {
        ColumnTable::load_spdb(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v2_lossless_roundtrip_bit_exact() {
        let orig = ColumnTable::generate_bls(20_000, 100);
        let p = std::env::temp_dir().join(format!("speedydb_v3_rt_{}.spdbv2", std::process::id()));
        let bytes = save_spdb_v2(&orig, &p).unwrap();
        let dec = load_any(&p).unwrap();
        assert_eq!(dec.row_count, orig.row_count);
        assert_eq!(dec.timestamp, orig.timestamp);
        assert_eq!(dec.series_id, orig.series_id);
        assert_eq!(dec.region_id, orig.region_id);
        for (&a, &b) in orig.value.iter().zip(&dec.value) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
        assert!(bytes < (orig.row_count * 16) as u64);
        let _ = std::fs::remove_file(&p);
    }
}
