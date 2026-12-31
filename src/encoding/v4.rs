// SpeedyDB SPDB0004 — Lossless Lazy-Pruned Format with Per-Granule CRC32 & 1,024-Row ALP
//
// Layout (little-endian):
//   [0..8)    magic "SPDB0004"
//   [8..16)   row_count u64
//   [16..20)  series_count u32
//   [20..24)  zone_count u32
//   zones     zone_count * 32 bytes (GranuleZone)
//   dir       zone_count * 16 bytes: (offset u64, len u32, crc32 u32) per granule
//   dir_crc   u32 CRC32 over [0..end_of_dir) — verified BEFORE any bulk allocation!
//   payload   self-contained compressed granule blobs (read lazily on demand!)
//
// Each 8,192-row granule encodes:
//   - timestamp: adaptive Const / RLE / FOR / Delta+FOR
//   - series_id: adaptive Const / RLE / FOR
//   - region_id: adaptive Const / RLE / FOR
//   - value:     1,024-value ALP sub-blocks (each picks its own exp; falls back to raw
//                32-bit IEEE-754 bits when exception rate > 25% so mixed-scale series
//                never blow up a whole granule!).

use crate::encoding::{decode_alp_f32, decode_delta, decode_for, decode_rle, AlpBlock, DeltaBlock, ForBlock, RleBlock};
#[cfg(test)]
use crate::encoding::{encode_alp_f32, encode_delta, encode_for, encode_rle};
use crate::format::{ColumnTable, GranuleZone, GRANULE_SIZE};
use bytemuck::Zeroable;
use rayon::prelude::*;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
#[cfg(test)]
use std::io::{BufWriter, Write};
use std::path::Path;

pub const MAGIC_V4: &[u8; 8] = b"SPDB0004";
#[cfg(test)]
pub const ALP_SUBBLOCK: usize = 1024;

const TAG_CONST: u8 = 0;
const TAG_RLE: u8 = 1;
const TAG_FOR: u8 = 2;
const TAG_DELTA: u8 = 3;

const SUB_ALP: u8 = 0;
const SUB_RAW: u8 = 1;

#[repr(C)]
#[derive(Clone, Copy, Debug, bytemuck::Pod, bytemuck::Zeroable)]
pub struct GranuleDirEntry {
    pub offset: u64, // relative to payload_start
    pub len: u32,
    pub crc32: u32,
}

pub struct SpdbV4Header {
    pub row_count: usize,
    pub series_count: u32,
    pub zones: Vec<GranuleZone>,
    pub dir: Vec<GranuleDirEntry>,
    pub payload_start: u64,
}

#[cfg(test)]
fn put_for(out: &mut Vec<u8>, b: &ForBlock) {
    out.extend_from_slice(&b.base.to_le_bytes());
    out.push(b.width);
    out.extend_from_slice(&(b.count as u32).to_le_bytes());
    out.extend_from_slice(&(b.data.len() as u32).to_le_bytes());
    out.extend_from_slice(&b.data);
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

fn get_for(cur: &mut &[u8]) -> std::io::Result<ForBlock> {
    let base = read_u32(cur)?;
    let width = read_u8(cur)?;
    let count = read_u32(cur)? as usize;
    let dlen = read_u32(cur)? as usize;
    if cur.len() < dlen {
        return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated FOR"));
    }
    let data = cur[..dlen].to_vec();
    *cur = &cur[dlen..];
    Ok(ForBlock { base, width, count, data })
}

#[cfg(test)]
fn encode_u32_adaptive(values: &[u32], prefer_delta: bool) -> Vec<u8> {
    let mut best = Vec::new();
    if values.is_empty() {
        best.push(TAG_CONST);
        best.extend_from_slice(&0u32.to_le_bytes());
        best.extend_from_slice(&0u32.to_le_bytes());
        return best;
    }
    let first = values[0];
    if values.iter().all(|&v| v == first) {
        best.push(TAG_CONST);
        best.extend_from_slice(&first.to_le_bytes());
        best.extend_from_slice(&(values.len() as u32).to_le_bytes());
        return best;
    }
    let for_b = encode_for(values);
    let mut cand_for = Vec::with_capacity(14 + for_b.data.len());
    cand_for.push(TAG_FOR);
    put_for(&mut cand_for, &for_b);
    best = cand_for;

    if prefer_delta {
        let d_b = encode_delta(values);
        let mut cand_d = Vec::with_capacity(18 + d_b.deltas.data.len());
        cand_d.push(TAG_DELTA);
        cand_d.extend_from_slice(&d_b.first.to_le_bytes());
        put_for(&mut cand_d, &d_b.deltas);
        if cand_d.len() < best.len() {
            best = cand_d;
        }
    }

    let rle_b = encode_rle(values);
    if rle_b.values.len() * 8 + 5 < best.len() {
        let vf = encode_for(&rle_b.values);
        let lf = encode_for(&rle_b.lengths);
        let mut cand_rle = Vec::with_capacity(28 + vf.data.len() + lf.data.len());
        cand_rle.push(TAG_RLE);
        put_for(&mut cand_rle, &vf);
        put_for(&mut cand_rle, &lf);
        if cand_rle.len() < best.len() {
            best = cand_rle;
        }
    }
    best
}

fn decode_u32_adaptive(cur: &mut &[u8]) -> std::io::Result<Vec<u32>> {
    match read_u8(cur)? {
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
/// Encode `f32` column in 1,024-value ALP sub-blocks; falls back to raw IEEE-754 bits
/// when a sub-block's exception rate exceeds 25% (or when ALP isn't smaller than raw).
fn encode_f32_subblocked(values: &[f32]) -> Vec<u8> {
    let n_sub = values.len().div_ceil(ALP_SUBBLOCK);
    let mut out = Vec::with_capacity(4 + values.len() * 2);
    out.extend_from_slice(&(n_sub as u32).to_le_bytes());

    for chunk in values.chunks(ALP_SUBBLOCK) {
        let alp = encode_alp_f32(chunk);
        let raw_bytes = chunk.len() * 4;
        let exc_rate_ok = alp.exc_positions.len() * 4 <= chunk.len(); // <= 25%
        let alp_bytes = 18 + alp.encoded.data.len() + alp.exc_positions.len() * 8;
        if exc_rate_ok && alp_bytes < raw_bytes {
            out.push(SUB_ALP);
            out.push(alp.exp);
            out.extend_from_slice(&(alp.count as u32).to_le_bytes());
            put_for(&mut out, &alp.encoded);
            out.extend_from_slice(&(alp.exc_positions.len() as u32).to_le_bytes());
            out.extend_from_slice(bytemuck::cast_slice(&alp.exc_positions));
            out.extend_from_slice(bytemuck::cast_slice(&alp.exc_bits));
        } else {
            out.push(SUB_RAW);
            out.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
            out.extend_from_slice(bytemuck::cast_slice(chunk));
        }
    }
    out
}

fn decode_f32_subblocked(cur: &mut &[u8], expected_len: usize) -> std::io::Result<Vec<f32>> {
    let n_sub = read_u32(cur)? as usize;
    let mut out = Vec::with_capacity(expected_len);
    for _ in 0..n_sub {
        let tag = read_u8(cur)?;
        match tag {
            SUB_ALP => {
                let exp = read_u8(cur)?;
                let count = read_u32(cur)? as usize;
                let encoded = get_for(cur)?;
                let exc_n = read_u32(cur)? as usize;
                let need = exc_n * 8;
                if cur.len() < need {
                    return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated ALP exc"));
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
                out.extend(decode_alp_f32(&AlpBlock {
                    exp,
                    count,
                    encoded,
                    exc_positions,
                    exc_bits,
                }));
            }
            SUB_RAW => {
                let count = read_u32(cur)? as usize;
                let need = count * 4;
                if cur.len() < need {
                    return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated raw f32"));
                }
                for c in cur[..need].chunks_exact(4) {
                    out.push(f32::from_le_bytes(c.try_into().unwrap()));
                }
                *cur = &cur[need..];
            }
            other => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("unknown f32 subblock tag {other}"),
                ));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
pub fn save_spdb_v4(table: &ColumnTable, path: &Path) -> std::io::Result<u64> {
    let blobs: Vec<Vec<u8>> = table
        .zones
        .par_iter()
        .map(|z| {
            let s = z.row_start as usize;
            let e = s + z.row_count as usize;
            let ts = encode_u32_adaptive(&table.timestamp[s..e], true);
            let ser = encode_u32_adaptive(&table.series_id[s..e], false);
            let reg = encode_u32_adaptive(&table.region_id[s..e], false);
            let val = encode_f32_subblocked(&table.value[s..e]);
            let mut blob = Vec::with_capacity(ts.len() + ser.len() + reg.len() + val.len());
            blob.extend_from_slice(&ts);
            blob.extend_from_slice(&ser);
            blob.extend_from_slice(&reg);
            blob.extend_from_slice(&val);
            blob
        })
        .collect();

    let mut dir = Vec::with_capacity(blobs.len());
    let mut off = 0u64;
    for b in &blobs {
        dir.push(GranuleDirEntry {
            offset: off,
            len: b.len() as u32,
            crc32: crc32fast::hash(b),
        });
        off += b.len() as u64;
    }

    let tmp = path.with_extension("spdbv4.tmp");
    {
        let file = File::create(&tmp)?;
        let mut bw = BufWriter::with_capacity(8 * 1024 * 1024, file);
        let mut hdr_crc = crc32fast::Hasher::new();

        let mut wh = |bytes: &[u8]| -> std::io::Result<()> {
            hdr_crc.update(bytes);
            bw.write_all(bytes)
        };
        wh(MAGIC_V4)?;
        wh(&(table.row_count as u64).to_le_bytes())?;
        wh(&table.series_count.to_le_bytes())?;
        wh(&(table.zones.len() as u32).to_le_bytes())?;
        wh(bytemuck::cast_slice(&table.zones))?;
        wh(bytemuck::cast_slice(&dir))?;
        let dir_crc = hdr_crc.finalize();
        bw.write_all(&dir_crc.to_le_bytes())?;

        for b in &blobs {
            bw.write_all(b)?;
        }
        bw.flush()?;
        bw.get_ref().sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    crate::format::fsync_parent(path)?;
    Ok(std::fs::metadata(path)?.len())
}

/// Read and CRC-verify ONLY the header + zone maps + granule directory.
/// Never reads or allocates the payload!
pub fn read_header_v4(path: &Path) -> std::io::Result<SpdbV4Header> {
    let mut f = File::open(path)?;
    let file_len = f.metadata()?.len();
    if file_len < 28 {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "SPDB0004 file too short"));
    }

    let mut hdr = [0u8; 24];
    f.read_exact(&mut hdr)?;
    if &hdr[..8] != MAGIC_V4 {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "not SPDB0004"));
    }
    let row_count = u64::from_le_bytes(hdr[8..16].try_into().unwrap()) as usize;
    let series_count = u32::from_le_bytes(hdr[16..20].try_into().unwrap());
    let zone_count = u32::from_le_bytes(hdr[20..24].try_into().unwrap()) as usize;

    if zone_count != row_count.div_ceil(GRANULE_SIZE) {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "SPDB0004 zone_count mismatch"));
    }

    let z_bytes = zone_count as u64 * std::mem::size_of::<GranuleZone>() as u64;
    let d_bytes = zone_count as u64 * std::mem::size_of::<GranuleDirEntry>() as u64;
    let meta_end = 24u64
        .checked_add(z_bytes)
        .and_then(|v| v.checked_add(d_bytes))
        .and_then(|v| v.checked_add(4))
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "SPDB0004 header overflow"))?;
    if meta_end > file_len {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "SPDB0004 truncated directory"));
    }

    let mut z_raw = vec![0u8; z_bytes as usize];
    f.read_exact(&mut z_raw)?;
    let mut d_raw = vec![0u8; d_bytes as usize];
    f.read_exact(&mut d_raw)?;
    let mut crc_buf = [0u8; 4];
    f.read_exact(&mut crc_buf)?;
    let stored_crc = u32::from_le_bytes(crc_buf);

    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&hdr);
    hasher.update(&z_raw);
    hasher.update(&d_raw);
    let computed_crc = hasher.finalize();
    if stored_crc != computed_crc {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("SPDB0004 header/dir CRC mismatch: stored {stored_crc:#010x}, computed {computed_crc:#010x}"),
        ));
    }

    let mut zones = vec![GranuleZone::zeroed(); zone_count];
    bytemuck::cast_slice_mut(&mut zones).copy_from_slice(&z_raw);
    let mut dir = vec![GranuleDirEntry::zeroed(); zone_count];
    bytemuck::cast_slice_mut(&mut dir).copy_from_slice(&d_raw);

    Ok(SpdbV4Header {
        row_count,
        series_count,
        zones,
        dir,
        payload_start: meta_end,
    })
}

/// Lazily read, CRC-verify, and decode ONLY the requested granule indices.
/// Pruned granules are NEVER touched on disk!
pub fn load_granules_v4(
    path: &Path,
    hdr: &SpdbV4Header,
    indices: &[usize],
) -> std::io::Result<Vec<(Vec<u32>, Vec<u32>, Vec<u32>, Vec<f32>)>> {
    let mut f = File::open(path)?;
    let mut blobs = Vec::with_capacity(indices.len());
    for &idx in indices {
        let ent = hdr.dir[idx];
        let mut buf = vec![0u8; ent.len as usize];
        f.seek(SeekFrom::Start(hdr.payload_start + ent.offset))?;
        f.read_exact(&mut buf)?;
        let actual = crc32fast::hash(&buf);
        if actual != ent.crc32 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("granule {idx} CRC mismatch: stored {:#010x}, computed {actual:#010x}", ent.crc32),
            ));
        }
        blobs.push((idx, buf));
    }

    blobs
        .into_par_iter()
        .map(|(idx, buf)| {
            let mut cur = buf.as_slice();
            let expected_rows = hdr.zones[idx].row_count as usize;
            let ts = decode_u32_adaptive(&mut cur)?;
            let ser = decode_u32_adaptive(&mut cur)?;
            let reg = decode_u32_adaptive(&mut cur)?;
            let val = decode_f32_subblocked(&mut cur, expected_rows)?;
            Ok((ts, ser, reg, val))
        })
        .collect()
}

#[cfg(test)]
/// Verify header/directory CRC32 AND every single granule's CRC32.
pub fn verify_v4(path: &Path) -> std::io::Result<usize> {
    let hdr = read_header_v4(path)?;
    let mut f = File::open(path)?;
    for (idx, ent) in hdr.dir.iter().enumerate() {
        let mut buf = vec![0u8; ent.len as usize];
        f.seek(SeekFrom::Start(hdr.payload_start + ent.offset))?;
        f.read_exact(&mut buf)?;
        let actual = crc32fast::hash(&buf);
        if actual != ent.crc32 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("granule {idx} CRC mismatch: stored {:#010x}, computed {actual:#010x}", ent.crc32),
            ));
        }
    }
    Ok(hdr.dir.len())
}

pub fn load_spdb_v4(path: &Path) -> std::io::Result<ColumnTable> {
    let hdr = read_header_v4(path)?;
    let all: Vec<usize> = (0..hdr.zones.len()).collect();
    let decoded = load_granules_v4(path, &hdr, &all)?;

    let mut timestamp = Vec::with_capacity(hdr.row_count);
    let mut series_id = Vec::with_capacity(hdr.row_count);
    let mut region_id = Vec::with_capacity(hdr.row_count);
    let mut value = Vec::with_capacity(hdr.row_count);
    for (ts, ser, reg, val) in decoded {
        timestamp.extend(ts);
        series_id.extend(ser);
        region_id.extend(reg);
        value.extend(val);
    }
    let aggs = crate::format::build_granule_aggs(&timestamp, &region_id, &value);
    Ok(ColumnTable {
        row_count: hdr.row_count,
        series_count: hdr.series_count,
        series_id,
        timestamp,
        region_id,
        value,
        zones: hdr.zones,
        aggs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v4_roundtrip_bit_exact() {
        let orig = ColumnTable::generate_bls(20_000, 100);
        let p = std::env::temp_dir().join(format!("speedydb_v4_rt_{}.spdbv4", std::process::id()));
        save_spdb_v4(&orig, &p).unwrap();
        assert_eq!(verify_v4(&p).unwrap(), orig.zones.len());
        let dec = load_spdb_v4(&p).unwrap();
        assert_eq!(dec.timestamp, orig.timestamp);
        assert_eq!(dec.series_id, orig.series_id);
        assert_eq!(dec.region_id, orig.region_id);
        for (&a, &b) in orig.value.iter().zip(&dec.value) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
        let _ = std::fs::remove_file(&p);
    }

    #[test]
    fn v4_lazy_granule_skips_corrupt_pruned_granule_and_catches_when_read() {
        let orig = ColumnTable::generate_bls(25_000, 100); // 4 granules: 0, 1, 2, 3
        let p = std::env::temp_dir().join(format!("speedydb_v4_corrupt_{}.spdbv4", std::process::id()));
        save_spdb_v4(&orig, &p).unwrap();

        // Corrupt 1 byte inside granule 2
        let hdr = read_header_v4(&p).unwrap();
        let mut bytes = std::fs::read(&p).unwrap();
        let target = (hdr.payload_start + hdr.dir[2].offset + 10) as usize;
        bytes[target] ^= 0xFF;
        std::fs::write(&p, &bytes).unwrap();

        // Reading granules [0, 1, 3] (granule 2 pruned!) MUST succeed!
        let ok = load_granules_v4(&p, &hdr, &[0, 1, 3]).unwrap();
        assert_eq!(ok.len(), 3);

        // Reading granule [2] MUST fail with CRC mismatch!
        let err = load_granules_v4(&p, &hdr, &[2]).unwrap_err();
        assert!(err.to_string().contains("granule 2 CRC mismatch"), "{err}");

        // Full verify MUST fail!
        let verr = verify_v4(&p).unwrap_err();
        assert!(verr.to_string().contains("granule 2 CRC mismatch"), "{verr}");

        let _ = std::fs::remove_file(&p);
    }
}
