// The dashboard index of a general table: its time column (i64), value columns (f64) and group
// columns (u32 dictionary ids), in granules of `GRANULE` rows with stored totals.
//
// * Tail rows (not yet folded into a part) live in memory as `IndexCols`.
// * A folded part has a side file `part-N.dash`: a header, the granule table (time range, per
//   value column sum/min/max/NaN count, and per group column sparse per-group totals), then the
//   raw index columns. Only the header and granule table are kept in RAM; edge granules read
//   their rows from the file on demand (page cache), so memory does not grow with table size.
// * Queries (`agg`, `topk`, `find`, `ohlc`, `latest`) use a granule's stored totals when it lies
//   wholly inside the request, and scan its rows otherwise.

use rayon::prelude::*;
use std::collections::{BinaryHeap, HashMap};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const GRANULE: usize = 65_536;
/// Per-granule group totals are kept when a granule has at most this many distinct groups.
pub const MAX_GROUP_ENTRIES: usize = 4096;
const MAGIC: &[u8; 8] = b"SPDASH1\0";
/// v2: the index columns stored per granule as compressed blocks (see `write_dash`).
const MAGIC2: &[u8; 8] = b"SPDASH2\0";
/// v3: v2 plus each value statistic's mean and M2 (sum of squared deviations from the mean),
/// for VARIANCE / STDDEV from stored totals. v1/v2 files read with M2 unknown (NaN).
const MAGIC3: &[u8; 8] = b"SPDASH3\0";


/// Group dictionary key.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Key {
    Null,
    I(i64),
    S(String),
}

impl Key {
    pub fn to_json(&self) -> String {
        match self {
            Key::Null => "null".into(),
            Key::I(i) => i.to_string(),
            Key::S(s) => format!("\"{}\"", crate::server::json_escape(s)),
        }
    }
}

/// One group column's dictionary (key <-> dense id), append-only.
#[derive(Default, Clone)]
pub struct Dict {
    pub keys: Vec<Key>,
    pub ids: HashMap<Key, u32>,
}

impl Dict {
    pub fn id(&mut self, k: Key) -> u32 {
        if let Some(&i) = self.ids.get(&k) {
            return i;
        }
        let i = self.keys.len() as u32;
        self.keys.push(k.clone());
        self.ids.insert(k, i);
        i
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&(self.keys.len() as u64).to_le_bytes());
        for k in &self.keys {
            match k {
                Key::Null => b.push(0),
                Key::I(i) => {
                    b.push(1);
                    b.extend_from_slice(&i.to_le_bytes());
                }
                Key::S(s) => {
                    b.push(2);
                    b.extend_from_slice(&(s.len() as u32).to_le_bytes());
                    b.extend_from_slice(s.as_bytes());
                }
            }
        }
        b
    }

    pub fn decode(b: &[u8]) -> Result<Self, String> {
        let bad = || "corrupt dictionary file".to_string();
        let mut d = Dict::default();
        let n = u64::from_le_bytes(b.get(0..8).ok_or_else(bad)?.try_into().unwrap());
        let mut p = 8;
        for _ in 0..n {
            let tag = *b.get(p).ok_or_else(bad)?;
            p += 1;
            let k = match tag {
                0 => Key::Null,
                1 => {
                    let v = i64::from_le_bytes(b.get(p..p + 8).ok_or_else(bad)?.try_into().unwrap());
                    p += 8;
                    Key::I(v)
                }
                2 => {
                    let l = u32::from_le_bytes(b.get(p..p + 4).ok_or_else(bad)?.try_into().unwrap()) as usize;
                    p += 4;
                    let s = std::str::from_utf8(b.get(p..p + l).ok_or_else(bad)?).map_err(|_| bad())?.to_string();
                    p += l;
                    Key::S(s)
                }
                _ => return Err(bad()),
            };
            d.id(k);
        }
        Ok(d)
    }
}

/// Index columns of a run of rows.
#[derive(Clone, Default)]
pub struct IndexCols {
    pub t: Vec<i64>,
    pub v: Vec<Vec<f64>>,
    pub g: Vec<Vec<u32>>,
    /// A full tail chunk's stored totals, built on first use (a full chunk never changes), so
    /// queries during ingest read the tail's totals as they do a part granule's.
    pub totals: std::sync::OnceLock<Granule>,
    /// Lowest and highest time of a full chunk, computed on first use (cheaper than `totals`).
    pub t_bounds: std::sync::OnceLock<(i64, i64)>,
}

impl IndexCols {
    pub fn new(nv: usize, ng: usize) -> Self {
        Self { t: Vec::new(), v: vec![Vec::new(); nv], g: vec![Vec::new(); ng], totals: Default::default(), t_bounds: Default::default() }
    }
    pub fn len(&self) -> usize {
        self.t.len()
    }
    pub fn extend(&mut self, o: &IndexCols) {
        self.totals = Default::default();
        self.t_bounds = Default::default();
        self.t.extend_from_slice(&o.t);
        for (a, b) in self.v.iter_mut().zip(&o.v) {
            a.extend_from_slice(b);
        }
        for (a, b) in self.g.iter_mut().zip(&o.g) {
            a.extend_from_slice(b);
        }
    }
    pub fn drain_front(&mut self, n: usize) {
        self.totals = Default::default();
        self.t.drain(..n);
        for c in &mut self.v {
            c.drain(..n);
        }
        for c in &mut self.g {
            c.drain(..n);
        }
    }
    pub fn truncate(&mut self, n: usize) {
        self.totals = Default::default();
        self.t.truncate(n);
        for c in &mut self.v {
            c.truncate(n);
        }
        for c in &mut self.g {
            c.truncate(n);
        }
    }
    pub fn slice(&self, a: usize, b: usize) -> IndexCols {
        IndexCols {
            t: self.t[a..b].to_vec(),
            v: self.v.iter().map(|c| c[a..b].to_vec()).collect(),
            g: self.g.iter().map(|c| c[a..b].to_vec()).collect(),
            totals: Default::default(),
            t_bounds: Default::default(),
        }
    }
    /// Lowest and highest time of a full chunk (cached: a full chunk never changes).
    pub fn full_t_bounds(&self) -> Option<(i64, i64)> {
        (self.len() == GRANULE).then(|| *self.t_bounds.get_or_init(|| (self.t.iter().copied().min().unwrap_or(0), self.t.iter().copied().max().unwrap_or(0))))
    }
    /// This chunk's totals when it is a full granule (see `totals`).
    pub fn full_totals(&self) -> Option<&Granule> {
        (self.len() == GRANULE).then(|| self.totals.get_or_init(|| build_granules(self).pop().expect("one granule")))
    }
}

/// Sum / min / max / NaN count of one value column.
#[derive(Clone, Copy, Debug)]
pub struct VStat {
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub nan: u64,
    /// Mean of the non-NaN values (kept apart from sum / n, which loses digits at large
    /// values) and their sum of squared deviations from it (NaN: unknown, old files).
    pub mean: f64,
    pub m2: f64,
    /// Non-NaN values added (while building; not stored).
    k: u64,
}

#[cfg(test)]
pub static NO_M2: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

impl VStat {
    fn new() -> Self {
        Self { sum: 0.0, min: f64::INFINITY, max: f64::NEG_INFINITY, nan: 0, mean: 0.0, m2: 0.0, k: 0 }
    }
    #[inline]
    fn add(&mut self, x: f64) {
        if x.is_nan() {
            self.nan += 1;
        } else {
            #[cfg(test)]
            if NO_M2.load(std::sync::atomic::Ordering::Relaxed) {
                self.sum += x;
                self.min = self.min.min(x);
                self.max = self.max.max(x);
                return;
            }
            // Welford
            self.k += 1;
            let d = x - self.mean;
            self.mean += d / self.k as f64;
            self.m2 += d * (x - self.mean);
            self.sum += x;
            self.min = self.min.min(x);
            self.max = self.max.max(x);
        }
    }
}

/// Sparse per-group totals of a granule (sorted by gid). `stats[i * nv + j]`: group i, value j.
#[derive(Clone, Debug, Default)]
pub struct GroupTotals {
    pub gids: Vec<u32>,
    pub counts: Vec<u64>,
    pub stats: Vec<VStat>,
}

#[derive(Clone, Debug)]
pub struct Granule {
    pub start: u64,
    pub len: u32,
    pub t_lo: i64,
    pub t_hi: i64,
    pub v: Vec<VStat>,
    pub g: Vec<Option<GroupTotals>>,
}

pub fn build_granules(c: &IndexCols) -> Vec<Granule> {
    let n = c.len();
    let starts: Vec<usize> = (0..n).step_by(GRANULE).collect();
    starts
        .par_iter()
        .map(|&a| {
            let b = (a + GRANULE).min(n);
            let (mut lo, mut hi) = (i64::MAX, i64::MIN);
            for &t in &c.t[a..b] {
                lo = lo.min(t);
                hi = hi.max(t);
            }
            let v: Vec<VStat> = c
                .v
                .iter()
                .map(|col| {
                    let mut s = VStat::new();
                    for &x in &col[a..b] {
                        s.add(x);
                    }
                    s
                })
                .collect();
            let nv = c.v.len();
            let g = c
                .g
                .iter()
                .map(|col| {
                    let mut m: HashMap<u32, (u64, Vec<VStat>)> = HashMap::new();
                    for i in a..b {
                        let e = m.entry(col[i]).or_insert_with(|| (0, vec![VStat::new(); nv]));
                        e.0 += 1;
                        for j in 0..nv {
                            e.1[j].add(c.v[j][i]);
                        }
                        if m.len() > MAX_GROUP_ENTRIES {
                            return None;
                        }
                    }
                    let mut e: Vec<_> = m.into_iter().collect();
                    e.sort_unstable_by_key(|x| x.0);
                    let mut gt = GroupTotals::default();
                    for (gid, (cnt, st)) in e {
                        gt.gids.push(gid);
                        gt.counts.push(cnt);
                        gt.stats.extend(st);
                    }
                    Some(gt)
                })
                .collect();
            Granule { start: a as u64, len: (b - a) as u32, t_lo: lo, t_hi: hi, v, g }
        })
        .collect()
}

// ---------------------------------------------------------------------------------------------
// Side file

struct W(Vec<u8>);
impl W {
    fn u32(&mut self, x: u32) {
        self.0.extend_from_slice(&x.to_le_bytes());
    }
    fn u64(&mut self, x: u64) {
        self.0.extend_from_slice(&x.to_le_bytes());
    }
    fn i64(&mut self, x: i64) {
        self.0.extend_from_slice(&x.to_le_bytes());
    }
    fn f64(&mut self, x: f64) {
        self.0.extend_from_slice(&x.to_le_bytes());
    }
    fn vstat(&mut self, s: &VStat) {
        self.f64(s.sum);
        self.f64(s.min);
        self.f64(s.max);
        self.u64(s.nan);
    }
    /// v3 statistic: v1/v2's, then M2.
    fn vstat3(&mut self, s: &VStat) {
        self.vstat(s);
        self.f64(s.mean);
        self.f64(s.m2);
    }
}

struct R<'a>(&'a [u8], usize);
impl R<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], String> {
        let s = self.0.get(self.1..self.1 + n).ok_or("truncated .dash file")?;
        self.1 += n;
        Ok(s)
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn i64(&mut self) -> Result<i64, String> {
        Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn f64(&mut self) -> Result<f64, String> {
        Ok(f64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn vstat(&mut self, v3: bool) -> Result<VStat, String> {
        let (sum, min, max, nan) = (self.f64()?, self.f64()?, self.f64()?, self.u64()?);
        let (mean, m2) = if v3 { (self.f64()?, self.f64()?) } else { (f64::NAN, f64::NAN) };
        Ok(VStat { sum, min, max, nan, mean, m2, k: 0 })
    }
}





// ---- Integer blocks (codec 3, or 4 = the same wrapped in lz4) -----------------------------------
//
// [codec][kind: 0 FOR, 1 delta-FOR][width bytes: 0,1,2,4,8][scale][base i64][first i64]
// then `width`-byte little-endian offsets from `base` (FOR) or deltas from the previous value
// minus `base` (delta-FOR, `first` is the first value). `scale` (floats only): 0..=9 means the
// values are i / 10^scale exactly, 255 means the integers are the f64 bit patterns.
// Byte-aligned widths decode with a widening loop the compiler vectorizes.

const INT_HDR: usize = 1 + 1 + 1 + 1 + 8 + 8;

fn width_for(range: u64) -> u8 {
    match range {
        0 => 0,
        r if r <= u8::MAX as u64 => 1,
        r if r <= u16::MAX as u64 => 2,
        r if r <= u32::MAX as u64 => 4,
        _ => 8,
    }
}

fn put_width(out: &mut Vec<u8>, x: u64, w: u8) {
    out.extend_from_slice(&x.to_le_bytes()[..w as usize]);
}

/// The smaller of the byte-aligned block (codec 3/4) and the bit-packed one (codec 5); the
/// bit-packed one only when it saves at least 15%, as byte-aligned offsets decode fastest.
fn encode_ints(vals: &[i64], scale: u8) -> Vec<u8> {
    let aligned = encode_ints_aligned(vals, scale);
    let best = match encode_ints_packed(vals, scale) {
        Some(p) if p.len() * 100 < aligned.len() * 85 => p,
        _ => aligned,
    };
    // double-delta (codec 6) when it saves at least 15% more (it decodes with a running sum)
    let best = match encode_double_delta(vals, scale) {
        Some(d) if d.len() * 100 < best.len() * 85 => d,
        _ => best,
    };
    // Run-length (codec 8): group ids in (group, time) order are a few long runs. Patched deltas
    // (codec 9): time in (group, time) order rises within each group and jumps back at each
    // group's start, which makes every delta field as wide as the largest jump; the jumps go to an
    // exception list instead. Each only when it saves at least 15% (neither reads in place).
    let best = match encode_rle(vals, scale) {
        Some(r) if r.len() * 100 < best.len() * 85 => r,
        _ => best,
    };
    match encode_patched_delta(vals, scale) {
        Some(d) if d.len() * 100 < best.len() * 85 => d,
        _ => best,
    }
}

/// `vals` packed LSB first in `bits` bits each, plus 8 zero bytes (what `unpack_map` reads).
fn pack_bits(out: &mut Vec<u8>, vals: impl Iterator<Item = u64>, bits: u32) {
    let mut acc: u128 = 0;
    let mut nacc = 0u32;
    for v in vals {
        acc |= (v as u128) << nacc;
        nacc += bits;
        while nacc >= 8 {
            out.push(acc as u8);
            acc >>= 8;
            nacc -= 8;
        }
    }
    if nacc > 0 {
        out.push(acc as u8);
    }
    out.extend_from_slice(&[0u8; 8]);
}

fn bits_for(x: u64) -> u32 {
    64 - x.leading_zeros()
}

/// Codec 8 (run-length): [8][value bits][length bits][scale][base i64][runs u32][0 u32], then
/// each run's value - base packed, then each run's length - 1 packed (`pack_bits`).
fn encode_rle(vals: &[i64], scale: u8) -> Option<Vec<u8>> {
    if vals.len() < 2 {
        return None;
    }
    let mut runs: Vec<(i64, u64)> = Vec::new();
    for &v in vals {
        match runs.last_mut() {
            Some((x, l)) if *x == v => *l += 1,
            _ => runs.push((v, 1)),
        }
    }
    // a quick bound: runs alone must be well under one field per row
    if runs.len() * 4 > vals.len() {
        return None;
    }
    let base = runs.iter().map(|r| r.0).min()?;
    let vb = bits_for(runs.iter().map(|r| r.0.wrapping_sub(base) as u64).max()?);
    let lb = bits_for(runs.iter().map(|r| r.1 - 1).max()?);
    if vb > 56 || lb > 56 {
        return None;
    }
    let mut out = Vec::with_capacity(20 + (runs.len() * (vb + lb) as usize).div_ceil(8) + 16);
    out.extend_from_slice(&[8, vb as u8, lb as u8, scale]);
    out.extend_from_slice(&base.to_le_bytes());
    out.extend_from_slice(&(runs.len() as u32).to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    pack_bits(&mut out, runs.iter().map(|r| r.0.wrapping_sub(base) as u64), vb);
    pack_bits(&mut out, runs.iter().map(|r| r.1 - 1), lb);
    Some(out)
}

fn decode_rle(block: &[u8], n: usize) -> Result<(Vec<i64>, u8), String> {
    if block.len() < 36 || block[0] != 8 {
        return Err("corrupt .dash block".into());
    }
    let (vb, lb, scale) = (block[1], block[2], block[3]);
    let base = i64::from_le_bytes(block[4..12].try_into().unwrap());
    let runs = u32::from_le_bytes(block[12..16].try_into().unwrap()) as usize;
    let vlen = (runs * vb as usize).div_ceil(8) + 8;
    if block.len() < 20 + vlen {
        return Err("corrupt .dash block".into());
    }
    let vals = unpack_map(&block[20..20 + vlen], vb, runs, |q| base.wrapping_add(q as i64))?;
    let lens = unpack_map(&block[20 + vlen..], lb, runs, |q| q as usize + 1)?;
    let mut out = Vec::with_capacity(n);
    for (v, l) in vals.into_iter().zip(lens) {
        out.extend(std::iter::repeat_n(v, l));
    }
    if out.len() != n {
        return Err("corrupt .dash block".into());
    }
    Ok((out, scale))
}

/// Codec 9 (patched deltas, as in PFOR): [9][bits][scale][0][first i64][base i64][exceptions u32][0 u32]
/// then each delta - base in `bits` bits (`pack_bits`; an exception's field is 0), then the
/// exceptions as (row u32, delta i64). `bits` is picked for the fewest bytes in all.
fn encode_patched_delta(vals: &[i64], scale: u8) -> Option<Vec<u8>> {
    if vals.len() < 3 {
        return None;
    }
    let d: Vec<i64> = vals.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();
    let base = d.iter().copied().filter(|&x| x >= 0).min()?;
    // fields by bit length; negative deltas are always exceptions
    let mut hist = [0usize; 65];
    let mut neg = 0usize;
    for &x in &d {
        if x < base {
            neg += 1;
        } else {
            hist[bits_for(x.wrapping_sub(base) as u64) as usize] += 1;
        }
    }
    let m = d.len();
    let (mut best_b, mut best_cost, mut above) = (0u32, usize::MAX, m - neg - hist[0]);
    for b in 0..=56u32 {
        if b > 0 {
            above -= hist[b as usize];
        }
        let cost = (m * b as usize).div_ceil(8) + 12 * (neg + above);
        if cost < best_cost {
            (best_b, best_cost) = (b, cost);
        }
    }
    let b = best_b;
    let fits = |x: i64| x >= base && bits_for(x.wrapping_sub(base) as u64) <= b;
    let exc: Vec<(u32, i64)> = d.iter().enumerate().filter(|(_, x)| !fits(**x)).map(|(i, &x)| (i as u32, x)).collect();
    // mostly exceptions: not this codec's data
    if exc.len() * 8 > m {
        return None;
    }
    let mut out = Vec::with_capacity(28 + best_cost + 8);
    out.extend_from_slice(&[9, b as u8, scale, 0]);
    out.extend_from_slice(&vals[0].to_le_bytes());
    out.extend_from_slice(&base.to_le_bytes());
    out.extend_from_slice(&(exc.len() as u32).to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    pack_bits(&mut out, d.iter().map(|&x| if fits(x) { x.wrapping_sub(base) as u64 } else { 0 }), b);
    for (i, x) in exc {
        out.extend_from_slice(&i.to_le_bytes());
        out.extend_from_slice(&x.to_le_bytes());
    }
    Some(out)
}

fn decode_patched_delta(block: &[u8], n: usize) -> Result<(Vec<i64>, u8), String> {
    if block.len() < 36 || block[0] != 9 || n == 0 {
        return Err("corrupt .dash block".into());
    }
    let (bits, scale) = (block[1], block[2]);
    let first = i64::from_le_bytes(block[4..12].try_into().unwrap());
    let base = i64::from_le_bytes(block[12..20].try_into().unwrap());
    let ne = u32::from_le_bytes(block[20..24].try_into().unwrap()) as usize;
    let m = n - 1;
    let flen = (m * bits as usize).div_ceil(8) + 8;
    if block.len() != 28 + flen + 12 * ne {
        return Err("corrupt .dash block".into());
    }
    let mut d = unpack_map(&block[28..28 + flen], bits, m, |q| base.wrapping_add(q as i64))?;
    for e in block[28 + flen..].chunks_exact(12) {
        let i = u32::from_le_bytes(e[..4].try_into().unwrap()) as usize;
        *d.get_mut(i).ok_or("corrupt .dash block")? = i64::from_le_bytes(e[4..].try_into().unwrap());
    }
    let mut out = Vec::with_capacity(n);
    let mut acc = first;
    out.push(acc);
    for x in d {
        acc = acc.wrapping_add(x);
        out.push(acc);
    }
    Ok((out, scale))
}

#[inline]
fn zigzag(x: i64) -> u64 {
    ((x << 1) ^ (x >> 63)) as u64
}
#[inline]
fn unzigzag(x: u64) -> i64 {
    ((x >> 1) as i64) ^ -((x & 1) as i64)
}

/// Codec 6 (from ClickHouse `DoubleDelta`): [6][bits][scale][0][first i64][first delta i64],
/// then each zigzag delta-of-deltas in `bits` bits (as codec 5), plus 8 zero bytes. Small for
/// times at a steady rate with jitter, where deltas vary but change little.
fn encode_double_delta(vals: &[i64], scale: u8) -> Option<Vec<u8>> {
    if vals.len() < 3 {
        return None;
    }
    let d1 = vals[1].wrapping_sub(vals[0]);
    let dd = |i: usize| zigzag(vals[i].wrapping_sub(vals[i - 1]).wrapping_sub(vals[i - 1].wrapping_sub(vals[i - 2])));
    let mx = (2..vals.len()).map(dd).max().unwrap_or(0);
    let bits = 64 - mx.leading_zeros();
    if bits > 56 {
        return None;
    }
    let m = vals.len() - 2;
    let mut out = Vec::with_capacity(20 + (m * bits as usize).div_ceil(8) + 8);
    out.extend_from_slice(&[6, bits as u8, scale, 0]);
    out.extend_from_slice(&vals[0].to_le_bytes());
    out.extend_from_slice(&d1.to_le_bytes());
    let mut acc: u128 = 0;
    let mut nacc = 0u32;
    for i in 2..vals.len() {
        acc |= (dd(i) as u128) << nacc;
        nacc += bits;
        while nacc >= 8 {
            out.push(acc as u8);
            acc >>= 8;
            nacc -= 8;
        }
    }
    if nacc > 0 {
        out.push(acc as u8);
    }
    out.extend_from_slice(&[0u8; 8]);
    Some(out)
}

fn decode_double_delta(block: &[u8], n: usize) -> Result<(Vec<i64>, u8), String> {
    if block.len() < 28 || block[0] != 6 {
        return Err("corrupt .dash block".into());
    }
    let (bits, scale) = (block[1], block[2]);
    let first = i64::from_le_bytes(block[4..12].try_into().unwrap());
    let d1 = i64::from_le_bytes(block[12..20].try_into().unwrap());
    let mut out = Vec::with_capacity(n);
    if n == 0 {
        return Ok((out, scale));
    }
    out.push(first);
    if n == 1 {
        return Ok((out, scale));
    }
    let (mut v, mut d) = (first.wrapping_add(d1), d1);
    out.push(v);
    for dd in unpack_map(&block[20..], bits, n - 2, unzigzag)? {
        d = d.wrapping_add(dd);
        v = v.wrapping_add(d);
        out.push(v);
    }
    Ok((out, scale))
}

/// Codec 7 (Gorilla, from Facebook's time-series paper as in ClickHouse): [7][0][0][0][first
/// f64 bits], then per value the XOR with the previous one: `0` (same value), `10` + the bits
/// inside the previous window, or `11` + 5 bits leading zeros + 6 bits length + the bits; LSB
/// first, plus 8 zero bytes. For floats that are not exact decimals but change little.
fn encode_gorilla(v: &[f64]) -> Option<Vec<u8>> {
    let first = *v.first()?;
    let mut out = Vec::with_capacity(v.len() * 4 + 20);
    out.extend_from_slice(&[7, 0, 0, 0]);
    out.extend_from_slice(&first.to_bits().to_le_bytes());
    let mut acc: u128 = 0;
    let mut nacc = 0u32;
    let mut put = |x: u64, nbits: u32, out: &mut Vec<u8>| {
        if nbits == 0 {
            return;
        }
        let x = if nbits == 64 { x } else { x & ((1u64 << nbits) - 1) };
        acc |= (x as u128) << nacc;
        nacc += nbits;
        while nacc >= 8 {
            out.push(acc as u8);
            acc >>= 8;
            nacc -= 8;
        }
    };
    let (mut prev, mut lead, mut trail) = (first.to_bits(), 65u32, 0u32);
    for x in &v[1..] {
        let b = x.to_bits();
        let xr = b ^ prev;
        prev = b;
        if xr == 0 {
            put(0, 1, &mut out);
            continue;
        }
        let (l, t) = (xr.leading_zeros().min(31), xr.trailing_zeros());
        if lead <= 64 && l >= lead && t >= trail {
            put(0b01, 2, &mut out);
            put(xr >> trail, 64 - lead - trail, &mut out);
        } else {
            let len = 64 - l - t;
            put(0b11, 2, &mut out);
            put(l as u64, 5, &mut out);
            put((len & 63) as u64, 6, &mut out);
            put(xr >> t, len, &mut out);
            (lead, trail) = (l, t);
        }
    }
    if nacc > 0 {
        out.push(acc as u8);
    }
    out.extend_from_slice(&[0u8; 8]);
    Some(out)
}

fn decode_gorilla(block: &[u8], n: usize) -> Result<Vec<f64>, String> {
    if block.len() < 20 || block[0] != 7 {
        return Err("corrupt .dash block".into());
    }
    let mut out = Vec::with_capacity(n);
    if n == 0 {
        return Ok(out);
    }
    let data = &block[12..];
    let mut pos = 0usize; // bit position
    let mut get = |nbits: u32| -> Result<u64, String> {
        if nbits == 0 {
            return Ok(0);
        }
        let byte = pos >> 3;
        if byte >= data.len() {
            return Err("corrupt .dash block".into());
        }
        let mut w = [0u8; 16];
        let k = (data.len() - byte).min(16);
        w[..k].copy_from_slice(&data[byte..byte + k]);
        let x = (u128::from_le_bytes(w) >> (pos & 7)) as u64;
        pos += nbits as usize;
        Ok(if nbits == 64 { x } else { x & ((1u64 << nbits) - 1) })
    };
    let mut prev = u64::from_le_bytes(block[4..12].try_into().unwrap());
    out.push(f64::from_bits(prev));
    let (mut lead, mut trail) = (0u32, 0u32);
    for _ in 1..n {
        if get(1)? == 0 {
            out.push(f64::from_bits(prev));
            continue;
        }
        if get(1)? == 1 {
            lead = get(5)? as u32;
            let len = match get(6)? as u32 {
                0 => 64,
                l => l,
            };
            if lead + len > 64 {
                return Err("corrupt .dash block".into());
            }
            trail = 64 - lead - len;
        }
        let len = 64 - lead - trail;
        prev ^= get(len)? << trail;
        out.push(f64::from_bits(prev));
    }
    Ok(out)
}

fn gcd(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

/// Codec 5: [5][kind][bits][scale][base i64][first i64][div i64], then each offset / div in
/// `bits` bits, little-endian bit order, plus 8 zero bytes so every read can load a u64.
/// kind 0: value = base + q·div; kind 1: value[0] = first, value[i] = value[i-1] + base + q·div.
fn encode_ints_packed(vals: &[i64], scale: u8) -> Option<Vec<u8>> {
    if vals.len() < 2 {
        return None;
    }
    let pack = |kind: u8, base: i64, first: i64, offs: &mut dyn Iterator<Item = u64>, m: usize, div: u64, maxq: u64| -> Vec<u8> {
        let bits = 64 - maxq.leading_zeros();
        let mut out = Vec::with_capacity(28 + (m * bits as usize).div_ceil(8) + 8);
        out.extend_from_slice(&[5, kind, bits as u8, scale]);
        out.extend_from_slice(&base.to_le_bytes());
        out.extend_from_slice(&first.to_le_bytes());
        out.extend_from_slice(&(div as i64).to_le_bytes());
        let mut acc: u128 = 0;
        let mut nacc = 0u32;
        for o in offs {
            acc |= ((o / div) as u128) << nacc;
            nacc += bits;
            while nacc >= 8 {
                out.push(acc as u8);
                acc >>= 8;
                nacc -= 8;
            }
        }
        if nacc > 0 {
            out.push(acc as u8);
        }
        out.extend_from_slice(&[0u8; 8]);
        out
    };
    let stats = |offs: &mut dyn Iterator<Item = u64>| -> (u64, u64) {
        let (mut g, mut mx) = (0u64, 0u64);
        for o in offs {
            if g != 1 {
                g = gcd(g, o);
            }
            mx = mx.max(o);
        }
        let g = g.max(1);
        (g, mx / g)
    };
    let (lo, _) = vals.iter().fold((i64::MAX, i64::MIN), |(a, b), &x| (a.min(x), b.max(x)));
    let dlo = vals.windows(2).map(|w| w[1].wrapping_sub(w[0])).min().unwrap();
    let (fg, fq) = stats(&mut vals.iter().map(|&x| x.wrapping_sub(lo) as u64));
    let (dg, dq) = stats(&mut vals.windows(2).map(|w| w[1].wrapping_sub(w[0]).wrapping_sub(dlo) as u64));
    let (fb, db) = (64 - fq.leading_zeros(), 64 - dq.leading_zeros());
    if fb.min(db) > 56 {
        return None;
    }
    Some(if db < fb {
        pack(1, dlo, vals[0], &mut vals.windows(2).map(|w| w[1].wrapping_sub(w[0]).wrapping_sub(dlo) as u64), vals.len() - 1, dg, dq)
    } else {
        pack(0, lo, 0, &mut vals.iter().map(|&x| x.wrapping_sub(lo) as u64), vals.len(), fg, fq)
    })
}

/// A codec 5 block: header, divisor and packed bytes.
fn packed_hdr(block: &[u8]) -> Result<(IntHdr, i64, &[u8]), String> {
    if block.len() < 36 || block[0] != 5 {
        return Err("corrupt .dash block".into());
    }
    let h = IntHdr {
        kind: block[1],
        w: block[2],
        scale: block[3],
        base: i64::from_le_bytes(block[4..12].try_into().unwrap()),
        first: i64::from_le_bytes(block[12..20].try_into().unwrap()),
    };
    let div = i64::from_le_bytes(block[20..28].try_into().unwrap());
    Ok((h, div, &block[28..]))
}

/// The `m` packed quotients of a codec 5 block, each passed through `f(q)`.
fn unpack_map<T>(data: &[u8], bits: u8, m: usize, f: impl Fn(u64) -> T) -> Result<Vec<T>, String> {
    if bits > 56 || data.len() < (m * bits as usize).div_ceil(8) + 8 {
        return Err("corrupt .dash block".into());
    }
    if bits == 0 {
        return Ok((0..m).map(|_| f(0)).collect());
    }
    let mask = (1u64 << bits) - 1;
    let b = bits as usize;
    let p = data.as_ptr();
    Ok((0..m)
        .map(|i| {
            let bit = i * b;
            // SAFETY: data holds (m·bits)/8 rounded up plus 8 bytes (checked above), so the 8
            // bytes from bit/8 are in bounds for every i < m.
            let w = u64::from_le(unsafe { std::ptr::read_unaligned(p.add(bit >> 3) as *const u64) });
            f((w >> (bit & 7)) & mask)
        })
        .collect())
}

/// `unpack_map` into `out` (cleared; its allocation reused).
fn unpack_into<T>(data: &[u8], bits: u8, m: usize, f: impl Fn(u64) -> T, out: &mut Vec<T>) -> Result<(), String> {
    if bits > 56 || data.len() < (m * bits as usize).div_ceil(8) + 8 {
        return Err("corrupt .dash block".into());
    }
    out.clear();
    if bits == 0 {
        out.extend((0..m).map(|_| f(0)));
        return Ok(());
    }
    // S5: a loop per width (constant offsets and shifts, unrolled by 8) for the usual widths
    macro_rules! fixed {
        ($($w:literal)*) => {
            match bits {
                $($w => {
                    let full = unpack_fixed::<$w, T>(data, m, &f, out);
                    tail_into(data, bits, full, m, &f, out);
                    return Ok(());
                })*
                _ => {}
            }
        };
    }
    fixed!(1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32);
    let mask = (1u64 << bits) - 1;
    let b = bits as usize;
    let p = data.as_ptr();
    out.extend((0..m).map(|i| {
        let bit = i * b;
        // SAFETY: as in `unpack_map`: the 8 bytes from bit/8 are in bounds for every i < m.
        let w = u64::from_le(unsafe { std::ptr::read_unaligned(p.add(bit >> 3) as *const u64) });
        f((w >> (bit & 7)) & mask)
    }));
    Ok(())
}

/// The first `m / 8 * 8` values of a `B`-bit packing into `out`: each group of 8 values
/// starts on a byte (8·B bits = B bytes), so every load offset and shift is a constant. Returns
/// how many were unpacked. Caller: `data` holds the packing plus 8 bytes (`unpack_into`).
#[inline(always)]
fn unpack_fixed<const B: usize, T>(data: &[u8], m: usize, f: &impl Fn(u64) -> T, out: &mut Vec<T>) -> usize {
    let groups = m / 8;
    let mask = (1u64 << B) - 1;
    out.reserve(groups * 8);
    let p = data.as_ptr();
    for g in 0..groups {
        let base = g * B;
        let v: [u64; 8] = std::array::from_fn(|k| {
            let bit = k * B;
            // SAFETY: byte base + bit/8 + 8 <= (m·B)/8 + 8 <= data.len() (checked by the caller).
            let w = u64::from_le(unsafe { std::ptr::read_unaligned(p.add(base + (bit >> 3)) as *const u64) });
            (w >> (bit & 7)) & mask
        });
        out.extend(v.map(f));
    }
    groups * 8
}

/// Values `from..m` of a `bits`-bit packing appended to `out`.
fn tail_into<T>(data: &[u8], bits: u8, from: usize, m: usize, f: &impl Fn(u64) -> T, out: &mut Vec<T>) {
    let mask = (1u64 << bits) - 1;
    let b = bits as usize;
    let p = data.as_ptr();
    out.extend((from..m).map(|i| {
        let bit = i * b;
        // SAFETY: as in `unpack_map`.
        let w = u64::from_le(unsafe { std::ptr::read_unaligned(p.add(bit >> 3) as *const u64) });
        f((w >> (bit & 7)) & mask)
    }));
}

/// A block decoded into `out` (cleared, allocation reused). Bit-packed blocks (codec 5, the
/// usual case) decode in one pass with no intermediate vector; others through `decode_col`.
fn decode_col_into<T: bytemuck::Pod + 'static>(buf: &[u8], n: usize, kind: Kind, out: &mut Vec<T>) -> Result<(), String> {
    if buf.first() == Some(&5) {
        let (h, div, data) = packed_hdr(buf)?;
        let size = std::mem::size_of::<T>();
        // `T` is i64 for time, f64 for values, u32 for groups (`decode_col`'s contract)
        match (kind, size, h.kind) {
            (Kind::T, 8, 0) => {
                let o: &mut Vec<i64> = cast_vec_mut(out)?;
                return unpack_into(data, h.w, n, |q| h.base.wrapping_add((q as i64).wrapping_mul(div)), o);
            }
            (Kind::T, 8, _) if n > 0 => {
                let o: &mut Vec<i64> = cast_vec_mut(out)?;
                unpack_into(data, h.w, n - 1, |q| h.base.wrapping_add((q as i64).wrapping_mul(div)), o)?;
                // running sum in place, then the first value in front
                let mut acc = h.first;
                for x in o.iter_mut() {
                    acc = acc.wrapping_add(*x);
                    *x = acc;
                }
                o.insert(0, h.first);
                return Ok(());
            }
            (Kind::V, 8, 0) if h.scale & F32_SCALE == 0 && (h.scale == 0 || (h.scale as usize) < POW10.len()) => {
                let o: &mut Vec<f64> = cast_vec_mut(out)?;
                if h.scale == 0 {
                    return unpack_into(data, h.w, n, |q| h.base.wrapping_add((q as i64).wrapping_mul(div)) as f64, o);
                }
                let p = POW10[h.scale as usize];
                return unpack_into(data, h.w, n, |q| h.base.wrapping_add((q as i64).wrapping_mul(div)) as f64 / p, o);
            }
            (Kind::V, 8, 0) if is_decimal_scale(h.scale) => {
                let o: &mut Vec<f64> = cast_vec_mut(out)?;
                let p = POW10[(h.scale & !F32_SCALE) as usize];
                return unpack_into(data, h.w, n, |q| ((h.base.wrapping_add((q as i64).wrapping_mul(div)) as f64 / p) as f32) as f64, o);
            }
            (Kind::G, 4, 0) => {
                let o: &mut Vec<u32> = cast_vec_mut(out)?;
                return unpack_into(data, h.w, n, |q| h.base.wrapping_add((q as i64).wrapping_mul(div)) as u32, o);
            }
            _ => {}
        }
    }
    let v = decode_col::<T>(buf, n, kind)?;
    out.clear();
    out.extend_from_slice(&v);
    Ok(())
}

/// The values at `idx` of a bit-packed FOR block (codec 5, kind 0) into `out`, or false for
/// any other block (the caller decodes the whole block).
fn gather_packed<T>(buf: &[u8], n: usize, idx: &[u32], f: impl Fn(i64, u8) -> T, out: &mut Vec<T>) -> Result<bool, String> {
    if buf.first() != Some(&5) {
        return Ok(false);
    }
    let (h, div, data) = packed_hdr(buf)?;
    if h.kind != 0 {
        return Ok(false);
    }
    if h.w > 56 || data.len() < (n * h.w as usize).div_ceil(8) + 8 || idx.last().is_some_and(|&i| i as usize >= n) {
        return Err("corrupt .dash block".into());
    }
    out.clear();
    let (b, mask, p) = (h.w as usize, if h.w == 0 { 0 } else { (1u64 << h.w) - 1 }, data.as_ptr());
    out.extend(idx.iter().map(|&i| {
        let bit = i as usize * b;
        // SAFETY: i < n (checked: idx ascending, last < n), so as in `unpack_map`.
        let w = u64::from_le(unsafe { std::ptr::read_unaligned(p.add(bit >> 3) as *const u64) });
        f(h.base.wrapping_add((((w >> (bit & 7)) & mask) as i64).wrapping_mul(div)), h.scale)
    }));
    Ok(true)
}

/// `&mut Vec<T>` as `&mut Vec<U>` for `T` and `U` the same type (checked by `TypeId`).
fn cast_vec_mut<T: 'static, U: 'static>(v: &mut Vec<T>) -> Result<&mut Vec<U>, String> {
    if std::any::TypeId::of::<T>() == std::any::TypeId::of::<U>() {
        // SAFETY: T and U are the same type.
        Ok(unsafe { &mut *(v as *mut Vec<T> as *mut Vec<U>) })
    } else {
        Err("block type mismatch".into())
    }
}

fn decode_packed(block: &[u8], n: usize) -> Result<(Vec<i64>, u8), String> {
    let (h, div, data) = packed_hdr(block)?;
    if h.kind == 0 {
        let out = unpack_map(data, h.w, n, |q| h.base.wrapping_add((q as i64).wrapping_mul(div)))?;
        return Ok((out, h.scale));
    }
    if n == 0 {
        return Ok((Vec::new(), h.scale));
    }
    let d = unpack_map(data, h.w, n - 1, |q| h.base.wrapping_add((q as i64).wrapping_mul(div)))?;
    let mut out = Vec::with_capacity(n);
    let mut acc = h.first;
    out.push(acc);
    for x in d {
        acc = acc.wrapping_add(x);
        out.push(acc);
    }
    Ok((out, h.scale))
}

fn encode_ints_aligned(vals: &[i64], scale: u8) -> Vec<u8> {
    let (mut lo, mut hi) = (i64::MAX, i64::MIN);
    for &x in vals {
        lo = lo.min(x);
        hi = hi.max(x);
    }
    let for_w = if vals.is_empty() { 0 } else { width_for(hi.wrapping_sub(lo) as u64) };
    // delta-FOR
    let (mut dlo, mut dhi) = (i64::MAX, i64::MIN);
    for w in vals.windows(2) {
        let d = w[1].wrapping_sub(w[0]);
        dlo = dlo.min(d);
        dhi = dhi.max(d);
    }
    let delta_w = if vals.len() < 2 { 8 } else { width_for(dhi.wrapping_sub(dlo) as u64) };
    let mut out = Vec::with_capacity(INT_HDR + vals.len() * for_w.min(delta_w) as usize);
    out.push(3);
    if delta_w < for_w {
        out.extend_from_slice(&[1, delta_w, scale]);
        out.extend_from_slice(&dlo.to_le_bytes());
        out.extend_from_slice(&vals[0].to_le_bytes());
        for w in vals.windows(2) {
            put_width(&mut out, w[1].wrapping_sub(w[0]).wrapping_sub(dlo) as u64, delta_w);
        }
    } else {
        out.extend_from_slice(&[0, for_w, scale]);
        out.extend_from_slice(&lo.to_le_bytes());
        out.extend_from_slice(&0i64.to_le_bytes());
        for &x in vals {
            put_width(&mut out, x.wrapping_sub(lo) as u64, for_w);
        }
    }
    // lz4 on top only for 4- and 8-byte offsets, when it saves at least 10%: 1- and 2-byte
    // offsets unpack faster than v1 read its raw columns, and inflating them costs 2-3x that.
    let w = out[2];
    if w < 4 {
        return out;
    }
    let z = lz4_flex::block::compress(&out[1..]);
    if z.len() * 10 < (out.len() - 1) * 9 {
        let mut w = Vec::with_capacity(z.len() + 5);
        w.push(4);
        w.extend_from_slice(&((out.len() - 1) as u32).to_le_bytes());
        w.extend_from_slice(&z);
        return w;
    }
    out
}

fn widen(src: &[u8], w: u8, base: i64, out: &mut [i64]) {
    match w {
        0 => out.iter_mut().for_each(|x| *x = base),
        1 => out.iter_mut().zip(src).for_each(|(x, &b)| *x = base.wrapping_add(b as i64)),
        2 => out.iter_mut().zip(src.chunks_exact(2)).for_each(|(x, b)| *x = base.wrapping_add(u16::from_le_bytes([b[0], b[1]]) as i64)),
        4 => out.iter_mut().zip(src.chunks_exact(4)).for_each(|(x, b)| *x = base.wrapping_add(u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64)),
        _ => out.iter_mut().zip(src.chunks_exact(8)).for_each(|(x, b)| *x = base.wrapping_add(i64::from_le_bytes(b.try_into().unwrap()))),
    }
}

/// Header fields of an integer block.
#[derive(Clone, Copy)]
struct IntHdr {
    kind: u8,
    w: u8,
    scale: u8,
    base: i64,
    first: i64,
}

fn int_hdr(b: &[u8]) -> Result<(IntHdr, &[u8]), String> {
    if b.len() < INT_HDR - 1 {
        return Err("corrupt .dash block".into());
    }
    let h = IntHdr {
        kind: b[0],
        w: b[1],
        scale: b[2],
        base: i64::from_le_bytes(b[3..11].try_into().unwrap()),
        first: i64::from_le_bytes(b[11..19].try_into().unwrap()),
    };
    Ok((h, &b[19..]))
}

/// Runs `f` on an integer block's header and packed bytes; an lz4 block is decompressed into a
/// buffer reused per thread.
fn with_ints<R>(block: &[u8], f: impl FnOnce(IntHdr, &[u8]) -> Result<R, String>) -> Result<R, String> {
    thread_local! {
        static SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
    }
    match block.first() {
        Some(3) => {
            let (h, d) = int_hdr(&block[1..])?;
            f(h, d)
        }
        Some(4) => {
            let len = u32::from_le_bytes(block.get(1..5).ok_or("corrupt .dash block")?.try_into().unwrap()) as usize;
            SCRATCH.with(|sc| {
                let mut sc = sc.borrow_mut();
                if sc.len() < len {
                    sc.resize(len, 0);
                }
                let got = lz4_flex::block::decompress_into(&block[5..], &mut sc[..len]).map_err(|e| format!("lz4: {e}"))?;
                if got != len {
                    return Err("corrupt .dash block".into());
                }
                let (h, d) = int_hdr(&sc[..len])?;
                f(h, d)
            })
        }
        _ => Err("not an integer block".into()),
    }
}

/// Frame-of-reference bytes as `f(base + offset)`, written once (no zero fill first).
fn widen_map<T>(src: &[u8], w: u8, base: i64, n: usize, f: impl Fn(i64) -> T) -> Vec<T> {
    match w {
        0 => {
            let mut out = Vec::with_capacity(n);
            out.extend((0..n).map(|_| f(base)));
            out
        }
        1 => src.iter().map(|&b| f(base.wrapping_add(b as i64))).collect(),
        2 => src.chunks_exact(2).map(|b| f(base.wrapping_add(u16::from_le_bytes([b[0], b[1]]) as i64))).collect(),
        4 => src.chunks_exact(4).map(|b| f(base.wrapping_add(u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64))).collect(),
        _ => src.chunks_exact(8).map(|b| f(base.wrapping_add(i64::from_le_bytes(b.try_into().unwrap())))).collect(),
    }
}

/// Decodes an integer block into n values of `T` via `f`; FOR blocks go straight into `T`.
fn decode_ints_as<T>(block: &[u8], n: usize, f: impl Fn(i64) -> T) -> Result<(Vec<T>, u8), String> {
    if matches!(block.first(), Some(&8) | Some(&9)) {
        let (ints, scale) = decode_ints(block, n)?;
        return Ok((ints.into_iter().map(f).collect(), scale));
    }
    if block.first() == Some(&6) {
        let (ints, scale) = decode_double_delta(block, n)?;
        return Ok((ints.into_iter().map(f).collect(), scale));
    }
    if block.first() == Some(&5) {
        let (h, div, data) = packed_hdr(block)?;
        if h.kind == 0 {
            return Ok((unpack_map(data, h.w, n, |q| f(h.base.wrapping_add((q as i64).wrapping_mul(div))))?, h.scale));
        }
        let (ints, scale) = decode_packed(block, n)?;
        return Ok((ints.into_iter().map(f).collect(), scale));
    }
    let direct = with_ints(block, |h, data| {
        if h.kind != 0 {
            return Ok(None);
        }
        if data.len() != n * h.w as usize {
            return Err("corrupt .dash block".into());
        }
        Ok(Some((widen_map(data, h.w, h.base, n, &f), h.scale)))
    })?;
    if let Some(r) = direct {
        return Ok(r);
    }
    let (ints, scale) = decode_ints(block, n)?;
    Ok((ints.into_iter().map(f).collect(), scale))
}

/// Decodes an integer block (codec 3 or 4) into n i64 values and its scale.
fn decode_ints(block: &[u8], n: usize) -> Result<(Vec<i64>, u8), String> {
    if block.first() == Some(&5) {
        return decode_packed(block, n);
    }
    if block.first() == Some(&6) {
        return decode_double_delta(block, n);
    }
    if block.first() == Some(&8) {
        return decode_rle(block, n);
    }
    if block.first() == Some(&9) {
        return decode_patched_delta(block, n);
    }
    with_ints(block, |h, data| decode_ints_raw(h, data, n))
}

fn decode_ints_raw(h: IntHdr, data: &[u8], n: usize) -> Result<(Vec<i64>, u8), String> {
    let IntHdr { kind, w, scale, base, first } = h;
    let mut out = vec![0i64; n];
    if n == 0 {
        return Ok((out, scale));
    }
    if kind == 0 {
        if data.len() != n * w as usize {
            return Err("corrupt .dash block".into());
        }
        widen(data, w, base, &mut out);
    } else {
        if data.len() != (n - 1) * w as usize {
            return Err("corrupt .dash block".into());
        }
        out[0] = first;
        widen(data, w, base, &mut out[1..]);
        let mut acc = first;
        for x in out[1..].iter_mut() {
            acc = acc.wrapping_add(*x);
            *x = acc;
        }
    }
    Ok((out, scale))
}

const POW10: [f64; 10] = [1.0, 10.0, 100.0, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9];

/// Scale flag: the decimal is rounded to f32 on decode (`((i / 10^e) as f32) as f64`), for
/// values that came from an f32 column (12.3f32 widened is 12.300000190734863, not a short
/// decimal in f64, but is exactly the f32 nearest 12.3).
const F32_SCALE: u8 = 0x40;

/// A stored decimal integer `i` at scale byte `sc` (not 255) as the value it encodes.
#[inline]
fn scaled_value(i: i64, sc: u8) -> f64 {
    let p = POW10[(sc & !F32_SCALE) as usize];
    if sc & F32_SCALE != 0 { ((i as f64 / p) as f32) as f64 } else if sc == 0 { i as f64 } else { i as f64 / p }
}

/// Whether scale byte `sc` is a decimal scale (`scaled_value` applies).
#[inline]
fn is_decimal_scale(sc: u8) -> bool {
    ((sc & !F32_SCALE) as usize) < POW10.len() && sc & 0x80 == 0
}

/// f64 values as decimal-scaled integers when that round-trips bit for bit, then (all of them
/// f32 values) as decimals rounded through f32, else their bits.
fn encode_f64(v: &[f64]) -> Vec<u8> {
    'scale: for (e, &p) in POW10.iter().enumerate() {
        let mut ints = Vec::with_capacity(v.len());
        for &x in v {
            let i = (x * p).round();
            if !(i.abs() < 9.0e15) || ((i as i64) as f64 / p).to_bits() != x.to_bits() {
                continue 'scale;
            }
            ints.push(i as i64);
        }
        return encode_ints(&ints, e as u8);
    }
    // floats that were f32 decimals (prices parsed into f32): integers rounded back through f32
    let mut f32_dec = None;
    if v.iter().all(|&x| ((x as f32) as f64).to_bits() == x.to_bits()) {
        'f32: for (e, &p) in POW10.iter().enumerate() {
            let mut ints = Vec::with_capacity(v.len());
            for &x in v {
                let i = (x * p).round();
                if !(i.abs() < 9.0e15) || scaled_value(i as i64, e as u8 | F32_SCALE).to_bits() != x.to_bits() {
                    continue 'f32;
                }
                ints.push(i as i64);
            }
            f32_dec = Some(encode_ints(&ints, e as u8 | F32_SCALE));
            break;
        }
    }
    let bits: Vec<i64> = v.iter().map(|x| x.to_bits() as i64).collect();
    let raw = encode_ints(&bits, 255);
    let best = match encode_gorilla(v) {
        Some(g) if g.len() * 100 < raw.len() * 85 => g,
        _ => raw,
    };
    // as with the integer codecs, the f32 decimal block only when it saves at least 15% (it
    // can decode slower than Gorilla when it does not pack into codec 5)
    match f32_dec {
        Some(d) if d.len() * 100 < best.len() * 85 => d,
        _ => best,
    }
}

fn decode_f64(block: &[u8], n: usize) -> Result<Vec<f64>, String> {
    if block.first() == Some(&7) {
        return decode_gorilla(block, n);
    }
    // Peek the scale: 0 (whole numbers) converts straight into f64 with no division.
    let scale = match block.first() {
        Some(&5) => packed_hdr(block)?.0.scale,
        Some(&6) | Some(&9) if block.len() > 2 => block[2],
        Some(&8) if block.len() > 3 => block[3],
        _ => with_ints(block, |h, _| Ok(h.scale))?,
    };
    if scale == 0 {
        return Ok(decode_ints_as(block, n, |i| i as f64)?.0);
    }
    let (mut ints, scale) = decode_ints(block, n)?;
    match scale {
        255 => {}
        e if is_decimal_scale(e) => {
            for x in ints.iter_mut() {
                *x = scaled_value(*x, e).to_bits() as i64;
            }
        }
        _ => return Err("corrupt .dash block".into()),
    }
    bytemuck::allocation::try_cast_vec(ints).map_err(|_| "block type mismatch".to_string())
}








#[derive(Clone, Copy, PartialEq)]
enum Kind {
    T,
    V,
    G,
}

/// One column block, any codec, as `T` (i64 time, f64 value, u32 group).
fn decode_col<T: bytemuck::Pod>(buf: &[u8], n: usize, kind: Kind) -> Result<Vec<T>, String> {
    // Same-size casts reuse the allocation (no copy).
    fn cast<A: bytemuck::Pod, T: bytemuck::Pod>(v: Vec<A>) -> Result<Vec<T>, String> {
        bytemuck::allocation::try_cast_vec(v).map_err(|_| "block type mismatch".to_string())
    }
    match (buf.first(), kind) {
        (Some(3..=6 | 8 | 9), Kind::T) => cast(decode_ints(buf, n)?.0),
        (Some(3..=9), Kind::V) => cast(decode_f64(buf, n)?),
        (Some(3..=6 | 8 | 9), Kind::G) => cast(decode_ints_as(buf, n, |x| x as u32)?.0),
        _ => Err("unknown .dash block codec".into()),
    }
}

fn cast_vec<A: 'static, T: 'static>(v: Vec<A>) -> Result<Vec<T>, String> {
    if std::any::TypeId::of::<A>() == std::any::TypeId::of::<T>() {
        let mut v = std::mem::ManuallyDrop::new(v);
        // SAFETY: A and T are the same type.
        Ok(unsafe { Vec::from_raw_parts(v.as_mut_ptr() as *mut T, v.len(), v.capacity()) })
    } else {
        Err("block type mismatch".into())
    }
}

/// Writes `path` (via a temporary file, fsynced, renamed) for these rows; returns their granules.
pub fn write_dash(path: &Path, c: &IndexCols, granules: &[Granule]) -> Result<(), String> {
    let (nv, ng, rows) = (c.v.len(), c.g.len(), c.len());
    let mut w = W(Vec::new());
    for g in granules {
        w.u64(g.start);
        w.u32(g.len);
        w.i64(g.t_lo);
        w.i64(g.t_hi);
        for s in &g.v {
            w.vstat3(s);
        }
        for gt in &g.g {
            match gt {
                None => w.u32(u32::MAX),
                Some(gt) => {
                    w.u32(gt.gids.len() as u32);
                    for i in 0..gt.gids.len() {
                        w.u32(gt.gids[i]);
                        w.u64(gt.counts[i]);
                        for j in 0..nv {
                            w.vstat3(&gt.stats[i * nv + j]);
                        }
                    }
                }
            }
        }
    }
    // Column blocks: per granule, time (delta-coded), each value column, each group column;
    // every block an integer block (frame-of-reference or delta, byte-aligned, lz4 when it
    // pays), encoded in parallel. A directory of (offset,
    // length) per block follows the granule table.
    let ncols = 1 + nv + ng;
    let blocks: Vec<Vec<Vec<u8>>> = granules
        .par_iter()
        .map(|g| {
            let (a, b) = (g.start as usize, g.start as usize + g.len as usize);
            let mut out = Vec::with_capacity(ncols);
            out.push(Ok(encode_ints(&c.t[a..b], 0)));
            for col in &c.v {
                out.push(Ok(encode_f64(&col[a..b])));
            }
            for col in &c.g {
                let ints: Vec<i64> = col[a..b].iter().map(|&x| x as i64).collect();
                out.push(Ok(encode_ints(&ints, 0)));
            }
            out
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|v| v.into_iter().collect::<Result<Vec<_>, String>>())
        .collect::<Result<_, _>>()?;
    let header_len = 8 + 4 + 4 + 8 + 4 + 8;
    let dir_len = granules.len() * ncols * 12;
    let cols_off = (header_len + w.0.len() + dir_len) as u64;
    let mut off = cols_off;
    for gb in &blocks {
        for b in gb {
            w.u64(off);
            w.u32(b.len() as u32);
            off += b.len() as u64;
        }
    }
    let _ = rows;
    let mut h = W(Vec::with_capacity(header_len));
    h.0.extend_from_slice(MAGIC3);
    h.u32(nv as u32);
    h.u32(ng as u32);
    h.u64(rows as u64);
    h.u32(granules.len() as u32);
    h.u64(cols_off);
    let tmp = path.with_extension("dash.tmp");
    let mut f = std::io::BufWriter::with_capacity(8 << 20, File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?);
    let io = |e: std::io::Error| e.to_string();
    f.write_all(&h.0).map_err(io)?;
    f.write_all(&w.0).map_err(io)?;
    for gb in &blocks {
        for b in gb {
            f.write_all(b).map_err(io)?;
        }
    }
    let f = f.into_inner().map_err(|e| e.to_string())?;
    crate::format::sync_or_defer(&f, path).map_err(io)?;
    drop(f);
    crate::storage::disk::rename(&tmp, path).map_err(io)?;
    Ok(())
}

/// Writes a `.dash` file granule by granule, so an index can be built without holding all of
/// its rows (merges of large parts): column blocks go to a side file as granules arrive, the
/// granule table stays in memory (a few hundred bytes per granule), and `finish` writes the
/// header and table and appends the blocks. The result is byte-for-byte what `write_dash`
/// writes for the same rows.
pub struct DashWriter {
    path: std::path::PathBuf,
    nv: usize,
    ng: usize,
    rows: u64,
    table: W,
    dir: Vec<u32>,
    blocks: Option<std::io::BufWriter<File>>,
    blocks_path: std::path::PathBuf,
    ngr: usize,
    /// Rows waiting to fill a granule.
    pending: IndexCols,
}

impl DashWriter {
    pub fn create(path: &Path, nv: usize, ng: usize) -> Result<Self, String> {
        let blocks_path = path.with_extension("dash.blocks");
        let f = File::create(&blocks_path).map_err(|e| format!("{}: {e}", blocks_path.display()))?;
        Ok(DashWriter {
            path: path.to_path_buf(),
            nv,
            ng,
            rows: 0,
            table: W(Vec::new()),
            dir: Vec::new(),
            blocks: Some(std::io::BufWriter::with_capacity(8 << 20, f)),
            blocks_path,
            ngr: 0,
            pending: IndexCols::new(nv, ng),
        })
    }

    /// Appends rows; whole granules are encoded and written as soon as they are complete.
    pub fn push(&mut self, c: &IndexCols) -> Result<(), String> {
        self.pending.extend(c);
        if self.pending.len() >= GRANULE {
            let whole = self.pending.len() / GRANULE * GRANULE;
            let rest = self.pending.slice(whole, self.pending.len());
            let mut full = std::mem::replace(&mut self.pending, rest);
            full.truncate(whole);
            self.write_granules(&full)?;
        }
        Ok(())
    }

    fn write_granules(&mut self, c: &IndexCols) -> Result<(), String> {
        let mut granules = build_granules(c);
        for g in &mut granules {
            g.start += self.rows;
        }
        let base = self.rows as usize;
        let blocks: Vec<Vec<Vec<u8>>> = granules.par_iter().map(|g| encode_granule_blocks(c, g.start as usize - base, g.len as usize)).collect();
        let io = |e: std::io::Error| e.to_string();
        let out = self.blocks.as_mut().ok_or("DashWriter: already finished")?;
        for (g, gb) in granules.iter().zip(&blocks) {
            write_granule_entry(&mut self.table, g);
            for b in gb {
                out.write_all(b).map_err(io)?;
                self.dir.push(b.len() as u32);
            }
        }
        self.ngr += granules.len();
        self.rows += c.len() as u64;
        Ok(())
    }

    /// Writes the last partial granule, then the file (temporary, fsynced, renamed).
    pub fn finish(mut self) -> Result<(), String> {
        let rest = std::mem::replace(&mut self.pending, IndexCols::new(self.nv, self.ng));
        if rest.len() > 0 {
            self.write_granules(&rest)?;
        }
        let io = |e: std::io::Error| e.to_string();
        let blocks = self.blocks.take().ok_or("DashWriter: already finished")?.into_inner().map_err(|e| e.to_string())?;
        drop(blocks);
        let header_len = 8 + 4 + 4 + 8 + 4 + 8;
        let mut table = std::mem::replace(&mut self.table, W(Vec::new()));
        let cols_off = (header_len + table.0.len() + self.dir.len() * 12) as u64;
        let mut off = cols_off;
        for &len in &self.dir {
            table.u64(off);
            table.u32(len);
            off += len as u64;
        }
        let mut h = W(Vec::with_capacity(header_len));
        h.0.extend_from_slice(MAGIC3);
        h.u32(self.nv as u32);
        h.u32(self.ng as u32);
        h.u64(self.rows);
        h.u32(self.ngr as u32);
        h.u64(cols_off);
        let tmp = self.path.with_extension("dash.tmp");
        let mut f = std::io::BufWriter::with_capacity(8 << 20, File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?);
        f.write_all(&h.0).map_err(io)?;
        f.write_all(&table.0).map_err(io)?;
        let mut src = File::open(&self.blocks_path).map_err(io)?;
        std::io::copy(&mut src, &mut f).map_err(io)?;
        let f = f.into_inner().map_err(|e| e.to_string())?;
        crate::format::sync_or_defer(&f, &self.path).map_err(io)?;
        drop(f);
        let _ = crate::storage::disk::remove_file(&self.blocks_path);
        crate::storage::disk::rename(&tmp, &self.path).map_err(io)?;
        Ok(())
    }
}

impl Drop for DashWriter {
    fn drop(&mut self) {
        // After `finish` the side file is gone already; after an error it is not needed.
        let _ = crate::storage::disk::remove_file(&self.blocks_path);
    }
}

/// One granule's entry in the granule table.
fn write_granule_entry(w: &mut W, g: &Granule) {
    let nv = g.v.len();
    w.u64(g.start);
    w.u32(g.len);
    w.i64(g.t_lo);
    w.i64(g.t_hi);
    for s in &g.v {
        w.vstat3(s);
    }
    for gt in &g.g {
        match gt {
            None => w.u32(u32::MAX),
            Some(gt) => {
                w.u32(gt.gids.len() as u32);
                for i in 0..gt.gids.len() {
                    w.u32(gt.gids[i]);
                    w.u64(gt.counts[i]);
                    for j in 0..nv {
                        w.vstat3(&gt.stats[i * nv + j]);
                    }
                }
            }
        }
    }
}

/// The column blocks of rows a..a+n: time, each value column, each group column.
fn encode_granule_blocks(c: &IndexCols, a: usize, n: usize) -> Vec<Vec<u8>> {
    let b = a + n;
    let mut out = Vec::with_capacity(1 + c.v.len() + c.g.len());
    out.push(encode_ints(&c.t[a..b], 0));
    for col in &c.v {
        out.push(encode_f64(&col[a..b]));
    }
    for col in &c.g {
        let ints: Vec<i64> = col[a..b].iter().map(|&x| x as i64).collect();
        out.push(encode_ints(&ints, 0));
    }
    out
}

/// Merges sorted parts' indexes into `out` without holding them: each input contributes one
/// decoded granule at a time, rows are taken in (rank of the first group, time) order, ties by
/// input order then row order (what the streaming merge of the Vortex files does: a stable
/// k-way merge), so row i of the result is row i of the merged Vortex file. Inputs must each be
/// sorted that way. Without group columns the order is by time.
pub fn merge_sorted(inputs: &[&DashPart], rank: &[u32], by_group: bool, out: &mut DashWriter) -> Result<(), String> {
    let inputs: Vec<MergeInput> = inputs.iter().map(|p| MergeInput::Dash(p)).collect();
    merge_inputs(&inputs, rank, by_group, out)
}

/// An input of `merge_inputs`, in the merge order: a part's index on disk (read a granule at a
/// time), or rows in memory (an unsorted part's index, sorted on its own first).
pub enum MergeInput<'a> {
    Dash(&'a DashPart),
    Mem(IndexCols),
}

impl MergeInput<'_> {
    fn chunks(&self) -> usize {
        match self {
            MergeInput::Dash(p) => p.granules.len(),
            MergeInput::Mem(c) => c.len().div_ceil(GRANULE),
        }
    }
    fn load(&self, gi: usize) -> Result<IndexCols, String> {
        match self {
            MergeInput::Dash(p) => {
                let g = &p.granules[gi];
                Ok(IndexCols {
                    t: p.read_t(g.start, g.len as usize)?,
                    v: (0..p.nv).map(|j| p.read_v(j, g.start, g.len as usize)).collect::<Result<_, _>>()?,
                    g: (0..p.ng).map(|j| p.read_g(j, g.start, g.len as usize)).collect::<Result<_, _>>()?,
                    totals: Default::default(),
                    t_bounds: Default::default(),
                })
            }
            MergeInput::Mem(c) => Ok(c.slice(gi * GRANULE, ((gi + 1) * GRANULE).min(c.len()))),
        }
    }
}

/// A streaming k-way merge of inputs each in (group rank, time) order (`by_group`; time order
/// otherwise) into `out`: memory is a granule per input plus the output buffer.
pub fn merge_inputs(inputs: &[MergeInput], rank: &[u32], by_group: bool, out: &mut DashWriter) -> Result<(), String> {
    struct Cursor<'a> {
        p: &'a MergeInput<'a>,
        gi: usize,
        rows: IndexCols,
        at: usize,
    }
    let (nv, ng) = (out.nv, out.ng);
    let mut cur: Vec<Cursor> = Vec::new();
    for p in inputs {
        if p.chunks() > 0 {
            cur.push(Cursor { p, gi: 0, rows: p.load(0)?, at: 0 });
        }
    }
    let key = |c: &Cursor| -> (u32, i64) {
        let g = c.rows.g.first().filter(|_| by_group).map_or(0, |g| {
            let x = g[c.at];
            rank.get(x as usize).copied().unwrap_or(x)
        });
        (g, c.rows.t[c.at])
    };
    // Min-heap of (key, input): ties go to the earlier input.
    let mut heap: std::collections::BinaryHeap<std::cmp::Reverse<((u32, i64), usize)>> = cur.iter().enumerate().map(|(i, c)| std::cmp::Reverse((key(c), i))).collect();
    let mut buf = IndexCols::new(nv, ng);
    while let Some(std::cmp::Reverse((_, i))) = heap.pop() {
        // Take a run from input i: every row that still sorts before the next input's head.
        let limit = heap.peek().map(|std::cmp::Reverse(x)| *x);
        let c = &mut cur[i];
        let start = c.at;
        loop {
            c.at += 1;
            if c.at == c.rows.len() {
                break;
            }
            if let Some((k, j)) = limit {
                let mine = key(c);
                if mine > k || (mine == k && i > j) {
                    break;
                }
            }
        }
        buf.extend(&c.rows.slice(start, c.at));
        if buf.len() >= 8 * GRANULE {
            out.push(&buf)?;
            buf = IndexCols::new(nv, ng);
        }
        if c.at == c.rows.len() {
            c.gi += 1;
            if c.gi == c.p.chunks() {
                continue;
            }
            c.rows = c.p.load(c.gi)?;
            c.at = 0;
        }
        heap.push(std::cmp::Reverse((key(c), i)));
    }
    out.push(&buf)
}

/// A part's index: granule table in memory, rows on disk.
pub struct DashPart {
    pub rows: u64,
    pub nv: usize,
    pub ng: usize,
    pub granules: Vec<Granule>,
    cols_off: u64,
    file: File,
    /// v2: (offset, length) of each granule's column blocks; None for v1 (raw columns).
    blocks: Option<Vec<(u64, u32)>>,
    /// Key of this part's blocks in the decoded-block cache.
    id: u64,
    /// Pinned part (`pin=1`): its decoded blocks, kept here instead of the shared cache.
    pin: Option<Pinned>,
    /// Per granule, the (min, max, first, previous) time of each `SUB` rows (previous: the row
    /// before the block's first, to restart delta codecs there), once known: built the first time a
    /// scan decodes the granule's time column, or in the background after the part opens
    /// (`build_sub_zones`). A time slice then reads only the rows of the blocks it overlaps,
    /// whatever the row order (parts sorted by (group, time) hold a little of each group).
    sub: Vec<std::sync::OnceLock<Box<[(i64, i64, i64, i64)]>>>,
    /// Handed to the background builder of `sub` (`queue_sub_zones`).
    sub_queued: std::sync::atomic::AtomicBool,
    /// The file this index was opened from.
    path: PathBuf,
    /// Time-ordered projection: the same index rows ordered by time (`<path>.t`), built in the
    /// background for a part whose granules each span much of the part's time range (parts
    /// ordered by group then time), once the workload asks for it (`proj_demand`). A time slice then reads a few granules of it instead of a
    /// little of every granule here (`agg` picks the cheaper per part).
    tproj: std::sync::RwLock<Option<Arc<DashPart>>>,
    /// Never use a projection for this part (tests, `SPEEDYDB_TIME_PROJECTION=off`).
    tproj_off: std::sync::atomic::AtomicBool,
    /// Workload: queries that would have read at most half the rows from a projection not
    /// built yet. The projection is built once `proj_after()` of them have been seen.
    pub proj_demand: std::sync::atomic::AtomicU64,
    /// Workload: queries this part answered from its projection.
    pub proj_used: std::sync::atomic::AtomicU64,
    proj_queued: std::sync::atomic::AtomicBool,
    /// This part, for queueing background work from a plain reference (set by `queue_sub_zones`).
    me: std::sync::OnceLock<std::sync::Weak<DashPart>>,
    /// One projection build or open at a time per part.
    proj_lock: std::sync::Mutex<()>,
    /// Per granule border, whether equal keys lie on both sides, once asked (`tied`).
    ties: std::sync::OnceLock<Vec<std::sync::OnceLock<bool>>>,
}

/// Queries that must want a part's projection before it is built (`SPEEDYDB_PROJECTION_AFTER`,
/// default 3): a table never sliced by time pays no storage for one, and a one-off query
/// does not create one.
fn proj_after() -> u64 {
    static N: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *N.get_or_init(|| std::env::var("SPEEDYDB_PROJECTION_AFTER").ok().and_then(|v| v.parse().ok()).unwrap_or(3))
}

/// Background work on a part's index (one thread): sub-granule zones and opening an existing
/// projection (`build = false`), or building its projection (`build = true`).
fn queue_index_work(d: &Arc<DashPart>, build: bool) {
    static TX: std::sync::OnceLock<std::sync::Mutex<std::sync::mpsc::Sender<(std::sync::Weak<DashPart>, bool)>>> = std::sync::OnceLock::new();
    let tx = TX.get_or_init(|| {
        let (tx, rx) = std::sync::mpsc::channel::<(std::sync::Weak<DashPart>, bool)>();
        let _ = std::thread::Builder::new().name("index-work".into()).spawn(move || {
            for (w, build) in rx {
                if let Some(d) = w.upgrade() {
                    let r = if build {
                        d.build_time_projection(true)
                    } else {
                        d.build_sub_zones();
                        d.build_time_projection(false)
                    };
                    if let Err(e) = r {
                        eprintln!("{}: time projection: {e}", d.path.display());
                    }
                }
            }
        });
        std::sync::Mutex::new(tx)
    });
    let _ = tx.lock().unwrap().send((Arc::downgrade(d), build));
}

/// The time-ordered projection file of index file `dash`.
pub fn proj_path(dash: &Path) -> PathBuf {
    let mut s = dash.as_os_str().to_owned();
    s.push(".t");
    PathBuf::from(s)
}

/// Granules answered from a time-ordered projection (tests and checks).
pub static PROJ_USES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Parts above this many rows get no projection (building one holds the part's index in
/// memory, about 40 bytes a row, as merges do).
const PROJ_MAX_ROWS: u64 = 16 << 20;

fn time_projection_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_TIME_PROJECTION").as_deref(), Ok("off") | Ok("0")))
}

/// Has the background thread build the sub-granule time zones of `d` (once per part; the
/// thread holds it weakly, so a part dropped meanwhile is skipped).
pub fn queue_sub_zones(d: &Arc<DashPart>) {
    use std::sync::atomic::Ordering::Relaxed;
    let _ = d.me.set(Arc::downgrade(d));
    if d.sub_queued.swap(true, Relaxed) || d.blocks.is_none() {
        return;
    }
    queue_index_work(d, false);
}

/// Granules answered through sub-granule time zones (tests and EXPLAIN-style checks).
pub static SUB_ZONE_SCANS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Where the fields of an integer block are (see `DashPart::int_layout`).
struct IntLayout {
    codec: u8,
    /// 0: frame of reference, 1: deltas, 2: double deltas (codec 6).
    kind: u8,
    bits: usize,
    scale: u8,
    base: i64,
    first: i64,
    /// Multiplier of each field (codec 5), 1 (codec 3), or the first delta (codec 6).
    div: i64,
    /// File offset and length of the fields.
    at: u64,
    data_len: usize,
    fields: usize,
}

/// Time slices through sub-granule zones (`SPEEDYDB_SUB_ZONES=off` turns them off, to compare).
fn sub_zones_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SUB_ZONES").as_deref(), Ok("off") | Ok("0")))
}

/// Rows per sub-granule time zone.
pub const SUB: usize = 256;

/// Decoded blocks of a pinned part, one slot per (granule, column), each held with its
/// reservation from the memory budget (given back when the part is dropped). A block that does
/// not fit in the budget goes through the shared cache instead.
struct Pinned {
    slots: Vec<std::sync::OnceLock<Arc<Vec<u8>>>>,
    held: std::sync::Mutex<Vec<super::budget::Reservation>>,
    bytes: std::sync::atomic::AtomicUsize,
}

/// Decoded .dash blocks kept in memory, bounded by bytes (`SPEEDYDB_DASH_CACHE_MB`, default
/// 256; 0 turns it off). Sharded; each shard evicts oldest first. Serves single-row lookups
/// (find, viewport) and the recent granules live dashboards re-read.
struct BlockCache {
    shards: Vec<std::sync::Mutex<CacheShard>>,
    cap: usize,
    /// Bytes held across shards (kept beside the per-shard counts for the memory budget).
    bytes: std::sync::atomic::AtomicUsize,
    hits: std::sync::atomic::AtomicU64,
    misses: std::sync::atomic::AtomicU64,
}

#[derive(Default)]
struct CacheShard {
    map: std::collections::HashMap<(u64, u32, u32), Arc<Vec<u8>>>,
    order: std::collections::VecDeque<(u64, u32, u32)>,
    bytes: usize,
}

fn block_cache() -> &'static BlockCache {
    static C: std::sync::OnceLock<BlockCache> = std::sync::OnceLock::new();
    C.get_or_init(|| {
        let mb: usize = std::env::var("SPEEDYDB_DASH_CACHE_MB").ok().and_then(|v| v.parse().ok()).unwrap_or(256);
        let n = 32;
        BlockCache {
            shards: (0..n).map(|_| Default::default()).collect(),
            cap: (mb << 20) / n,
            bytes: Default::default(),
            hits: Default::default(),
            misses: Default::default(),
        }
    })
}

/// (hits, misses, bytes held) of the decoded-block cache.
/// Bytes read from `.dash` files by this process (for EXPLAIN: the difference over a query).
static DASH_BYTES_READ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn dash_bytes_read() -> u64 {
    DASH_BYTES_READ.load(std::sync::atomic::Ordering::Relaxed)
}

pub fn block_cache_stats() -> (u64, u64, usize) {
    let c = block_cache();
    let bytes = c.shards.iter().map(|s| s.lock().unwrap().bytes).sum();
    (c.hits.load(std::sync::atomic::Ordering::Relaxed), c.misses.load(std::sync::atomic::Ordering::Relaxed), bytes)
}

/// Bytes the decoded-block cache holds now.
pub fn block_cache_bytes() -> usize {
    block_cache().bytes.load(std::sync::atomic::Ordering::Relaxed)
}

/// Evicts oldest blocks until the cache holds at most `bytes` (the memory budget calls this
/// before a job would push the process past its cap).
pub fn block_cache_shrink_to(bytes: usize) {
    let c = block_cache();
    let per = bytes / c.shards.len();
    for s in &c.shards {
        let mut s = s.lock().unwrap();
        while s.bytes > per {
            let Some(old) = s.order.pop_front() else { break };
            if let Some(b) = s.map.remove(&old) {
                s.bytes -= b.len();
                c.bytes.fetch_sub(b.len(), std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
}

impl BlockCache {
    fn shard(&self, k: &(u64, u32, u32)) -> &std::sync::Mutex<CacheShard> {
        let h = k.0.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ ((k.1 as u64) << 8) ^ k.2 as u64;
        &self.shards[(h.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 59) as usize % self.shards.len()]
    }
    fn get(&self, k: (u64, u32, u32)) -> Option<Arc<Vec<u8>>> {
        if self.cap == 0 {
            return None;
        }
        let r = self.shard(&k).lock().unwrap().map.get(&k).cloned();
        let c = if r.is_some() { &self.hits } else { &self.misses };
        c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        r
    }
    fn put(&self, k: (u64, u32, u32), v: Arc<Vec<u8>>) {
        if self.cap == 0 || v.len() > self.cap {
            return;
        }
        let mut s = self.shard(&k).lock().unwrap();
        if s.map.insert(k, v.clone()).is_some() {
            return;
        }
        s.bytes += v.len();
        self.bytes.fetch_add(v.len(), std::sync::atomic::Ordering::Relaxed);
        s.order.push_back(k);
        while s.bytes > self.cap {
            let Some(old) = s.order.pop_front() else { break };
            if let Some(b) = s.map.remove(&old) {
                s.bytes -= b.len();
                self.bytes.fetch_sub(b.len(), std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
}

static NEXT_PART_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

impl DashPart {
    pub fn open(path: &Path) -> Result<Self, String> {
        let mut file = File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let mut head = vec![0u8; 36];
        std::io::Read::read_exact(&mut file, &mut head).map_err(|e| format!("{}: {e}", path.display()))?;
        let v3 = &head[0..8] == MAGIC3;
        let v2 = &head[0..8] == MAGIC2 || v3;
        if &head[0..8] != MAGIC && !v2 {
            return Err(format!("{}: not a .dash file", path.display()));
        }
        let mut r = R(&head, 8);
        let (nv, ng, rows, ngr, cols_off) = (r.u32()? as usize, r.u32()? as usize, r.u64()?, r.u32()? as usize, r.u64()?);
        let mut table = vec![0u8; cols_off as usize - 36];
        std::io::Read::read_exact(&mut file, &mut table).map_err(|e| format!("{}: {e}", path.display()))?;
        let mut r = R(&table, 0);
        let mut granules = Vec::with_capacity(ngr);
        for _ in 0..ngr {
            let (start, len, t_lo, t_hi) = (r.u64()?, r.u32()?, r.i64()?, r.i64()?);
            let v = (0..nv).map(|_| r.vstat(v3)).collect::<Result<Vec<_>, _>>()?;
            let mut g = Vec::with_capacity(ng);
            for _ in 0..ng {
                let n = r.u32()?;
                if n == u32::MAX {
                    g.push(None);
                    continue;
                }
                let mut gt = GroupTotals::default();
                for _ in 0..n {
                    gt.gids.push(r.u32()?);
                    gt.counts.push(r.u64()?);
                    for _ in 0..nv {
                        gt.stats.push(r.vstat(v3)?);
                    }
                }
                g.push(Some(gt));
            }
            granules.push(Granule { start, len, t_lo, t_hi, v, g });
        }
        let blocks = if v2 {
            let k = granules.len() * (1 + nv + ng);
            Some((0..k).map(|_| Ok::<_, String>((r.u64()?, r.u32()?))).collect::<Result<Vec<_>, _>>()?)
        } else {
            None
        };
        if v2 && granules.iter().enumerate().any(|(i, g)| g.start != (i * GRANULE) as u64) {
            return Err(format!("{}: granules not aligned", path.display()));
        }
        let sub = (0..granules.len()).map(|_| Default::default()).collect();
        Ok(Self { rows, nv, ng, granules, cols_off, file, blocks, id: NEXT_PART_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed), pin: None, sub, sub_queued: Default::default(), path: path.to_path_buf(), tproj: Default::default(), tproj_off: Default::default(), proj_demand: Default::default(), proj_used: Default::default(), proj_queued: Default::default(), me: Default::default(), proj_lock: Default::default(),
            ties: Default::default(), })
    }

    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<(), String> {
        DASH_BYTES_READ.fetch_add(buf.len() as u64, std::sync::atomic::Ordering::Relaxed);
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(buf, off).map_err(|e| e.to_string())
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt;
            let mut done = 0;
            while done < buf.len() {
                let n = self.file.seek_read(&mut buf[done..], off + done as u64).map_err(|e| e.to_string())?;
                if n == 0 {
                    return Err("short read in .dash file".into());
                }
                done += n;
            }
            Ok(())
        }
    }

    /// Decoded bytes of column `col` (0 = time, then values, then groups) of granule `gi`.
    /// Keeps this part's decoded blocks resident (see `Pinned`). v1 files (raw) need no pinning.
    pub fn pinned(mut self) -> Self {
        if self.blocks.is_some() {
            let n = self.granules.len() * (1 + self.nv + self.ng);
            self.pin = Some(Pinned { slots: (0..n).map(|_| Default::default()).collect(), held: Default::default(), bytes: Default::default() });
        }
        self
    }

    /// The sub-granule time zones of granule `gi`, if built.
    pub fn sub_zones(&self, gi: usize) -> Option<&[(i64, i64, i64, i64)]> {
        self.sub.get(gi)?.get().map(|z| &z[..])
    }

    /// Records the sub-granule time zones of granule `gi` from its decoded time column.
    pub fn note_time(&self, gi: usize, t: &[i64]) {
        let Some(slot) = self.sub.get(gi) else { return };
        if slot.get().is_some() || t.len() != self.granules[gi].len as usize {
            return;
        }
        let z: Box<[(i64, i64, i64, i64)]> = t
            .chunks(SUB)
            .enumerate()
            .map(|(k, c)| {
                let (lo, hi) = c.iter().fold((i64::MAX, i64::MIN), |(a, b), &x| (a.min(x), b.max(x)));
                (lo, hi, c[0], if k == 0 { c[0] } else { t[k * SUB - 1] })
            })
            .collect();
        let _ = slot.set(z);
    }

    /// Builds the sub-granule time zones of every granule not yet covered (reads and decodes
    /// each time block once; meant for a background thread after the part opens).
    /// Whether a time-ordered projection would let time slices read far fewer granules: the
    /// granules' time spans add up to at least 4 times the part's.
    pub fn wants_time_projection(&self) -> bool {
        if self.granules.len() < 2 || self.rows > PROJ_MAX_ROWS || self.blocks.is_none() {
            return false;
        }
        let lo = self.granules.iter().map(|g| g.t_lo).min().unwrap();
        let hi = self.granules.iter().map(|g| g.t_hi).max().unwrap();
        let span = hi as i128 - lo as i128;
        let sum: i128 = self.granules.iter().map(|g| g.t_hi as i128 - g.t_lo as i128).sum();
        span > 0 && sum >= 4 * span
    }

    /// The time-ordered projection, if built.
    pub fn time_projection(&self) -> Option<Arc<DashPart>> {
        if self.tproj_off.load(std::sync::atomic::Ordering::Relaxed) || !time_projection_on() {
            return None;
        }
        self.tproj.read().unwrap().clone()
    }

    /// Stops this part from using a projection (tests of the part's own path).
    pub fn disable_time_projection(&self) {
        self.tproj_off.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Opens `<path>.t` when it is this part's projection, else (with `create`) writes it (rows
    /// ordered by time, ties in part order) and opens it. Nothing when not wanted.
    pub fn build_time_projection(&self, create: bool) -> Result<(), String> {
        if !time_projection_on() || self.tproj.read().unwrap().is_some() || !self.wants_time_projection() {
            return Ok(());
        }
        let _one = self.proj_lock.lock().unwrap();
        if self.tproj.read().unwrap().is_some() {
            return Ok(());
        }
        let pp = proj_path(&self.path);
        if pp.exists() {
            match DashPart::open(&pp) {
                Ok(d) if d.rows == self.rows && d.nv == self.nv && d.ng == self.ng => {
                    *self.tproj.write().unwrap() = Some(Arc::new(d));
                    return Ok(());
                }
                _ => {
                    let _ = crate::storage::disk::remove_file(&pp);
                }
            }
        }
        if !create {
            return Ok(());
        }
        let all = self.read_all()?;
        let mut perm: Vec<u32> = (0..all.len() as u32).collect();
        perm.sort_by_key(|&i| all.t[i as usize]);
        let mut c = IndexCols::new(self.nv, self.ng);
        c.t = perm.iter().map(|&i| all.t[i as usize]).collect();
        c.v = all.v.iter().map(|col| perm.iter().map(|&i| col[i as usize]).collect()).collect();
        c.g = all.g.iter().map(|col| perm.iter().map(|&i| col[i as usize]).collect()).collect();
        drop(all);
        let tmp = {
            let mut s = pp.as_os_str().to_owned();
            s.push(".tmp");
            PathBuf::from(s)
        };
        write_dash(&tmp, &c, &build_granules(&c))?;
        crate::storage::disk::rename(&tmp, &pp).map_err(|e| format!("{}: {e}", pp.display()))?;
        let d = DashPart::open(&pp)?;
        if d.rows != self.rows {
            return Err("projection row count differs".into());
        }
        *self.tproj.write().unwrap() = Some(Arc::new(d));
        Ok(())
    }

    /// Rough rows a time-ordered projection of this part would decode for [t0, t1]: the rows of
    /// that time range, assuming times spread evenly, plus two boundary granules.
    fn projected_cost(&self, t0: i64, t1: i64) -> u64 {
        let lo = self.granules.iter().map(|g| g.t_lo).min().unwrap_or(0) as i128;
        let hi = self.granules.iter().map(|g| g.t_hi).max().unwrap_or(0) as i128;
        let (a, b) = ((t0 as i128).max(lo), (t1 as i128).min(hi));
        if b < a {
            return 0;
        }
        let share = (b - a + 1) as f64 / (hi - lo + 1) as f64;
        (self.rows as f64 * share) as u64 + 2 * GRANULE as u64
    }

    /// Notes a query on [t0, t1] that a projection not built yet would serve with at most half
    /// the rows; queues the build once enough have been seen.
    fn note_projection_demand(&self, req: &AggReq, t0: i64, t1: i64) {
        use std::sync::atomic::Ordering::Relaxed;
        if !time_projection_on() || self.tproj_off.load(Relaxed) || self.tproj.read().unwrap().is_some() || !self.wants_time_projection() {
            return;
        }
        if self.projected_cost(t0, t1) * 2 < self.agg_cost(req, t0, t1) && self.proj_demand.fetch_add(1, Relaxed) + 1 >= proj_after() && !self.proj_queued.swap(true, Relaxed) {
            match self.me.get().and_then(|w| w.upgrade()) {
                Some(me) => queue_index_work(&me, true),
                None => self.proj_queued.store(false, Relaxed),
            }
        }
    }

    /// Rough rows `agg` decodes in this index for `req` (granules inside the range that stored
    /// totals answer count as one row).
    fn agg_cost(&self, req: &AggReq, t0: i64, t1: i64) -> u64 {
        self.granules
            .iter()
            .map(|g| {
                if g.t_hi < t0 || g.t_lo > t1 {
                    0
                } else if t0 <= g.t_lo && g.t_hi <= t1 && req.g.is_none_or(|j| g.g.get(j).is_some_and(|x| x.is_some())) {
                    1
                } else {
                    g.len as u64
                }
            })
            .sum()
    }

    pub fn build_sub_zones(&self) {
        let mut t: Vec<i64> = Vec::new();
        let mut raw = Vec::new();
        for gi in 0..self.granules.len() {
            if self.sub_zones(gi).is_none() && self.read_granule_into(gi, 0, &mut t, &mut raw).is_ok() {
                self.note_time(gi, &t);
            }
        }
    }

    /// Whether the decoded block (`gi`, `col`) is in memory (pinned or in the shared cache).
    fn resident(&self, gi: usize, col: usize) -> bool {
        if let Some(p) = &self.pin {
            if p.slots[gi * (1 + self.nv + self.ng) + col].get().is_some() {
                return true;
            }
        }
        self.blocks.is_some() && block_cache().get((self.id, gi as u32, col as u32)).is_some()
    }

    /// Rows `idx` (ascending) of block (`gi`, `col`) as stored integers (`base + q * div`),
    /// reading only the bytes those rows occupy when that is well under the whole block; the
    /// block's decimal scale, or None (nothing read into `out`) when the block is not a
    /// frame-of-reference bit-packed one (codec 5, kind 0) and must be decoded whole.
    pub fn gather_stored(&self, gi: usize, col: usize, idx: &[u32], out: &mut Vec<i64>, raw: &mut Vec<u8>) -> Result<Option<u8>, String> {
        let Some(l) = self.int_layout(gi, col, raw)? else { return Ok(None) };
        if l.codec == 6 || l.kind != 0 || idx.last().is_some_and(|&i| i as usize >= l.fields) {
            return Ok(None);
        }
        let mut q: Vec<u64> = Vec::new();
        self.fields_at(&l, idx, &mut q, raw)?;
        out.clear();
        out.extend(q.iter().map(|&x| l.base.wrapping_add((x as i64).wrapping_mul(l.div))));
        Ok(Some(l.scale))
    }

    /// The layout of block (`gi`, `col`) if it is an integer block whose fields can be read in
    /// place: codec 3 (byte-aligned), 5 (bit-packed), either kind, or 6 (double delta).
    fn int_layout(&self, gi: usize, col: usize, raw: &mut Vec<u8>) -> Result<Option<IntLayout>, String> {
        let Some(blocks) = &self.blocks else { return Ok(None) };
        let (off, len) = blocks[gi * (1 + self.nv + self.ng) + col];
        let n = self.granules[gi].len as usize;
        if len < 28 || n < 2 {
            return Ok(None);
        }
        raw.clear();
        raw.resize(28, 0);
        self.read_at(off, raw)?;
        let i64_at = |k: usize| i64::from_le_bytes(raw[k..k + 8].try_into().unwrap());
        let l = match raw[0] {
            3 if raw[1] <= 1 => IntLayout { codec: 3, kind: raw[1], bits: raw[2] as usize * 8, scale: raw[3], base: i64_at(4), first: i64_at(12), div: 1, at: off + 20, data_len: len as usize - 20, fields: n - raw[1] as usize },
            5 if raw[1] <= 1 => IntLayout { codec: 5, kind: raw[1], bits: raw[2] as usize, scale: raw[3], base: i64_at(4), first: i64_at(12), div: i64_at(20), at: off + 28, data_len: len as usize - 28, fields: n - raw[1] as usize },
            6 if n >= 3 => IntLayout { codec: 6, kind: 2, bits: raw[1] as usize, scale: raw[2], base: 0, first: i64_at(4), div: i64_at(12), at: off + 20, data_len: len as usize - 20, fields: n - 2 },
            _ => return Ok(None),
        };
        let pad = if l.codec == 3 { 0 } else { 8 };
        if l.bits > 64 || (l.codec != 3 && l.bits > 56) || l.data_len < (l.fields * l.bits).div_ceil(8) + pad {
            return Err("corrupt .dash block".into());
        }
        Ok(Some(l))
    }

    /// Fields `pos` (ascending, < `l.fields`) of a block, reading only the byte spans they
    /// occupy when that is well under the whole (spans joined across small gaps).
    fn fields_at(&self, l: &IntLayout, pos: &[u32], out: &mut Vec<u64>, raw: &mut Vec<u8>) -> Result<(), String> {
        out.clear();
        let w = l.bits;
        if w == 0 {
            out.resize(pos.len(), 0);
            return Ok(());
        }
        let mut spans: Vec<(usize, usize, usize, usize)> = Vec::new(); // (byte from, byte to, pos from, pos to)
        for (k, &i) in pos.iter().enumerate() {
            let b0 = i as usize * w / 8;
            let b1 = (b0 + 8).min(l.data_len);
            match spans.last_mut() {
                Some(sp) if b0 <= sp.1 + 256 => {
                    sp.1 = sp.1.max(b1);
                    sp.3 = k + 1;
                }
                _ => spans.push((b0, b1, k, k + 1)),
            }
        }
        let needed: usize = spans.iter().map(|s| s.1 - s.0).sum();
        if needed * 2 > l.data_len || spans.len() > 256 {
            spans = vec![(0, l.data_len, 0, pos.len())];
        }
        let mask = if w >= 64 { u64::MAX } else { (1u64 << w) - 1 };
        for (b0, b1, k0, k1) in spans {
            raw.clear();
            raw.resize(b1 - b0, 0);
            self.read_at(l.at + b0 as u64, raw)?;
            for &i in &pos[k0..k1] {
                let bit = i as usize * w;
                let o = (bit >> 3) - b0;
                let mut word = [0u8; 8];
                let m = (raw.len() - o).min(8);
                word[..m].copy_from_slice(&raw[o..o + m]);
                out.push((u64::from_le_bytes(word) >> (bit & 7)) & mask);
            }
        }
        Ok(())
    }

    /// Time rows of granule `gi` in whole runs of `SUB`-row blocks (`idx` ascending, each run
    /// starting on a block edge): frame-of-reference fields read in place, delta codecs summed
    /// from each run's first value (and the row before it, kept in the sub-granule zones).
    /// False: the block must be decoded whole.
    pub fn gather_time_runs(&self, gi: usize, idx: &[u32], zones: &[(i64, i64, i64, i64)], out: &mut Vec<i64>, raw: &mut Vec<u8>) -> Result<bool, String> {
        let n = self.granules[gi].len as usize;
        let Some(l) = self.int_layout(gi, 0, raw)? else { return Ok(false) };
        if l.kind == 0 {
            if idx.last().is_some_and(|&i| i as usize >= n) {
                return Ok(false);
            }
            let mut q: Vec<u64> = Vec::new();
            self.fields_at(&l, idx, &mut q, raw)?;
            out.clear();
            out.extend(q.iter().map(|&x| l.base.wrapping_add((x as i64).wrapping_mul(l.div))));
            return Ok(true);
        }
        let mut runs: Vec<(u32, u32)> = Vec::new();
        for &i in idx {
            match runs.last_mut() {
                Some(r) if r.1 == i => r.1 = i + 1,
                _ => runs.push((i, i + 1)),
            }
        }
        if runs.iter().any(|r| r.0 as usize % SUB != 0 || r.1 as usize > n) {
            return Ok(false);
        }
        out.clear();
        let mut q: Vec<u64> = Vec::new();
        if l.kind == 1 {
            // field k: row k+1 - row k = base + q * div
            let pos: Vec<u32> = runs.iter().flat_map(|&(a, b)| a..b - 1).collect();
            self.fields_at(&l, &pos, &mut q, raw)?;
            let mut k = 0;
            for &(a, b) in &runs {
                let mut v = if a == 0 { l.first } else { zones[a as usize / SUB].2 };
                out.push(v);
                for _ in a + 1..b {
                    v = v.wrapping_add(l.base.wrapping_add((q[k] as i64).wrapping_mul(l.div)));
                    k += 1;
                    out.push(v);
                }
            }
            return Ok(true);
        }
        // codec 6: field r-2 is the zigzag change of delta at row r (r >= 2); `div` holds the
        // first delta. Restart from a block's first value and the row before it.
        let d1 = l.div;
        let pos: Vec<u32> = runs.iter().flat_map(|&(a, b)| (a + 1).max(2)..b).map(|r| r - 2).collect();
        self.fields_at(&l, &pos, &mut q, raw)?;
        let mut k = 0;
        for &(a, b) in &runs {
            let (mut v, mut d, from) = if a == 0 {
                out.push(l.first);
                if b == 1 {
                    continue;
                }
                out.push(l.first.wrapping_add(d1));
                (l.first.wrapping_add(d1), d1, 2)
            } else {
                let z = zones[a as usize / SUB];
                out.push(z.2);
                (z.2, z.2.wrapping_sub(z.3), a + 1)
            };
            for _ in from..b {
                d = d.wrapping_add(unzigzag(q[k]));
                k += 1;
                v = v.wrapping_add(d);
                out.push(v);
            }
        }
        Ok(true)
    }

    /// (codec, kind) of block (`gi`, `col`), for tests.
    #[cfg(test)]
    pub fn block_codec(&self, gi: usize, col: usize) -> (u8, u8) {
        let (off, _) = self.blocks.as_ref().unwrap()[gi * (1 + self.nv + self.ng) + col];
        let mut b = [0u8; 2];
        self.read_at(off, &mut b).unwrap();
        (b[0], if b[0] == 6 { 2 } else { b[1] })
    }

    /// Bytes of decoded blocks held by this pinned part.
    pub fn pinned_bytes(&self) -> usize {
        self.pin.as_ref().map_or(0, |p| p.bytes.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// Decodes every block of a pinned part (no-op otherwise, or once all are resident).
    pub fn warm(&self) {
        let Some(p) = &self.pin else { return };
        let k = 1 + self.nv + self.ng;
        for (i, s) in p.slots.iter().enumerate() {
            if s.get().is_none() {
                let _ = self.block(i / k, i % k);
            }
        }
    }

    fn block(&self, gi: usize, col: usize) -> Result<Arc<Vec<u8>>, String> {
        if let Some(p) = &self.pin {
            let slot = &p.slots[gi * (1 + self.nv + self.ng) + col];
            if let Some(b) = slot.get() {
                return Ok(b.clone());
            }
            let b = self.decode_block(gi, col)?;
            if let Some(r) = super::budget::budget().try_reserve(b.len()) {
                if slot.set(b.clone()).is_ok() {
                    p.bytes.fetch_add(b.len(), std::sync::atomic::Ordering::Relaxed);
                    p.held.lock().unwrap().push(r);
                }
                return Ok(b);
            }
        }
        let key = (self.id, gi as u32, col as u32);
        let cache = block_cache();
        if let Some(b) = cache.get(key) {
            return Ok(b);
        }
        let b = self.decode_block(gi, col)?;
        cache.put(key, b.clone());
        Ok(b)
    }

    /// Granule `gi` of column `col`, decoded as `T`.
    /// Granule `gi` of column `col` into `out` (allocation reused), reading through `raw`.
    /// Key of this part in caches of its decoded blocks (the CPU block cache, GPU memory).
    pub(crate) fn cache_id(&self) -> u64 {
        self.id
    }

    pub(crate) fn read_granule_into<T: bytemuck::Pod + 'static>(&self, gi: usize, col: usize, out: &mut Vec<T>, raw: &mut Vec<u8>) -> Result<(), String> {
        let n = self.granules[gi].len as usize;
        let Some(blocks) = &self.blocks else {
            let g = &self.granules[gi];
            let v: Vec<T> = if col == 0 {
                cast_vec(self.read_t(g.start, n)?)?
            } else if col <= self.nv {
                cast_vec(self.read_v(col - 1, g.start, n)?)?
            } else {
                cast_vec(self.read_g(col - 1 - self.nv, g.start, n)?)?
            };
            *out = v;
            return Ok(());
        };
        if self.pin.is_some() {
            out.clear();
            out.extend_from_slice(bytemuck::cast_slice(&self.block(gi, col)?[..]));
            return Ok(());
        }
        if let Some(b) = block_cache().get((self.id, gi as u32, col as u32)) {
            out.clear();
            out.extend_from_slice(bytemuck::cast_slice(&b[..]));
            return Ok(());
        }
        let (off, len) = blocks[gi * (1 + self.nv + self.ng) + col];
        raw.clear();
        raw.resize(len as usize, 0);
        self.read_at(off, raw)?;
        let kind = if col == 0 {
            Kind::T
        } else if col <= self.nv {
            Kind::V
        } else {
            Kind::G
        };
        decode_col_into::<T>(raw, n, kind, out)
    }

    /// Rows `idx` (ascending) of granule `gi`, column `col` (a value or group column), read
    /// straight from a bit-packed block; false (nothing read) when the block is resident or not
    /// bit-packed, and the caller reads the whole granule.
    fn gather_granule_into<T: bytemuck::Pod + 'static>(&self, gi: usize, col: usize, idx: &[u32], out: &mut Vec<T>, raw: &mut Vec<u8>) -> Result<bool, String> {
        let Some(blocks) = &self.blocks else { return Ok(false) };
        if col == 0 || self.pin.is_some() || block_cache().get((self.id, gi as u32, col as u32)).is_some() {
            return Ok(false);
        }
        let (off, len) = blocks[gi * (1 + self.nv + self.ng) + col];
        raw.clear();
        raw.resize(len as usize, 0);
        self.read_at(off, raw)?;
        let n = self.granules[gi].len as usize;
        if col <= self.nv {
            if raw.first() == Some(&5) && !is_decimal_scale(packed_hdr(raw)?.0.scale) {
                return Ok(false);
            }
            let o: &mut Vec<f64> = cast_vec_mut(out)?;
            gather_packed(raw, n, idx, scaled_value, o)
        } else {
            let o: &mut Vec<u32> = cast_vec_mut(out)?;
            gather_packed(raw, n, idx, |x, _| x as u32, o)
        }
    }

    fn decode_typed<T: bytemuck::Pod>(&self, gi: usize, col: usize) -> Result<Vec<T>, String> {
        let (off, len) = self.blocks.as_ref().unwrap()[gi * (1 + self.nv + self.ng) + col];
        let mut buf = vec![0u8; len as usize];
        self.read_at(off, &mut buf)?;
        let kind = if col == 0 {
            Kind::T
        } else if col <= self.nv {
            Kind::V
        } else {
            Kind::G
        };
        decode_col::<T>(&buf, self.granules[gi].len as usize, kind)
    }

    fn decode_block(&self, gi: usize, col: usize) -> Result<Arc<Vec<u8>>, String> {
        let blocks = self.blocks.as_ref().unwrap();
        let (off, len) = blocks[gi * (1 + self.nv + self.ng) + col];
        let mut buf = vec![0u8; len as usize];
        self.read_at(off, &mut buf)?;
        let n = self.granules[gi].len as usize;
        Ok(Arc::new(if col == 0 {
            bytemuck::cast_slice(&decode_col::<i64>(&buf, n, Kind::T)?).to_vec()
        } else if col <= self.nv {
            bytemuck::cast_slice(&decode_col::<f64>(&buf, n, Kind::V)?).to_vec()
        } else {
            bytemuck::cast_slice(&decode_col::<u32>(&buf, n, Kind::G)?).to_vec()
        }))
    }

    /// Rows a..a+n of column `col` as `T`, copied from the (cached) decoded blocks they span.
    fn read_typed<T: bytemuck::Pod>(&self, col: usize, a: u64, n: usize) -> Result<Vec<T>, String> {
        let width = std::mem::size_of::<T>();
        // A whole granule (the scan path) decodes straight into the result and is not cached:
        // scans touch every granule once and would only push out the blocks lookups reuse.
        let gi = a as usize / GRANULE;
        if let Some(g) = self.granules.get(gi) {
            if a == g.start && n == g.len as usize {
                if self.pin.is_some() {
                    return Ok(bytemuck::cast_slice(&self.block(gi, col)?[..]).to_vec());
                }
                if let Some(b) = block_cache().get((self.id, gi as u32, col as u32)) {
                    return Ok(bytemuck::cast_slice(&b[..]).to_vec());
                }
                return self.decode_typed::<T>(gi, col);
            }
        }
        let mut out = vec![T::zeroed(); n];
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut out);
        let (mut row, end, mut at) = (a as usize, a as usize + n, 0);
        while row < end {
            let gi = row / GRANULE;
            let lo = row - gi * GRANULE;
            let hi = (end - gi * GRANULE).min(self.granules.get(gi).ok_or("row past the part")?.len as usize);
            let b = self.block(gi, col)?;
            let k = (hi - lo) * width;
            bytes[at..at + k].copy_from_slice(&b[lo * width..hi * width]);
            at += k;
            row = gi * GRANULE + hi;
        }
        Ok(out)
    }

    /// Per column: block codec/kind/width of the first granule and compressed bytes per row.
    #[cfg(test)]
    /// (column blocks' bytes now, bytes re-encoded with today's codec choice, blocks per codec
    /// in the re-encoding) for measuring codec changes on existing files.
    #[cfg(test)]
    pub fn reencode_sizes(&self) -> Result<(u64, u64, [usize; 10]), String> {
        let old: u64 = self.blocks.as_ref().map_or(0, |b| b.iter().map(|x| x.1 as u64).sum());
        let (mut new, mut codecs) = (0u64, [0usize; 10]);
        for g in &self.granules {
            let n = g.len as usize;
            let c = IndexCols {
                t: self.read_t(g.start, n)?,
                v: (0..self.nv).map(|j| self.read_v(j, g.start, n)).collect::<Result<_, _>>()?,
                g: (0..self.ng).map(|j| self.read_g(j, g.start, n)).collect::<Result<_, _>>()?,
                totals: Default::default(),
                t_bounds: Default::default(),
            };
            for b in encode_granule_blocks(&c, 0, n) {
                new += b.len() as u64;
                codecs[(b[0] as usize).min(9)] += 1;
            }
        }
        Ok((old, new, codecs))
    }

    pub fn codec_summary(&self) -> String {
        let Some(b) = &self.blocks else { return "v1 (raw)".into() };
        let k = 1 + self.nv + self.ng;
        (0..k)
            .map(|c| {
                let bytes: u64 = (0..self.granules.len()).map(|gi| b[gi * k + c].1 as u64).sum();
                let (off, len) = b[c];
                let mut buf = vec![0u8; len as usize];
                self.read_at(off, &mut buf).unwrap();
                let hdr = if buf[0] == 5 {
                    packed_hdr(&buf).map(|(x, d, _)| format!("kind {} bits {} scale {} div {d}", x.kind, x.w, x.scale)).unwrap_or_default()
                } else {
                    with_ints(&buf, |x, _| Ok(format!("kind {} w {} scale {}", x.kind, x.w, x.scale))).unwrap_or_default()
                };
                format!("[col {c}: codec {} {hdr}, {:.2} B/row]", buf[0], bytes as f64 / self.rows as f64)
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    pub fn read_t(&self, a: u64, n: usize) -> Result<Vec<i64>, String> {
        if self.blocks.is_some() {
            return self.read_typed::<i64>(0, a, n);
        }
        let mut out = vec![0i64; n];
        self.read_at(self.cols_off + a * 8, bytemuck::cast_slice_mut(&mut out))?;
        Ok(out)
    }
    pub fn read_v(&self, j: usize, a: u64, n: usize) -> Result<Vec<f64>, String> {
        if self.blocks.is_some() {
            return self.read_typed::<f64>(1 + j, a, n);
        }
        let mut out = vec![0f64; n];
        self.read_at(self.cols_off + self.rows * 8 * (1 + j as u64) + a * 8, bytemuck::cast_slice_mut(&mut out))?;
        Ok(out)
    }
    pub fn read_g(&self, j: usize, a: u64, n: usize) -> Result<Vec<u32>, String> {
        if self.blocks.is_some() {
            return self.read_typed::<u32>(1 + self.nv + j, a, n);
        }
        let mut out = vec![0u32; n];
        let base = self.cols_off + self.rows * 8 * (1 + self.nv as u64);
        self.read_at(base + self.rows * 4 * j as u64 + a * 4, bytemuck::cast_slice_mut(&mut out))?;
        Ok(out)
    }
    /// The last row of granule `k` and the first of `k + 1` have the same sort key: time, and with
    /// `by_group` the first group column. A merge orders the index and the file each on its own,
    /// so rows of one key can lie on different sides of this border in the two. (true if the
    /// index cannot be read: whoever asks then reads more)
    pub fn tied(&self, k: usize, by_group: bool) -> bool {
        if k + 1 >= self.granules.len() {
            return false;
        }
        let (a, b) = (&self.granules[k], &self.granules[k + 1]);
        if a.t_hi < b.t_lo || a.t_lo > b.t_hi {
            return false;
        }
        let ties = self.ties.get_or_init(|| (1..self.granules.len()).map(|_| Default::default()).collect());
        *ties[k].get_or_init(|| {
            let same = || -> Result<bool, String> {
                let t = self.read_t(b.start - 1, 2)?;
                Ok(t[0] == t[1] && (!by_group || self.ng == 0 || {
                    let g = self.read_g(0, b.start - 1, 2)?;
                    g[0] == g[1]
                }))
            };
            same().unwrap_or(true)
        })
    }
    /// Every index row of the part (used when merging parts).
    pub fn read_all(&self) -> Result<IndexCols, String> {
        let n = self.rows as usize;
        Ok(IndexCols {
            t: self.read_t(0, n)?,
            v: (0..self.nv).map(|j| self.read_v(j, 0, n)).collect::<Result<_, _>>()?,
            g: (0..self.ng).map(|j| self.read_g(j, 0, n)).collect::<Result<_, _>>()?,
            totals: Default::default(),
            t_bounds: Default::default(),
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Queries

/// A unit of work: one granule of a part, or one granule-sized slice of the tail.
pub enum Src<'a> {
    Part(&'a DashPart, &'a Granule, usize),
    /// A tail chunk and the tail row of its first row.
    Tail(&'a IndexCols, u64),
}

impl Src<'_> {
    fn len(&self) -> usize {
        match self {
            Src::Part(_, g, _) => g.len as usize,
            Src::Tail(c, _) => c.len(),
        }
    }
    fn t(&self) -> Result<std::borrow::Cow<'_, [i64]>, String> {
        Ok(match self {
            Src::Part(p, g, _) => p.read_t(g.start, g.len as usize)?.into(),
            Src::Tail(c, _) => (&c.t[..]).into(),
        })
    }
    fn v(&self, j: usize) -> Result<std::borrow::Cow<'_, [f64]>, String> {
        Ok(match self {
            Src::Part(p, g, _) => p.read_v(j, g.start, g.len as usize)?.into(),
            Src::Tail(c, _) => (&c.v[j][..]).into(),
        })
    }
    fn g(&self, j: usize) -> Result<std::borrow::Cow<'_, [u32]>, String> {
        Ok(match self {
            Src::Part(p, g, _) => p.read_g(j, g.start, g.len as usize)?.into(),
            Src::Tail(c, _) => (&c.g[j][..]).into(),
        })
    }
    fn nv(&self) -> usize {
        match self {
            Src::Part(p, ..) => p.nv,
            Src::Tail(c, _) => c.v.len(),
        }
    }
    /// Column `col` (0 time, 1.. values, then groups) of this source: the tail chunk's own
    /// slice, or a part granule decoded into `buf`.
    fn col_in<'b, T: bytemuck::Pod + 'static>(&'b self, col: usize, buf: &'b mut Vec<T>, raw: &mut Vec<u8>) -> Result<&'b [T], String> {
        match self {
            Src::Part(p, g, _) => {
                p.read_granule_into(g.start as usize / GRANULE, col, buf, raw)?;
                Ok(&buf[..])
            }
            Src::Tail(c, _) => {
                let s: &[u8] = if col == 0 {
                    bytemuck::cast_slice(&c.t[..])
                } else if col <= c.v.len() {
                    bytemuck::cast_slice(&c.v[col - 1][..])
                } else {
                    bytemuck::cast_slice(&c.g[col - 1 - c.v.len()][..])
                };
                bytemuck::try_cast_slice(s).map_err(|_| "column type mismatch".to_string())
            }
        }
    }
    fn granule(&self) -> Option<&Granule> {
        match self {
            Src::Part(_, g, _) => Some(g),
            Src::Tail(c, _) => c.full_totals(),
        }
    }
    /// (part index or usize::MAX for the tail, row within it)
    fn loc(&self, i: usize) -> (usize, u64) {
        match self {
            Src::Part(_, g, pi) => (*pi, g.start + i as u64),
            Src::Tail(_, base) => (usize::MAX, base + i as u64),
        }
    }
}

/// What the index is asked over: the parts and the tail, at one moment.
/// Every row's time, the value columns `vals` and group column `g` (parts, then the tail),
/// read by granule in parallel; the flag is false when any of those values is NaN (the index
/// stores NULL values as NaN, so such data cannot be told apart and callers fall back), and each
/// source's row count (parts are sorted by group then time; the tail is in arrival order).
pub fn read_columns(view: &View, vals: &[usize], g: usize) -> Result<(Vec<i64>, Vec<Vec<f64>>, Vec<u32>, bool, Vec<usize>), String> {
    use rayon::prelude::*;
    let srcs = view.sources();
    let n: usize = srcs.iter().map(|s| s.len()).sum();
    // Every source writes straight into its own slice of the outputs (one copy).
    let mut t = vec![0i64; n];
    let mut v = vec![vec![0f64; n]; vals.len()];
    let mut gg = vec![0u32; n];
    fn split<'a, T>(mut all: &'a mut [T], lens: &[usize]) -> Vec<&'a mut [T]> {
        let mut out = Vec::with_capacity(lens.len());
        for &l in lens {
            let (a, b) = std::mem::take(&mut all).split_at_mut(l);
            out.push(a);
            all = b;
        }
        out
    }
    let lens: Vec<usize> = srcs.iter().map(|s| s.len()).collect();
    let ts = split(&mut t, &lens);
    let gs = split(&mut gg, &lens);
    let mut vs: Vec<Vec<&mut [f64]>> = (0..srcs.len()).map(|_| Vec::with_capacity(vals.len())).collect();
    for col in v.iter_mut() {
        for (k, piece) in split(col, &lens).into_iter().enumerate() {
            vs[k].push(piece);
        }
    }
    let clean = srcs
        .par_iter()
        .zip(ts)
        .zip(gs)
        .zip(vs)
        .map(|(((s, to), go), vo)| {
            to.copy_from_slice(&s.t()?);
            go.copy_from_slice(&s.g(g)?);
            let mut clean = true;
            for (&j, out) in vals.iter().zip(vo) {
                let c = s.v(j)?;
                clean &= !c.iter().any(|x| x.is_nan());
                out.copy_from_slice(&c);
            }
            Ok(clean)
        })
        .collect::<Result<Vec<bool>, String>>()?
        .into_iter()
        .all(|c| c);
    // Rows per part (its granules together), then the tail as one source.
    let mut groups: Vec<(usize, usize)> = Vec::new();
    for (s, &l) in srcs.iter().zip(&lens) {
        let key = match s {
            Src::Part(_, _, pi) => *pi,
            Src::Tail(..) => usize::MAX,
        };
        match groups.last_mut() {
            Some(last) if last.0 == key => last.1 += l,
            _ => groups.push((key, l)),
        }
    }
    Ok((t, v, gg, clean, groups.into_iter().map(|x| x.1).collect()))
}

pub struct View<'a> {
    pub parts: Vec<&'a DashPart>,
    /// Tail chunks, each at most `GRANULE` rows.
    pub tail: Vec<&'a IndexCols>,
}

impl<'a> View<'a> {
    pub fn sources(&self) -> Vec<Src<'a>> {
        let mut s = Vec::new();
        for (pi, p) in self.parts.iter().enumerate() {
            for g in &p.granules {
                s.push(Src::Part(p, g, pi));
            }
        }
        let mut base = 0u64;
        for c in &self.tail {
            s.push(Src::Tail(c, base));
            base += c.len() as u64;
        }
        s
    }
    pub fn rows(&self) -> u64 {
        self.parts.iter().map(|p| p.rows).sum::<u64>() + self.tail.iter().map(|c| c.len() as u64).sum::<u64>()
    }
}

/// Bucketing of the time column: `ts < o -> 0`, else `min((ts - o) / w, m)` (as the dashboard
/// cube does).
#[derive(Clone, Copy, Debug)]
pub struct Bucket {
    pub o: i64,
    pub w: i64,
    pub m: i64,
}

impl Bucket {
    #[inline]
    fn of(&self, t: i64) -> i64 {
        if t < self.o { 0 } else { ((t - self.o) / self.w).min(self.m) }
    }
}

#[derive(Clone, Debug, Default)]
pub struct AggReq {
    pub t0: Option<i64>,
    pub t1: Option<i64>,
    /// Value column aggregated.
    pub v: usize,
    /// Rows with `value >= vmin` only (NaN never matches).
    pub vmin: Option<f64>,
    /// Group column (grouped by it).
    pub g: Option<usize>,
    /// Only these group ids.
    pub keys: Option<Vec<u32>>,
    pub buckets: Vec<Bucket>,
    /// Keep M2 for rows read one by one (VARIANCE / STDDEV); stored totals always carry it.
    pub m2: bool,
    /// Only row counts are wanted (no value aggregate, no value filter): scans may skip
    /// reading values (the accumulators' sums are then meaningless).
    pub count_only: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct Acc {
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    /// Non-NaN values; their mean and sum of squared deviations from it (NaN: unknown).
    /// Mean and M2 are kept for rows read one by one only when `AggReq::m2`.
    pub vn: u64,
    pub mean: f64,
    pub m2: f64,
}

impl Default for Acc {
    fn default() -> Self {
        Self { count: 0, sum: 0.0, min: f64::INFINITY, max: f64::NEG_INFINITY, vn: 0, mean: 0.0, m2: 0.0 }
    }
}

/// Chan et al.: (mean, M2) of two sets from their counts, means and M2s.
#[inline]
fn m2_combine(na: u64, ma: f64, m2a: f64, nb: u64, mb: f64, m2b: f64) -> (f64, f64) {
    if na == 0 {
        return (mb, m2b);
    }
    if nb == 0 {
        return (ma, m2a);
    }
    let (fa, fb) = (na as f64, nb as f64);
    let (n, d) = (fa + fb, mb - ma);
    (ma + d * fb / n, m2a + m2b + d * d * fa * fb / n)
}

impl Acc {
    #[inline]
    fn row(&mut self, x: f64) {
        self.count += 1;
        if !x.is_nan() {
            self.vn += 1;
            self.sum += x;
            self.min = self.min.min(x);
            self.max = self.max.max(x);
        }
    }
    /// `row`, also keeping M2 (Welford).
    #[inline]
    fn row_m2(&mut self, x: f64) {
        self.count += 1;
        if !x.is_nan() {
            self.vn += 1;
            let d = x - self.mean;
            self.mean += d / self.vn as f64;
            self.m2 += d * (x - self.mean);
            self.sum += x;
            self.min = self.min.min(x);
            self.max = self.max.max(x);
        }
    }
    #[inline]
    fn merge(&mut self, count: u64, s: &VStat) {
        let n = count - s.nan;
        (self.mean, self.m2) = m2_combine(self.vn, self.mean, self.m2, n, s.mean, s.m2);
        self.vn += n;
        self.count += count;
        self.sum += s.sum;
        self.min = self.min.min(s.min);
        self.max = self.max.max(s.max);
    }
    pub fn merge_acc(&mut self, o: &Acc) {
        (self.mean, self.m2) = m2_combine(self.vn, self.mean, self.m2, o.vn, o.mean, o.m2);
        self.vn += o.vn;
        self.count += o.count;
        self.sum += o.sum;
        self.min = self.min.min(o.min);
        self.max = self.max.max(o.max);
    }
}

/// Hash for cell keys (`gid * nb + cell`): one multiply, high bits folded down.
#[derive(Default, Clone, Copy)]
pub struct KeyHasher(u64);
impl std::hash::Hasher for KeyHasher {
    fn write(&mut self, b: &[u8]) {
        for &x in b {
            self.0 = (self.0 ^ x as u64).wrapping_mul(0x100_0000_01b3);
        }
    }
    #[inline]
    fn write_u64(&mut self, x: u64) {
        self.0 = (self.0 ^ x).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    #[inline]
    fn finish(&self) -> u64 {
        self.0 ^ (self.0 >> 29)
    }
}
type KeyMap = HashMap<u64, Acc, std::hash::BuildHasherDefault<KeyHasher>>;

/// Partitions of a large aggregation (by the top bits of the key hash).
const CELL_PARTS: usize = 64;
/// Cells per layout: a flat array up to `DENSE_MAX` (each rayon split has its own: <= 4 MB),
/// one hash map up to `SPARSE_MAX`, then `CELL_PARTS` maps merged partition by partition in
/// parallel (from DuckDB's radix-partitioned aggregation).
const DENSE_MAX: usize = 1 << 16;
const SPARSE_MAX: usize = 1 << 20;
/// Bytes a hash cell takes (key, totals, table overhead), for the memory cap.
const CELL_BYTES: usize = 112;

#[cfg(test)]
pub static FORCE_LAYOUT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Cells of an aggregation: `(gid, bucket cell)` -> totals.
pub enum Cells {
    Dense { nb: usize, cells: Vec<Acc> },
    Sparse { nb: usize, cells: KeyMap },
    Parted { nb: usize, parts: Vec<KeyMap> },
}

impl Cells {
    /// The layout for `groups` x `nb` cells: 1 flat, 2 one map, 3 partitioned (chosen once per
    /// aggregation: every split must share it).
    fn layout(groups: usize, nb: usize) -> u8 {
        let n = groups.max(1).saturating_mul(nb);
        #[cfg(test)]
        match FORCE_LAYOUT.load(std::sync::atomic::Ordering::Relaxed) {
            1 if n <= 1 << 24 => return 1,
            f @ (2 | 3) => return f,
            _ => {}
        }
        if n <= DENSE_MAX {
            1
        } else if n <= SPARSE_MAX {
            2
        } else {
            3
        }
    }
    fn new(groups: usize, nb: usize, layout: u8) -> Self {
        match layout {
            1 => Cells::Dense { nb, cells: vec![Acc::default(); groups.max(1) * nb] },
            2 => Cells::Sparse { nb, cells: KeyMap::default() },
            _ => Cells::Parted { nb, parts: (0..CELL_PARTS).map(|_| KeyMap::default()).collect() },
        }
    }
    #[inline]
    fn part_of(k: u64) -> usize {
        (k.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize
    }
    #[inline]
    fn at(&mut self, gid: u32, b: usize) -> &mut Acc {
        match self {
            Cells::Dense { nb, cells } => &mut cells[gid as usize * *nb + b],
            Cells::Sparse { nb, cells } => cells.entry(gid as u64 * *nb as u64 + b as u64).or_default(),
            Cells::Parted { nb, parts } => {
                let k = gid as u64 * *nb as u64 + b as u64;
                parts[Self::part_of(k)].entry(k).or_default()
            }
        }
    }
    /// Hash cells held (0 for the flat array, whose size is fixed and small).
    fn hashed(&self) -> usize {
        match self {
            Cells::Dense { .. } => 0,
            Cells::Sparse { cells, .. } => cells.len(),
            Cells::Parted { parts, .. } => parts.iter().map(|p| p.len()).sum(),
        }
    }
    /// One result from every split's cells.
    fn merge_all(mut all: Vec<Cells>) -> Cells {
        if all.len() == 1 {
            return all.pop().unwrap();
        }
        if let Some(Cells::Parted { nb, .. }) = all.first() {
            let nb = *nb;
            let mut cols: Vec<Vec<KeyMap>> = (0..CELL_PARTS).map(|_| Vec::with_capacity(all.len())).collect();
            for c in all {
                let Cells::Parted { parts, .. } = c else { unreachable!("cells of one query share a layout") };
                for (p, m) in parts.into_iter().enumerate() {
                    cols[p].push(m);
                }
            }
            let parts = cols
                .into_par_iter()
                .map(|maps| {
                    let mut maps = maps;
                    maps.sort_by_key(|m| std::cmp::Reverse(m.len()));
                    let mut it = maps.into_iter();
                    let mut a = it.next().unwrap_or_default();
                    for m in it {
                        for (k, y) in m {
                            a.entry(k).or_default().merge_acc(&y);
                        }
                    }
                    a
                })
                .collect();
            return Cells::Parted { nb, parts };
        }
        let mut it = all.into_iter();
        let first = it.next().expect("at least one split");
        it.fold(first, |a, b| a.merge(b))
    }
    fn merge(mut self, o: Cells) -> Cells {
        match (&mut self, o) {
            (Cells::Dense { cells: a, .. }, Cells::Dense { cells: b, .. }) => {
                for (x, y) in a.iter_mut().zip(&b) {
                    x.merge_acc(y);
                }
            }
            (Cells::Sparse { cells: a, .. }, Cells::Sparse { cells: b, .. }) => {
                for (k, y) in b {
                    a.entry(k).or_default().merge_acc(&y);
                }
            }
            _ => unreachable!("cells of one query share a layout"),
        }
        self
    }
    /// Non-empty cells as (gid, bucket cell, totals), sorted.
    pub fn into_vec(self) -> Vec<(u32, usize, Acc)> {
        let mut out: Vec<(u32, usize, Acc)> = match self {
            Cells::Dense { nb, cells } => cells
                .into_iter()
                .enumerate()
                .filter(|(_, a)| a.count > 0)
                .map(|(i, a)| ((i / nb) as u32, i % nb, a))
                .collect(),
            Cells::Sparse { nb, cells } => {
                cells.into_iter().filter(|(_, a)| a.count > 0).map(|(k, a)| ((k / nb as u64) as u32, (k % nb as u64) as usize, a)).collect()
            }
            Cells::Parted { nb, parts } => parts
                .into_iter()
                .flatten()
                .filter(|(_, a)| a.count > 0)
                .map(|(k, a)| ((k / nb as u64) as u32, (k % nb as u64) as usize, a))
                .collect(),
        };
        out.sort_unstable_by_key(|x| (x.0, x.1));
        out
    }
}

#[derive(Default, Clone, Copy)]
pub struct AggStats {
    pub granules_from_totals: usize,
    pub granules_scanned: usize,
}

/// Grouped totals. `groups`: dictionary size of `req.g` (for the dense layout).
/// Lowest and highest time in the view (granule bounds of the parts, rows of the tail).
pub fn time_range(view: &View) -> Option<(i64, i64)> {
    let mut r: Option<(i64, i64)> = None;
    let mut add = |lo: i64, hi: i64| r = Some(r.map_or((lo, hi), |(a, b)| (a.min(lo), b.max(hi))));
    for p in &view.parts {
        for g in &p.granules {
            add(g.t_lo, g.t_hi);
        }
    }
    for c in &view.tail {
        // A full chunk's bounds are in its stored totals: only the last chunk is scanned.
        if let Some((lo, hi)) = c.full_t_bounds() {
            add(lo, hi);
        } else if let (Some(lo), Some(hi)) = (c.t.iter().min(), c.t.iter().max()) {
            add(*lo, *hi);
        }
    }
    r
}

/// Error text when an aggregation would hold more cells than the memory budget allows; SQL
/// then leaves the query to DataFusion, which spills.
pub const TOO_MANY_CELLS: &str = "aggregation too large for the index path";

pub fn agg(view: &View, req: &AggReq, groups: usize) -> Result<(Cells, AggStats), String> {
    let b = super::budget::budget();
    // half of what the budget has left, at CELL_BYTES a cell
    agg_capped(view, req, groups, b.cap().saturating_sub(b.used()) / 2 / CELL_BYTES)
}

/// `agg` holding at most `max_cells` hash cells over all splits (checked as each source is
/// read, so one granule's rows past it at most).
pub fn agg_capped(view: &View, req: &AggReq, groups: usize, max_cells: usize) -> Result<(Cells, AggStats), String> {
    let held = std::sync::atomic::AtomicUsize::new(0);
    let nb: usize = req.buckets.iter().map(|b| (b.m + 1) as usize).product::<usize>().max(1);
    let (t0, t1) = (req.t0.unwrap_or(i64::MIN), req.t1.unwrap_or(i64::MAX));
    let keyset: Option<KeySet> = req.keys.as_ref().map(|k| KeySet::new(k));
    let ngroups = if req.g.is_some() { groups } else { 1 };
    let layout = Cells::layout(ngroups, nb);
    let cell_of = |t: i64| -> usize {
        let mut c = 0usize;
        for b in &req.buckets {
            c = c * (b.m as usize + 1) + b.of(t) as usize;
        }
        c
    };
    // per part, its time-ordered projection when that reads at most half as many rows
    let chosen: Vec<Option<Arc<DashPart>>> = if req.t0.is_some() || req.t1.is_some() {
        view.parts
            .iter()
            .map(|p| {
                let q = p.time_projection();
                if q.is_none() {
                    p.note_projection_demand(req, t0, t1);
                }
                q.filter(|q| q.agg_cost(req, t0, t1) * 2 < p.agg_cost(req, t0, t1))
            })
            .collect()
    } else {
        vec![]
    };
    let view_p;
    let view = if chosen.iter().any(Option::is_some) {
        PROJ_USES.fetch_add(chosen.iter().filter(|c| c.is_some()).count() as u64, std::sync::atomic::Ordering::Relaxed);
        for (p, c) in view.parts.iter().zip(&chosen) {
            if c.is_some() {
                p.proj_used.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        view_p = View { parts: view.parts.iter().zip(&chosen).map(|(p, c)| c.as_deref().unwrap_or(*p)).collect(), tail: view.tail.clone() };
        &view_p
    } else {
        view
    };
    let srcs = view.sources();
    // Granules that need their rows read can go to the GPU (`crate::gpu`): the rest, and the
    // tail, stay here.
    #[cfg(feature = "gpu")]
    let (srcs, gpu_cells) = gpu_split(view, srcs, req, &keyset, &cell_of, t0, t1, ngroups, nb, layout)?;
    // A few contiguous runs of sources per thread, each into one set of cells with its own
    // decode buffers: the cells to merge stay few (one per run, not one per rayon split) and
    // decoded blocks reuse memory that is already in cache.
    let per = srcs.len().div_ceil(rayon::current_num_threads() * 4).max(1);
    let r: Vec<(Cells, usize, usize, usize)> = srcs
        .par_chunks(per)
        .map(|run| -> Result<_, String> {
            let (mut cells, mut tot, mut scan, mut reported) = (Cells::new(ngroups, nb, layout), 0usize, 0usize, 0usize);
            let mut sc = Scratch::default();
            for s in run {
                let now = cells.hashed();
                if now > reported && held.fetch_add(now - reported, std::sync::atomic::Ordering::Relaxed) + (now - reported) > max_cells {
                    return Err(TOO_MANY_CELLS.to_string());
                }
                reported = reported.max(now);
                (cells, tot, scan) = agg_source(cells, tot, scan, s, req, &keyset, &cell_of, t0, t1, &mut sc)?;
            }
            Ok((cells, tot, scan, reported))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let (mut tot, mut scan) = (0, 0);
    let mut all = Vec::with_capacity(r.len() + 1);
    #[cfg(feature = "gpu")]
    if let Some((cells, n)) = gpu_cells {
        scan += n;
        all.push(cells);
    }
    for (c, t, s, _) in r {
        tot += t;
        scan += s;
        all.push(c);
    }
    if all.iter().map(Cells::hashed).sum::<usize>() > max_cells {
        return Err(TOO_MANY_CELLS.to_string());
    }
    if all.is_empty() {
        all.push(Cells::new(ngroups, nb, layout));
    }
    Ok((Cells::merge_all(all), AggStats { granules_from_totals: tot, granules_scanned: scan }))
}

/// Whether `agg_source` answers granule `gr` without reading its rows (pruned, or from its
/// stored totals). Kept in step with the top of `agg_source`.
fn without_rows(gr: &Granule, req: &AggReq, keyset: &Option<KeySet>, cell_of: &impl Fn(i64) -> usize, t0: i64, t1: i64) -> bool {
    if gr.t_hi < t0 || gr.t_lo > t1 {
        return true;
    }
    let st = &gr.v[req.v];
    if req.vmin.is_some_and(|m| st.max < m) && st.nan < gr.len as u64 {
        return true;
    }
    if st.nan == gr.len as u64 && req.vmin.is_some() {
        return true;
    }
    let inside = t0 <= gr.t_lo && gr.t_hi <= t1;
    let one_cell = cell_of(gr.t_lo) == cell_of(gr.t_hi) && req.buckets.iter().all(|b| b.of(gr.t_lo) == b.of(gr.t_hi));
    let v_ok = req.vmin.is_none_or(|m| st.nan == 0 && st.min >= m);
    if inside && one_cell && v_ok {
        match req.g {
            None if keyset.is_none() => return true,
            Some(gj) if gr.g[gj].is_some() => return true,
            _ => {}
        }
    }
    if let (Some(gj), Some(k)) = (req.g, keyset) {
        if let Some(gt) = &gr.g[gj] {
            if !gt.gids.iter().any(|g| k.contains(g)) {
                return true;
            }
        }
    }
    false
}

/// The part granules of `srcs` that `agg_source` would read row by row, aggregated on the GPU
/// when `crate::gpu` wants them (mode, size, cells): the remaining sources, and the GPU's cells
/// with how many granules they cover. In `auto` mode a GPU failure leaves all to the CPU.
#[cfg(feature = "gpu")]
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn gpu_split<'a>(
    view: &View<'a>,
    srcs: Vec<Src<'a>>,
    req: &AggReq,
    keyset: &Option<KeySet>,
    cell_of: &impl Fn(i64) -> usize,
    t0: i64,
    t1: i64,
    ngroups: usize,
    nb: usize,
    layout: u8,
) -> Result<(Vec<Src<'a>>, Option<(Cells, usize)>), String> {
    use crate::gpu;
    if req.m2 || layout != 1 || req.buckets.len() > 4 || ngroups.max(1) * nb > gpu::MAX_CELLS || req.buckets.iter().any(|b| b.w <= 0 || b.m < 0 || b.m >= u32::MAX as i64) {
        return Ok((srcs, None));
    }
    let mut take = vec![false; srcs.len()];
    let mut work: Vec<gpu::Work> = view.parts.iter().map(|p| gpu::Work { part: p, granules: vec![] }).collect();
    let mut rows = 0u64;
    for (i, s) in srcs.iter().enumerate() {
        if let Src::Part(_, gr, pi) = s {
            if !without_rows(gr, req, keyset, cell_of, t0, t1) {
                take[i] = true;
                work[*pi].granules.push(gr.start as usize / GRANULE);
                rows += gr.len as u64;
            }
        }
    }
    let Some(mode) = gpu::wanted(rows)? else { return Ok((srcs, None)) };
    work.retain(|w| !w.granules.is_empty());
    let n = take.iter().filter(|&&x| x).count();
    match gpu::agg(&work, req, ngroups, nb) {
        Ok(cells) => {
            let rest = srcs.into_iter().zip(take).filter(|(_, t)| !t).map(|(s, _)| s).collect();
            Ok((rest, Some((Cells::Dense { nb, cells }, n))))
        }
        Err(e) if mode == gpu::Mode::Required => Err(e),
        Err(e) => {
            static ONCE: std::sync::Once = std::sync::Once::new();
            ONCE.call_once(|| eprintln!("gpu: falling back to the CPU: {e}"));
            gpu::FALLBACKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok((srcs, None))
        }
    }
}

/// Group ids wanted by a key filter, as a bitset.
pub(crate) struct KeySet(Vec<u64>);
impl KeySet {
    fn new(k: &[u32]) -> Self {
        let n = k.iter().map(|&g| g as usize + 1).max().unwrap_or(0);
        let mut b = vec![0u64; n.div_ceil(64)];
        for &g in k {
            b[g as usize / 64] |= 1 << (g % 64);
        }
        KeySet(b)
    }
    #[inline]
    fn contains(&self, g: &u32) -> bool {
        self.0.get(*g as usize / 64).is_some_and(|w| w & (1 << (*g % 64)) != 0)
    }
}

/// Decode buffers reused across the sources one worker reads.
#[derive(Default)]
struct Scratch {
    t: Vec<i64>,
    v: Vec<f64>,
    g: Vec<u32>,
    raw: Vec<u8>,
    idx: Vec<u32>,
}

/// One source (a part granule or a tail chunk) into the cells; (cells, from totals, scanned).
#[allow(clippy::too_many_arguments)]
fn agg_source(
    mut cells: Cells,
    mut tot: usize,
    mut scan: usize,
    s: &Src,
    req: &AggReq,
    keyset: &Option<KeySet>,
    cell_of: &impl Fn(i64) -> usize,
    t0: i64,
    t1: i64,
    sc: &mut Scratch,
) -> Result<(Cells, usize, usize), String> {
    {
        {
            {
                if let Some(gr) = s.granule() {
                    if gr.t_hi < t0 || gr.t_lo > t1 {
                        return Ok((cells, tot, scan));
                    }
                    let st = &gr.v[req.v];
                    if req.vmin.is_some_and(|m| st.max < m) && st.nan < gr.len as u64 {
                        // every non-NaN value is below vmin, and NaN never matches
                        if st.max < req.vmin.unwrap() {
                            return Ok((cells, tot, scan));
                        }
                    }
                    if st.nan == gr.len as u64 && req.vmin.is_some() {
                        return Ok((cells, tot, scan));
                    }
                    let inside = t0 <= gr.t_lo && gr.t_hi <= t1;
                    let one_cell = cell_of(gr.t_lo) == cell_of(gr.t_hi) && req.buckets.iter().all(|b| b.of(gr.t_lo) == b.of(gr.t_hi));
                    let v_ok = req.vmin.is_none_or(|m| st.nan == 0 && st.min >= m);
                    if inside && one_cell && v_ok {
                        let cell = cell_of(gr.t_lo);
                        match req.g {
                            None if keyset.is_none() => {
                                cells.at(0, cell).merge(gr.len as u64, st);
                                return Ok((cells, tot + 1, scan));
                            }
                            Some(gj) => {
                                if let Some(gt) = &gr.g[gj] {
                                    let nv = gr.v.len();
                                    for i in 0..gt.gids.len() {
                                        if keyset.as_ref().is_none_or(|k| k.contains(&gt.gids[i])) {
                                            cells.at(gt.gids[i], cell).merge(gt.counts[i], &gt.stats[i * nv + req.v]);
                                        }
                                    }
                                    return Ok((cells, tot + 1, scan));
                                }
                            }
                            None => {}
                        }
                    }
                    // a granule with group totals that lacks every wanted key holds no match
                    if let (Some(gj), Some(k)) = (req.g, &keyset) {
                        if let Some(gt) = &gr.g[gj] {
                            if !gt.gids.iter().any(|g| k.contains(g)) {
                                return Ok((cells, tot, scan));
                            }
                        }
                    }
                }
                scan += 1;
                // A part granule inside the range and within one cube cell needs no time column.
                let fixed_cell = match &s {
                    Src::Part(_, gr, _) => {
                        let inside = t0 <= gr.t_lo && gr.t_hi <= t1;
                        let one = cell_of(gr.t_lo) == cell_of(gr.t_hi) && req.buckets.iter().all(|b| b.of(gr.t_lo) == b.of(gr.t_hi));
                        (inside && one).then(|| cell_of(gr.t_lo))
                    }
                    Src::Tail(..) => None,
                };
                let Scratch { t: tb, v: vb, g: gb, raw, idx } = sc;
                // A time slice of a part granule with sub-granule zones: only the rows of the
                // 256-row blocks the range overlaps are read, from the packed blocks.
                if let (None, Src::Part(p, gr, _), true) = (fixed_cell, &s, sub_zones_on()) {
                    let gi = gr.start as usize / GRANULE;
                    if let Some(z) = p.sub_zones(gi) {
                        let n = gr.len as usize;
                        let hit = z.iter().filter(|&&(lo, hi, _, _)| hi >= t0 && lo <= t1).count();
                        if hit == 0 {
                            return Ok((cells, tot, scan));
                        }
                        idx.clear();
                        if hit * SUB * 8 <= n {
                            for (k, &(lo, hi, _, _)) in z.iter().enumerate() {
                                if hi >= t0 && lo <= t1 {
                                    idx.extend((k * SUB) as u32..((k + 1) * SUB).min(n) as u32);
                                }
                            }
                        }
                        // Picking rows costs several times a streaming decode per row, so only
                        // a small share of the granule's rows goes this way (rows sorted by
                        // group then time leave most blocks of a granule in a short slice).
                        if !idx.is_empty() && !p.resident(gi, 0) && p.gather_time_runs(gi, idx, z, tb, raw)? {
                            // keep the rows in range (time values alongside)
                            let mut m = 0;
                            for k in 0..idx.len() {
                                if tb[k] >= t0 && tb[k] <= t1 {
                                    idx[m] = idx[k];
                                    tb[m] = tb[k];
                                    m += 1;
                                }
                            }
                            idx.truncate(m);
                            tb.truncate(m);
                            // values and groups of those rows: straight from a packed block, or
                            // picked from the whole decoded block (other codecs, resident blocks)
                            let mut stored: Vec<i64> = Vec::new();
                            let vals = if req.count_only || p.resident(gi, 1 + req.v) { None } else { p.gather_stored(gi, 1 + req.v, idx, &mut stored, raw)? };
                            vb.clear();
                            match vals {
                                _ if req.count_only => vb.resize(idx.len(), 0.0),
                                Some(255) => vb.extend(stored.iter().map(|&x| f64::from_bits(x as u64))),
                                Some(sc) if is_decimal_scale(sc) => vb.extend(stored.iter().map(|&x| scaled_value(x, sc))),
                                _ => {
                                    let mut whole: Vec<f64> = Vec::new();
                                    p.read_granule_into(gi, 1 + req.v, &mut whole, raw)?;
                                    vb.extend(idx.iter().map(|&i| whole[i as usize]));
                                }
                            }
                            if let Some(j) = req.g {
                                let col = 1 + p.nv + j;
                                gb.clear();
                                if !p.resident(gi, col) && p.gather_stored(gi, col, idx, &mut stored, raw)?.is_some() {
                                    gb.extend(stored.iter().map(|&x| x as u32));
                                } else {
                                    let mut whole: Vec<u32> = Vec::new();
                                    p.read_granule_into(gi, col, &mut whole, raw)?;
                                    gb.extend(idx.iter().map(|&i| whole[i as usize]));
                                }
                            }
                            {
                                for k in 0..idx.len() {
                                    let x = vb[k];
                                    if req.vmin.is_some_and(|m| !(x >= m)) {
                                        continue;
                                    }
                                    let gid = if req.g.is_some() { gb[k] } else { 0 };
                                    if keyset.as_ref().is_some_and(|ks| !ks.contains(&gid)) {
                                        continue;
                                    }
                                    let a = cells.at(gid, cell_of(tb[k]));
                                    if req.m2 { a.row_m2(x) } else { a.row(x) }
                                }
                                SUB_ZONE_SCANS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                return Ok((cells, tot, scan));
                            }
                        }
                    }
                }
                let t = match fixed_cell {
                    Some(_) => None,
                    None => Some(s.col_in::<i64>(0, tb, raw)?),
                };
                if let (Some(t), Src::Part(p, gr, _)) = (&t, &s) {
                    p.note_time(gr.start as usize / GRANULE, t);
                }
                // Few rows in the time range (parts are sorted by group, then time, so a time
                // slice is a little of many granules): read only their values and groups from
                // the packed blocks instead of decoding whole blocks.
                if let (Some(t), Src::Part(p, gr, _)) = (&t, s) {
                    idx.clear();
                    idx.extend((0..t.len() as u32).filter(|&i| t[i as usize] >= t0 && t[i as usize] <= t1));
                    let gi = gr.start as usize / GRANULE;
                    if idx.len() * 4 < t.len()
                        && p.gather_granule_into::<f64>(gi, 1 + req.v, idx, vb, raw)?
                        && match req.g {
                            Some(j) => p.gather_granule_into::<u32>(gi, 1 + p.nv + j, idx, gb, raw)?,
                            None => true,
                        }
                    {
                        for (k, &i) in idx.iter().enumerate() {
                            let x = vb[k];
                            if req.vmin.is_some_and(|m| !(x >= m)) {
                                continue;
                            }
                            let gid = if req.g.is_some() { gb[k] } else { 0 };
                            if keyset.as_ref().is_some_and(|ks| !ks.contains(&gid)) {
                                continue;
                            }
                            let a = cells.at(gid, cell_of(t[i as usize]));
                            if req.m2 { a.row_m2(x) } else { a.row(x) }
                        }
                        return Ok((cells, tot, scan));
                    }
                }
                let v = s.col_in::<f64>(1 + req.v, vb, raw)?;
                let g = match req.g {
                    Some(j) => Some(s.col_in::<u32>(1 + s.nv() + j, gb, raw)?),
                    None => None,
                };
                let vmin = req.vmin;
                // one cell (no groups, no buckets): a local accumulator, merged once
                if g.is_none() && keyset.is_none() && req.buckets.is_empty() {
                    let mut a = Acc::default();
                    for i in 0..v.len() {
                        if let Some(t) = &t {
                            if t[i] < t0 || t[i] > t1 {
                                continue;
                            }
                        }
                        let x = v[i];
                        if vmin.is_some_and(|m| !(x >= m)) {
                            continue;
                        }
                        if req.m2 { a.row_m2(x) } else { a.row(x) }
                    }
                    cells.at(0, 0).merge_acc(&a);
                    return Ok((cells, tot, scan));
                }
                for i in 0..v.len() {
                    let (ti, cell) = match &t {
                        Some(t) => {
                            let ti = t[i];
                            if ti < t0 || ti > t1 {
                                continue;
                            }
                            (ti, None)
                        }
                        None => (0, fixed_cell),
                    };
                    let x = v[i];
                    if let Some(m) = vmin {
                        if !(x >= m) {
                            continue;
                        }
                    }
                    let gid = match &g {
                        Some(g) => {
                            let gid = g[i];
                            if keyset.as_ref().is_some_and(|k| !k.contains(&gid)) {
                                continue;
                            }
                            gid
                        }
                        None => 0,
                    };
                    let a = cells.at(gid, cell.unwrap_or_else(|| cell_of(ti)));
                    if req.m2 { a.row_m2(x) } else { a.row(x) }
                }
                Ok((cells, tot, scan))
            }
        }
    }
}

/// One row located by the index: where it is and its index values.
#[derive(Clone, Debug)]
pub struct Hit {
    pub part: usize,
    pub row: u64,
    pub t: i64,
    pub v: Vec<f64>,
    pub g: Vec<u32>,
}

fn hit(s: &Src, i: usize, t: &[i64], nv: usize, ng: usize) -> Result<Hit, String> {
    let (part, row) = s.loc(i);
    let v = (0..nv).map(|j| s.v(j).map(|c| c[i])).collect::<Result<_, _>>()?;
    let g = (0..ng).map(|j| s.g(j).map(|c| c[i])).collect::<Result<_, _>>()?;
    Ok(Hit { part, row, t: t[i], v, g })
}

#[derive(PartialEq, PartialOrd)]
struct Ord64(f64, i64, usize, u64);
impl Eq for Ord64 {}
impl Ord for Ord64 {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&o.0).then(self.1.cmp(&o.1)).then(self.2.cmp(&o.2)).then(self.3.cmp(&o.3))
    }
}

/// The `offset..offset+limit` rows ordered by the time column (`key = None`) or a value column,
/// ascending or descending (ties: earlier time first, then storage order; parts are sorted
/// when written, so storage order alone would change with merges). NaN values are left out. Granules are read
/// best-bound first and the walk stops once no remaining granule can enter the top k.
pub fn topk(view: &View, key: Option<usize>, desc: bool, offset: usize, limit: usize, nv: usize, ng: usize) -> Result<(Vec<Hit>, usize), String> {
    let k = offset + limit;
    if k == 0 {
        return Ok((Vec::new(), 0));
    }
    let srcs = view.sources();
    // Order keys so that "better" is always larger: negate for ascending order.
    let sign = if desc { 1.0 } else { -1.0 };
    let bound = |s: &Src| -> f64 {
        match s.granule() {
            Some(g) => match key {
                None => sign * if desc { g.t_hi as f64 } else { g.t_lo as f64 },
                Some(j) => {
                    if g.v[j].nan == g.len as u64 {
                        f64::NEG_INFINITY
                    } else {
                        sign * if desc { g.v[j].max } else { g.v[j].min }
                    }
                }
            },
            None => f64::INFINITY,
        }
    };
    let mut order: Vec<usize> = (0..srcs.len()).collect();
    order.sort_by(|&a, &b| bound(&srcs[b]).total_cmp(&bound(&srcs[a])));
    // min-heap of the best k (key, part, row) seen so far, via Reverse ordering
    let mut heap: BinaryHeap<std::cmp::Reverse<Ord64>> = BinaryHeap::new();
    let mut read = 0;
    for &si in &order {
        let s = &srcs[si];
        if heap.len() >= k && bound(s) < heap.peek().unwrap().0 .0 {
            break;
        }
        read += 1;
        let t = s.t()?;
        let vals: Vec<f64> = match key {
            None => t.iter().map(|&x| x as f64).collect(),
            Some(j) => s.v(j)?.to_vec(),
        };
        for (i, &x) in vals.iter().enumerate() {
            if x.is_nan() {
                continue;
            }
            let (p, r) = s.loc(i);
            // ties: earlier time, then earlier storage position wins; both inverted (`!t`,
            // MAX - position) so that larger is better
            let item = Ord64(sign * x, !t[i], usize::MAX - p, u64::MAX - r);
            if heap.len() < k {
                heap.push(std::cmp::Reverse(item));
            } else if item > heap.peek().unwrap().0 {
                heap.pop();
                heap.push(std::cmp::Reverse(item));
            }
        }
    }
    let mut best: Vec<Ord64> = heap.into_iter().map(|r| r.0).collect();
    best.sort_by(|a, b| b.cmp(a));
    let mut out = Vec::new();
    for o in best.into_iter().skip(offset) {
        let (p, r) = (usize::MAX - o.2, u64::MAX - o.3);
        out.push(locate(view, p, r, nv, ng)?);
    }
    Ok((out, read))
}

/// The index values of one row.
pub fn locate(view: &View, part: usize, row: u64, nv: usize, ng: usize) -> Result<Hit, String> {
    if part == usize::MAX {
        let mut i = row as usize;
        let mut ci = 0;
        while i >= view.tail[ci].len() {
            i -= view.tail[ci].len();
            ci += 1;
        }
        let c = view.tail[ci];
        return Ok(Hit { part, row, t: c.t[i], v: c.v.iter().map(|x| x[i]).collect(), g: c.g.iter().map(|x| x[i]).collect() });
    }
    let p = view.parts[part];
    Ok(Hit {
        part,
        row,
        t: p.read_t(row, 1)?[0],
        v: (0..nv).map(|j| p.read_v(j, row, 1).map(|x| x[0])).collect::<Result<_, _>>()?,
        g: (0..ng).map(|j| p.read_g(j, row, 1).map(|x| x[0])).collect::<Result<_, _>>()?,
    })
}

/// Rows whose group `g` is `gid` (and time in range): the total count and the first `limit`
/// rows in storage order. Granules whose stored totals lack the key are skipped unread, and
/// granules wholly inside the range are counted from their totals once `limit` rows are found.
pub fn find(view: &View, g: usize, gid: u32, t0: i64, t1: i64, limit: usize, nv: usize, ng: usize) -> Result<(u64, Vec<Hit>, usize), String> {
    let mut count = 0u64;
    let mut rows = Vec::new();
    let mut read = 0;
    for s in view.sources() {
        if let Some(gr) = s.granule() {
            if gr.t_hi < t0 || gr.t_lo > t1 {
                continue;
            }
            if let Some(gt) = &gr.g[g] {
                match gt.gids.binary_search(&gid) {
                    Err(_) => continue,
                    Ok(i) if rows.len() >= limit && t0 <= gr.t_lo && gr.t_hi <= t1 => {
                        count += gt.counts[i];
                        continue;
                    }
                    Ok(_) => {}
                }
            }
        }
        read += 1;
        let t = s.t()?;
        let gc = s.g(g)?;
        for i in 0..t.len() {
            if gc[i] == gid && t[i] >= t0 && t[i] <= t1 {
                count += 1;
                if rows.len() < limit {
                    rows.push(hit(&s, i, &t, nv, ng)?);
                }
            }
        }
    }
    Ok((count, rows, read))
}

#[derive(Clone, Debug)]
pub struct Bar {
    pub bucket: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub count: u64,
    pub volume: f64,
    t_open: (i64, usize, u64),
    t_close: (i64, usize, u64),
}

/// OHLC bars of value column `v` in buckets of `width` from `origin` (SAMPLE BY): open is the
/// value at the earliest time in the bucket, close at the latest (ties: storage order).
/// `vol`: a value column summed as volume. Optional group filter `(g, gid)`.
#[allow(clippy::too_many_arguments)]
pub fn ohlc(view: &View, v: usize, vol: Option<usize>, filter: Option<(usize, u32)>, t0: i64, t1: i64, origin: i64, width: i64) -> Result<Vec<Bar>, String> {
    let srcs = view.sources();
    let maps: Vec<HashMap<i64, Bar>> = srcs
        .par_iter()
        .map(|s| -> Result<HashMap<i64, Bar>, String> {
            let mut m: HashMap<i64, Bar> = HashMap::new();
            if let Some(gr) = s.granule() {
                if gr.t_hi < t0 || gr.t_lo > t1 {
                    return Ok(m);
                }
                if let Some((g, gid)) = filter {
                    if let Some(gt) = &gr.g[g] {
                        if gt.gids.binary_search(&gid).is_err() {
                            return Ok(m);
                        }
                    }
                }
            }
            let t = s.t()?;
            let x = s.v(v)?;
            let vo = match vol {
                Some(j) => Some(s.v(j)?),
                None => None,
            };
            let gc = match filter {
                Some((g, _)) => Some(s.g(g)?),
                None => None,
            };
            for i in 0..t.len() {
                let ti = t[i];
                if ti < t0 || ti > t1 || x[i].is_nan() {
                    continue;
                }
                if let (Some(gc), Some((_, gid))) = (&gc, filter) {
                    if gc[i] != gid {
                        continue;
                    }
                }
                let b = origin + (ti - origin).div_euclid(width) * width;
                let (p, r) = s.loc(i);
                let pos = (ti, p, r);
                let xv = x[i];
                let e = m.entry(b).or_insert(Bar {
                    bucket: b,
                    open: xv,
                    high: xv,
                    low: xv,
                    close: xv,
                    count: 0,
                    volume: 0.0,
                    t_open: pos,
                    t_close: pos,
                });
                e.count += 1;
                e.high = e.high.max(xv);
                e.low = e.low.min(xv);
                if let Some(vo) = &vo {
                    if !vo[i].is_nan() {
                        e.volume += vo[i];
                    }
                }
                if pos < e.t_open {
                    e.t_open = pos;
                    e.open = xv;
                }
                if pos >= e.t_close {
                    e.t_close = pos;
                    e.close = xv;
                }
            }
            Ok(m)
        })
        .collect::<Result<_, _>>()?;
    let mut all: HashMap<i64, Bar> = HashMap::new();
    for m in maps {
        for (k, b) in m {
            match all.get_mut(&k) {
                None => {
                    all.insert(k, b);
                }
                Some(a) => {
                    a.count += b.count;
                    a.volume += b.volume;
                    a.high = a.high.max(b.high);
                    a.low = a.low.min(b.low);
                    if b.t_open < a.t_open {
                        a.t_open = b.t_open;
                        a.open = b.open;
                    }
                    if b.t_close > a.t_close {
                        a.t_close = b.t_close;
                        a.close = b.close;
                    }
                }
            }
        }
    }
    let mut out: Vec<Bar> = all.into_values().collect();
    out.sort_by_key(|b| b.bucket);
    Ok(out)
}

/// LATEST BY: for each group id of column `g` (or only `keys`), the row with the greatest time
/// (ties: the later in storage order). Granules are read newest-first and the walk stops once
/// every wanted group is found and no older granule can hold a newer row.
pub fn latest(view: &View, g: usize, keys: Option<&[u32]>, groups: usize, nv: usize, ng: usize) -> Result<(Vec<Hit>, usize), String> {
    let srcs = view.sources();
    let want: Option<std::collections::HashSet<u32>> = keys.map(|k| k.iter().copied().collect());
    let target = want.as_ref().map_or(groups, |w| w.len());
    let mut order: Vec<usize> = (0..srcs.len()).collect();
    let hi = |s: &Src| s.granule().map_or(i64::MAX, |g| g.t_hi);
    order.sort_by_key(|&i| std::cmp::Reverse(hi(&srcs[i])));
    let mut best: HashMap<u32, (i64, usize, u64)> = HashMap::new();
    let mut read = 0;
    for &si in &order {
        let s = &srcs[si];
        if best.len() >= target && target > 0 {
            let oldest = best.values().map(|x| x.0).min().unwrap();
            if hi(s) < oldest {
                break;
            }
        }
        if let (Some(gr), Some(w)) = (s.granule(), &want) {
            if let Some(gt) = &gr.g[g] {
                if !gt.gids.iter().any(|x| w.contains(x)) {
                    continue;
                }
            }
        }
        read += 1;
        let t = s.t()?;
        let gc = s.g(g)?;
        for i in 0..t.len() {
            let gid = gc[i];
            if want.as_ref().is_some_and(|w| !w.contains(&gid)) {
                continue;
            }
            let (p, r) = s.loc(i);
            let pos = (t[i], p, r);
            let e = best.entry(gid).or_insert(pos);
            // storage order: parts in order, tail (usize::MAX) last
            if pos > *e {
                *e = pos;
            }
        }
    }
    let mut out = Vec::new();
    let mut ids: Vec<_> = best.into_iter().collect();
    ids.sort_by_key(|x| x.0);
    for (_, (_, p, r)) in ids {
        out.push(locate(view, p, r, nv, ng)?);
    }
    Ok((out, read))
}

pub type SharedDash = Arc<DashPart>;

#[cfg(test)]
pub fn codec_report() {
    let n = GRANULE;
    let mut x = 12345u64;
    let mut rnd = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let t: Vec<i64> = (0..n).map(|_| 15_800 + (rnd() % 31) as i64).collect();
    let v: Vec<f64> = (0..n).map(|_| [1366.0, 1920.0, 1280.0, 1024.0, 0.0, 1600.0][(rnd() % 6) as usize]).collect();
    let g: Vec<u32> = (0..n).map(|_| (rnd() % 9000) as u32).collect();
    {
        let tb = encode_ints(&t, 0);
        let vb = encode_f64(&v);
        let gi: Vec<i64> = g.iter().map(|&x| x as i64).collect();
        let gb = encode_ints(&gi, 0);
        let reps = 200;
        let t0 = std::time::Instant::now();
        for _ in 0..reps {
            std::hint::black_box(decode_col::<i64>(&tb, n, Kind::T).unwrap());
            std::hint::black_box(decode_col::<f64>(&vb, n, Kind::V).unwrap());
            std::hint::black_box(decode_col::<u32>(&gb, n, Kind::G).unwrap());
        }
        let dt = t0.elapsed().as_secs_f64() / reps as f64;
        let size = tb.len() + vb.len() + gb.len();
        eprintln!("int-aligned: {size} bytes ({:.1}x), decode {:.3} ms per granule = {:.2} GB/s; codecs t {} v {} g {}", (n * 20) as f64 / size as f64, dt * 1e3, (n * 20) as f64 / dt / 1e9, tb[0], vb[0], gb[0]);
        assert_eq!(decode_col::<i64>(&tb, n, Kind::T).unwrap(), t);
        assert_eq!(decode_col::<f64>(&vb, n, Kind::V).unwrap(), v);
        assert_eq!(decode_col::<u32>(&gb, n, Kind::G).unwrap(), g);
    }

}

#[cfg(test)]
pub fn codec_roundtrip_cases() {
    let ints: Vec<Vec<i64>> = vec![
        vec![],
        vec![7],
        vec![5; 1000],
        (0..70_000).map(|i| 1_700_000_000_000_000_000 + i * 1000).collect(),
        (0..5000).rev().map(|i| i * 3 - 77).collect(),
        vec![i64::MIN, i64::MAX, 0, -1, 1, i64::MIN + 1],
        (0..3000).map(|i| ((i * 7919) % 1_000_003) as i64 * if i % 2 == 0 { 1 } else { -1 }).collect(),
        (0..65_536).map(|i| 1_700_000_000_000_000_000 + (i * 7919 % 100_000) * 1000).collect(),
        (0..65_536).map(|i| 1_700_000_000_000_000_000 + i * 230_000 + (i * 31 % 7) * 1000).collect(),
        (0..65_536).map(|i| ((i * 37) % 4000) * 25 + 10_000).collect(),
        (0..65_536).map(|i| (i % 50 + 1) * 100).collect(),
        (0..5000).map(|i| (i % 3) * (1i64 << 55)).collect(),
        vec![-5, -5, -5, 7],
        // group ids in (group, time) order: long runs (RLE, codec 8)
        (0..65_536).map(|i| 3 + (i / 9000) * 17).collect(),
        // time in (group, time) order: rising within groups, jumping back at each group (codec 9)
        (0..65_536).map(|i| 1_700_000_000_000 + (i % 4000) * 1000 + (i * 13 % 7)).collect(),
        // the same with extreme jumps
        (0..20_000).map(|i| if i % 5000 == 0 { i64::MIN / 2 } else { i * 3 }).collect(),
    ];
    {
        let rle: Vec<i64> = (0..65_536).map(|i| 3 + (i / 9000) * 17).collect();
        assert_eq!(encode_ints(&rle, 0)[0], 8, "runs pick RLE");
        let saw: Vec<i64> = (0..65_536).map(|i| 1_700_000_000_000 + (i % 4000) * 1000 + (i * 13 % 7)).collect();
        let b = encode_ints(&saw, 0);
        assert_eq!(b[0], 9, "per-group rising time picks patched deltas");
        assert!(b.len() * 4 < saw.len() * 3, "{} bytes for {} rows", b.len(), saw.len());
    }
    // decode into a reused vector (the scan path) == decode_col, for every codec and kind
    let mut ti: Vec<i64> = vec![1, 2, 3];
    let mut tf: Vec<f64> = vec![9.0];
    let mut tg: Vec<u32> = Vec::new();
    for v in &ints {
        let mut blocks = vec![encode_ints(v, 0)];
        blocks.extend(encode_ints_packed(v, 0));
        blocks.extend(encode_double_delta(v, 0));
        for b in &blocks {
            decode_col_into::<i64>(b, v.len(), Kind::T, &mut ti).unwrap();
            assert_eq!(ti, decode_col::<i64>(b, v.len(), Kind::T).unwrap(), "into, time, codec {}", b[0]);
            // gathering some rows of a bit-packed FOR block == those rows of the whole block
            let idx: Vec<u32> = (0..v.len() as u32).filter(|i| i % 7 == 3 || *i + 1 == v.len() as u32).collect();
            let mut got: Vec<i64> = vec![42];
            if gather_packed(b, v.len(), &idx, |x, _| x, &mut got).unwrap() {
                assert_eq!(got, idx.iter().map(|&i| v[i as usize]).collect::<Vec<_>>(), "gather");
            }
            if v.iter().all(|&x| (0..=u32::MAX as i64).contains(&x)) {
                decode_col_into::<u32>(b, v.len(), Kind::G, &mut tg).unwrap();
                assert_eq!(tg, decode_col::<u32>(b, v.len(), Kind::G).unwrap(), "into, group");
            }
        }
        for scale in [0u8, 2, 6] {
            let f: Vec<f64> = v.iter().map(|&x| (x % 1_000_000_000) as f64 / POW10[scale as usize]).collect();
            let b = encode_f64(&f);
            decode_col_into::<f64>(&b, f.len(), Kind::V, &mut tf).unwrap();
            let want = decode_col::<f64>(&b, f.len(), Kind::V).unwrap();
            assert!(tf.iter().zip(&want).all(|(a, b)| a.to_bits() == b.to_bits()) && tf.len() == want.len(), "into, value, codec {}", b[0]);
        }
    }
    for v in &ints {
        let b = encode_ints(v, 0);
        assert_eq!(decode_ints(&b, v.len()).unwrap().0, *v);
        if let Some(p) = encode_ints_packed(v, 0) {
            assert_eq!(decode_ints(&p, v.len()).unwrap().0, *v, "packed");
            assert_eq!(decode_ints_as(&p, v.len(), |x| x).unwrap().0, *v, "packed direct");
        }
        if let Some(d) = encode_double_delta(v, 3) {
            assert_eq!(decode_ints(&d, v.len()).unwrap(), (v.clone(), 3), "double delta");
            assert_eq!(decode_ints_as(&d, v.len(), |x| x).unwrap().0, *v, "double delta direct");
        }
    }
    // steady-rate times with jitter: double-delta is chosen and smaller than packed deltas
    let jit: Vec<i64> = (0..65_536).map(|i| 1_700_000_000_000_000_000 + i * 1_000_000 + (i * 7919 % 101) * 10_000).collect();
    let b = encode_ints(&jit, 0);
    assert_eq!(decode_ints(&b, jit.len()).unwrap().0, jit);
    let packed = encode_ints_packed(&jit, 0).unwrap().len();
    if b[0] == 6 {
        assert!(b.len() * 100 < packed * 85);
    }
    // microsecond timestamps pack to a quarter of their byte-aligned size
    let us: Vec<i64> = (0..65_536).map(|i| 1_700_000_000_000_000_000 + (i * 7919 % 100_000) * 1000).collect();
    assert_eq!(encode_ints(&us, 0)[0], 5);
    let floats: Vec<Vec<f64>> = vec![
        vec![],
        vec![1.5],
        (0..5000).map(|i| 100.0 + (i % 400) as f64 * 0.25).collect(),
        (0..5000).map(|i| 0.1 * i as f64).collect(),
        vec![f64::NAN, -0.0, 0.0, f64::INFINITY, f64::NEG_INFINITY, 1e300, -5e-324, 3.0],
        vec![1366.0, 1920.0, -1.0, 0.0],
        vec![9.0e15, -9.0e15, 1.0],
        (0..3000).map(|i| (i as f64).sqrt()).collect(),
    ];
    let walk: Vec<f64> = {
        let mut x = 100.0f64;
        (0..65_536).map(|i| { x += ((i * 7919 % 13) as f64 - 6.0) * 1e-3 * std::f64::consts::PI; x }).collect()
    };
    let mut floats = floats;
    floats.push(walk.clone());
    floats.push((0..4000).map(|i| if i % 10 < 7 { 2.5f64.sqrt() } else { (i as f64).ln() }).collect());
    // f32 values (as from a REAL column): prices, negatives, whole numbers, a non-decimal f32
    // parsed from text, as ingested values are: each the f32 nearest its decimal
    let f32s: Vec<f64> = (0..20_000).map(|i| format!("{:.2}", ((i * i * 7919 + i * 31) % 9000) as f64 / 100.0 - 20.0).parse::<f32>().unwrap() as f64).collect();
    let b = encode_f64(&f32s);
    let sc = match b[0] {
        5 => packed_hdr(&b).unwrap().0.scale,
        6 => b[2],
        _ => with_ints(&b, |h, _| Ok(h.scale)).unwrap(),
    };
    assert_eq!(sc, 2 | F32_SCALE, "f32 prices are decimals at scale 2, rounded through f32");
    floats.push(f32s);
    floats.push(vec![(1.0f32 / 3.0) as f64, 0.1f32 as f64, -7.25f32 as f64]);
    floats.push(vec![(1.0f32 / 3.0) as f64, f32::NAN as f64]);
    for v in &floats {
        let b = encode_f64(v);
        let d = decode_f64(&b, v.len()).unwrap();
        assert_eq!(d.iter().map(|x| x.to_bits()).collect::<Vec<_>>(), v.iter().map(|x| x.to_bits()).collect::<Vec<_>>());
        if let Some(g) = encode_gorilla(v) {
            let d = decode_gorilla(&g, v.len()).unwrap();
            assert_eq!(d.iter().map(|x| x.to_bits()).collect::<Vec<_>>(), v.iter().map(|x| x.to_bits()).collect::<Vec<_>>(), "gorilla");
        }
    }
    // the choice is never larger than the raw-bits block or the Gorilla one
    let rep: Vec<f64> = (0..65_536).map(|i| if i % 100 < 95 { 2.0f64.sqrt() } else { 3.0f64.sqrt() }).collect();
    for v in [&rep, &walk] {
        let b = encode_f64(v);
        let raw = encode_ints(&v.iter().map(|x| x.to_bits() as i64).collect::<Vec<_>>(), 255).len();
        let g = encode_gorilla(v).unwrap().len();
        assert!(b.len() <= raw && b.len() <= g * 100 / 85 + 1, "codec {} {} raw {raw} gorilla {g}", b[0], b.len());
    }
}

#[cfg(test)]
/// v1 writer, kept for tests of reading old files. Writes `path` (via a temporary file, fsynced, renamed) for these rows; returns their granules.
pub fn write_dash_v1(path: &Path, c: &IndexCols, granules: &[Granule]) -> Result<(), String> {
    let (nv, ng, rows) = (c.v.len(), c.g.len(), c.len());
    let mut w = W(Vec::new());
    for g in granules {
        w.u64(g.start);
        w.u32(g.len);
        w.i64(g.t_lo);
        w.i64(g.t_hi);
        for s in &g.v {
            w.vstat(s);
        }
        for gt in &g.g {
            match gt {
                None => w.u32(u32::MAX),
                Some(gt) => {
                    w.u32(gt.gids.len() as u32);
                    for i in 0..gt.gids.len() {
                        w.u32(gt.gids[i]);
                        w.u64(gt.counts[i]);
                        for j in 0..nv {
                            w.vstat(&gt.stats[i * nv + j]);
                        }
                    }
                }
            }
        }
    }
    let header_len = 8 + 4 + 4 + 8 + 4 + 8;
    let cols_off = (header_len + w.0.len()) as u64;
    let mut h = W(Vec::with_capacity(header_len));
    h.0.extend_from_slice(MAGIC);
    h.u32(nv as u32);
    h.u32(ng as u32);
    h.u64(rows as u64);
    h.u32(granules.len() as u32);
    h.u64(cols_off);
    let tmp = path.with_extension("dash.tmp");
    let mut f = std::io::BufWriter::with_capacity(8 << 20, File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?);
    let io = |e: std::io::Error| e.to_string();
    f.write_all(&h.0).map_err(io)?;
    f.write_all(&w.0).map_err(io)?;
    f.write_all(bytemuck::cast_slice(&c.t)).map_err(io)?;
    for col in &c.v {
        f.write_all(bytemuck::cast_slice(col)).map_err(io)?;
    }
    for col in &c.g {
        f.write_all(bytemuck::cast_slice(col)).map_err(io)?;
    }
    let f = f.into_inner().map_err(|e| e.to_string())?;
    crate::format::sync_or_defer(&f, path).map_err(io)?;
    drop(f);
    crate::storage::disk::rename(&tmp, path).map_err(io)?;
    Ok(())
}

#[cfg(test)]
mod unpack_bench {
    /// Unpacking speed and correctness for every width (run with --ignored --nocapture).
    #[test]
    #[ignore]
    fn unpack_speed() {
        let m = 1 << 20;
        for bits in [1u8, 3, 7, 8, 12, 17, 24, 32, 40] {
            let mask = if bits == 64 { u64::MAX } else { (1u64 << bits) - 1 };
            let vals: Vec<u64> = (0..m as u64).map(|i| i.wrapping_mul(0x9E3779B97F4A7C15) & mask).collect();
            let mut data = vec![0u8; (m * bits as usize).div_ceil(8) + 8];
            for (i, &v) in vals.iter().enumerate() {
                let bit = i * bits as usize;
                let mut w = u64::from_le_bytes(data[bit / 8..bit / 8 + 8].try_into().unwrap());
                w |= v << (bit % 8);
                data[bit / 8..bit / 8 + 8].copy_from_slice(&w.to_le_bytes());
            }
            let mut out: Vec<i64> = Vec::new();
            let t = std::time::Instant::now();
            for _ in 0..20 {
                super::unpack_into(&data, bits, m, |q| 5i64.wrapping_add(q as i64 * 3), &mut out).unwrap();
            }
            let ns = t.elapsed().as_nanos() as f64 / (20.0 * m as f64);
            assert!(out.iter().zip(&vals).all(|(&o, &v)| o == 5 + v as i64 * 3), "bits {bits}");
            println!("bits {bits:2}: {ns:.3} ns/value");
        }
    }
}
