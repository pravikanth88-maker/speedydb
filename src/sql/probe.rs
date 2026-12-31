// Phase 2, step S1 (docs/PLAN_PHASE2_STORAGE.md): is a block format of our own faster than Vortex
// on this machine? Measures only; nothing in the engine calls it. Removed if S1 misses its stop
// line (1.5x on scans, files at most 1.3x Vortex's).
//
//   speedydb probe-storage <table dir> <out dir> [--cols a,b,..] [--threads 1,4,16] [--reps 5]
//
// For each integer column: the same loops (exact sum, count of one value, min and max) run
//   vortex: over the Arrow arrays the engine gets from the table's Vortex files today
//           (`SELECT col FROM t` through our DataFusion session, one stream per thread);
//   blocks: over a file of our own blocks, memory-mapped: 65,536 rows a block, encoded as
//           described at "our blocks" below (round 1 had only whole-byte widths: files 2.1x
//           Vortex's, so round 2 added exact bit widths, runs and dictionaries).
// "first" drops the files from the page cache (posix_fadvise DONTNEED) and opens them again;
// "best" is the best of the repeats with the files cached (and, for blocks, kept mapped, as an
// engine keeps its files open). Both paths must give equal answers. Sizes: our file against a
// Vortex file of the same column written by the importer's writer.

use super::SqlEngine;
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::*;
use futures::StreamExt;
use rayon::prelude::*;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

pub const BLOCK_ROWS: usize = 65_536;
const MAGIC: &[u8; 8] = b"SPBLKP2\0";
const DIR_ENTRY: usize = 32;

// ---- the shared loops ---------------------------------------------------------------------

pub trait Num: Copy + Send + Sync + 'static {
    /// 8-byte values: sums and min/max in 128 bits (an i64 sum can overflow, a u64 offset can
    /// exceed i64::MAX).
    const WIDE: bool;
    fn i(self) -> i64;
    fn w(self) -> i128;
}
macro_rules! num { ($wide:expr; $($t:ty),*) => { $(impl Num for $t {
    const WIDE: bool = $wide;
    #[inline(always)] fn i(self) -> i64 { self as i64 }
    #[inline(always)] fn w(self) -> i128 { self as i128 }
})* } }
num!(false; i8, i16, i32, u8, u16, u32);
num!(true; i64, u64);

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Op {
    Sum,
    CountEq(i64),
    MinMax,
}

/// An answer that combines across pieces: (sum or count, min, max).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Res(pub i128, pub i64, pub i64);
pub const EMPTY: Res = Res(0, i64::MAX, i64::MIN);
impl Res {
    fn add(self, o: Res) -> Res {
        Res(self.0 + o.0, self.1.min(o.1), self.2.max(o.2))
    }
}

/// `base` is added to every value (the block minimum; 0 for Arrow arrays).
#[inline]
fn run_op<T: Num>(v: &[T], base: i64, op: Op) -> Res {
    match op {
        Op::Sum => {
            let s: i128 = if T::WIDE { v.iter().map(|&x| x.w()).sum() } else { v.chunks(4096).map(|c| c.iter().map(|&x| x.i()).sum::<i64>() as i128).sum() };
            Res(s + base as i128 * v.len() as i128, i64::MAX, i64::MIN)
        }
        Op::CountEq(k) => {
            // bitwise: for u64 offsets the wrapped difference has the same 64 bits
            let k = k.wrapping_sub(base);
            Res(v.iter().filter(|&&x| x.i() == k).count() as i128, i64::MAX, i64::MIN)
        }
        Op::MinMax if v.is_empty() => EMPTY,
        Op::MinMax if T::WIDE => {
            let (lo, hi) = v.iter().fold((i128::MAX, i128::MIN), |(a, b), &x| (a.min(x.w()), b.max(x.w())));
            Res(0, (lo + base as i128) as i64, (hi + base as i128) as i64)
        }
        Op::MinMax => {
            let (lo, hi) = v.iter().fold((i64::MAX, i64::MIN), |(a, b), &x| (a.min(x.i()), b.max(x.i())));
            Res(0, lo + base, hi + base)
        }
    }
}

/// Values of an integer-like Arrow array as i64 (for writing blocks); None for other types.
fn to_i64(a: &ArrayRef) -> Option<Vec<i64>> {
    macro_rules! p { ($t:ty) => { a.as_primitive::<$t>().values().iter().map(|&x| x as i64).collect() } }
    Some(match a.data_type() {
        DataType::Int8 => p!(Int8Type),
        DataType::Int16 => p!(Int16Type),
        DataType::Int32 => p!(Int32Type),
        DataType::Int64 => p!(Int64Type),
        DataType::UInt8 => p!(UInt8Type),
        DataType::UInt16 => p!(UInt16Type),
        DataType::UInt32 => p!(UInt32Type),
        DataType::Date32 => p!(Date32Type),
        DataType::Timestamp(TimeUnit::Second, _) => p!(TimestampSecondType),
        DataType::Timestamp(TimeUnit::Millisecond, _) => p!(TimestampMillisecondType),
        DataType::Timestamp(TimeUnit::Microsecond, _) => p!(TimestampMicrosecondType),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => p!(TimestampNanosecondType),
        _ => return None,
    })
}

/// The op over an Arrow array in its own width, as the engine holds it.
fn arrow_op(a: &ArrayRef, op: Op) -> Res {
    assert_eq!(a.null_count(), 0, "probe: columns with NULLs are not measured");
    macro_rules! p { ($t:ty) => { run_op(a.as_primitive::<$t>().values(), 0, op) } }
    match a.data_type() {
        DataType::Int8 => p!(Int8Type),
        DataType::Int16 => p!(Int16Type),
        DataType::Int32 => p!(Int32Type),
        DataType::Int64 => p!(Int64Type),
        DataType::UInt8 => p!(UInt8Type),
        DataType::UInt16 => p!(UInt16Type),
        DataType::UInt32 => p!(UInt32Type),
        DataType::Date32 => p!(Date32Type),
        DataType::Timestamp(TimeUnit::Second, _) => p!(TimestampSecondType),
        DataType::Timestamp(TimeUnit::Millisecond, _) => p!(TimestampMillisecondType),
        DataType::Timestamp(TimeUnit::Microsecond, _) => p!(TimestampMicrosecondType),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => p!(TimestampNanosecondType),
        t => panic!("probe: type {t} not measured"),
    }
}

// ---- our blocks -----------------------------------------------------------------------------
//
// Round 2: each block takes the smallest of four encodings (all values as distances from the
// block's minimum):
//   CONST  one value in the whole block: no payload;
//   FOR    bit-packed at the exact width the block needs, in groups of 1,024 values laid out in
//          lanes (FastLanes' idea): 32 lanes of u32 words up to 32 bits, 16 lanes of u64 above.
//          Value r*LANES+l sits in lane l, so one shift and mask unpack every lane at once and
//          the compiler vectorizes the loop;
//   RLE    runs: run lengths (u16, length-1) and run values (1, 2, 4 or 8 bytes);
//   DICT   the block's distinct values, sorted (1, 2, 4 or 8 bytes), and bit-packed codes.
//          Only when it saves at least 10% against FOR (decoding goes through the dictionary).
// Payloads start 64-byte aligned; RLE and DICT have a 64-byte header (count u32, value bytes
// u8, code bits u8).

const E_CONST: u8 = 0;
const E_FOR: u8 = 1;
const E_RLE: u8 = 2;
const E_DICT: u8 = 3;
const GROUP: usize = 1024;

fn bits_for(r: u64) -> usize {
    (64 - r.leading_zeros()) as usize
}

fn byte_width(r: u64) -> usize {
    match r {
        0..=0xff => 1,
        0x100..=0xffff => 2,
        0x1_0000..=0xffff_ffff => 4,
        _ => 8,
    }
}

fn pad64(out: &mut Vec<u8>) {
    out.resize(out.len().next_multiple_of(64), 0);
}

/// Packs `v` (each below 2^w, 1 <= w <= 64) in groups of 1,024; the last group padded with 0.
fn pack(v: &[u64], w: usize, out: &mut Vec<u8>) {
    for g in v.chunks(GROUP) {
        let mut x = [0u64; GROUP];
        x[..g.len()].copy_from_slice(g);
        if w <= 32 {
            let mut words = vec![0u32; w * 32];
            for r in 0..32 {
                let (k, s) = ((r * w) / 32, (r * w) % 32);
                for l in 0..32 {
                    let val = x[r * 32 + l];
                    words[k * 32 + l] |= (val << s) as u32;
                    if s + w > 32 {
                        words[(k + 1) * 32 + l] |= (val >> (32 - s)) as u32;
                    }
                }
            }
            words.iter().for_each(|x| out.extend_from_slice(&x.to_le_bytes()));
        } else {
            let mut words = vec![0u64; w * 16];
            for r in 0..64 {
                let (k, s) = ((r * w) / 64, (r * w) % 64);
                for l in 0..16 {
                    let val = x[r * 16 + l];
                    words[k * 16 + l] |= val << s;
                    if s + w > 64 {
                        words[(k + 1) * 16 + l] |= val >> (64 - s);
                    }
                }
            }
            words.iter().for_each(|x| out.extend_from_slice(&x.to_le_bytes()));
        }
    }
}

/// One group of 1,024 values of `W` bits (W <= 32) from `W * 32` words.
fn unpack32<const W: usize>(src: &[u32], out: &mut [u32; GROUP]) {
    let src = &src[..W * 32];
    if W == 0 {
        *out = [0; GROUP];
        return;
    }
    let mask = u32::MAX >> (32 - W);
    for r in 0..32 {
        let (k, s) = ((r * W) / 32, (r * W) % 32);
        let lo: &[u32; 32] = src[k * 32..k * 32 + 32].try_into().unwrap();
        let o: &mut [u32; 32] = (&mut out[r * 32..r * 32 + 32]).try_into().unwrap();
        if s + W > 32 {
            let hi: &[u32; 32] = src[(k + 1) * 32..(k + 1) * 32 + 32].try_into().unwrap();
            for l in 0..32 {
                o[l] = ((lo[l] >> s) | (hi[l] << (32 - s))) & mask;
            }
        } else {
            for l in 0..32 {
                o[l] = (lo[l] >> s) & mask;
            }
        }
    }
}

/// One group of 1,024 values of `W` bits (32 < W <= 64) from `W * 16` words.
fn unpack64<const W: usize>(src: &[u64], out: &mut [u64; GROUP]) {
    let src = &src[..W * 16];
    let mask = u64::MAX >> (64 - W);
    for r in 0..64 {
        let (k, s) = ((r * W) / 64, (r * W) % 64);
        let lo: &[u64; 16] = src[k * 16..k * 16 + 16].try_into().unwrap();
        let o: &mut [u64; 16] = (&mut out[r * 16..r * 16 + 16]).try_into().unwrap();
        if s + W > 64 {
            let hi: &[u64; 16] = src[(k + 1) * 16..(k + 1) * 16 + 16].try_into().unwrap();
            for l in 0..16 {
                o[l] = ((lo[l] >> s) | (hi[l] << (64 - s))) & mask;
            }
        } else {
            for l in 0..16 {
                o[l] = (lo[l] >> s) & mask;
            }
        }
    }
}

type Un32 = fn(&[u32], &mut [u32; GROUP]);
type Un64 = fn(&[u64], &mut [u64; GROUP]);
macro_rules! table { ($f:ident; $($w:literal)*) => { [$($f::<$w>),*] } }
static UN32: [Un32; 33] = table!(unpack32; 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32);
static UN64: [Un64; 32] = table!(unpack64; 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63 64);

/// A block: (min, max, encoding, bits, payload).
fn encode_block(c: &[i64]) -> (i64, i64, u8, u8, Vec<u8>) {
    let (min, max) = c.iter().fold((i64::MAX, i64::MIN), |(a, b), &x| (a.min(x), b.max(x)));
    if min == max {
        return (min, max, E_CONST, 0, vec![]);
    }
    let off: Vec<u64> = c.iter().map(|&x| x.wrapping_sub(min) as u64).collect();
    let range = max.wrapping_sub(min) as u64;
    let (w, bw, groups) = (bits_for(range), byte_width(range), c.len().div_ceil(GROUP));
    let for_bytes = groups * w * 128;
    let runs = 1 + off.windows(2).filter(|p| p[0] != p[1]).count();
    let rle_bytes = 64 + (runs * 2).next_multiple_of(64) + runs * bw;
    let mut dict = off.clone();
    dict.sort_unstable();
    dict.dedup();
    let wc = bits_for(dict.len() as u64 - 1);
    let dict_bytes = 64 + (dict.len() * bw).next_multiple_of(64) + groups * wc * 128;
    let header = |out: &mut Vec<u8>, n: usize, wc: usize| {
        out.extend_from_slice(&(n as u32).to_le_bytes());
        out.extend_from_slice(&[bw as u8, wc as u8]);
        pad64(out);
    };
    let mut out = Vec::new();
    if rle_bytes < for_bytes && rle_bytes <= dict_bytes {
        header(&mut out, runs, 0);
        let mut starts = vec![0usize];
        starts.extend((1..off.len()).filter(|&i| off[i] != off[i - 1]));
        for (i, &s) in starts.iter().enumerate() {
            let e = starts.get(i + 1).copied().unwrap_or(off.len());
            out.extend_from_slice(&((e - s - 1) as u16).to_le_bytes());
        }
        pad64(&mut out);
        starts.iter().for_each(|&s| out.extend_from_slice(&off[s].to_le_bytes()[..bw]));
        (min, max, E_RLE, 0, out)
    } else if dict_bytes * 10 <= for_bytes * 9 {
        header(&mut out, dict.len(), wc);
        dict.iter().for_each(|d| out.extend_from_slice(&d.to_le_bytes()[..bw]));
        pad64(&mut out);
        let codes: Vec<u64> = off.iter().map(|x| dict.binary_search(x).unwrap() as u64).collect();
        pack(&codes, wc, &mut out);
        (min, max, E_DICT, wc as u8, out)
    } else {
        pack(&off, w, &mut out);
        (min, max, E_FOR, w as u8, out)
    }
}

/// Writes `v` as blocks; returns the file's bytes and the blocks of each encoding.
/// Layout: magic, rows u64, blocks u64; per block (32 bytes) min i64, max i64, offset u64, rows
/// u32, encoding u8, bits u8, 2 zero bytes; then the payloads, each 64-byte aligned.
pub fn write_blocks(v: &[i64], path: &Path) -> std::io::Result<(u64, [usize; 4])> {
    let enc: Vec<(i64, i64, u8, u8, Vec<u8>)> = v.par_chunks(BLOCK_ROWS).map(encode_block).collect();
    let mut kinds = [0usize; 4];
    enc.iter().for_each(|e| kinds[e.2 as usize] += 1);
    let head = 24 + enc.len() * DIR_ENTRY;
    let mut at = head.next_multiple_of(64);
    let mut out = Vec::with_capacity(at + enc.iter().map(|e| e.4.len() + 64).sum::<usize>());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(v.len() as u64).to_le_bytes());
    out.extend_from_slice(&(enc.len() as u64).to_le_bytes());
    for (i, e) in enc.iter().enumerate() {
        let rows = (v.len() - i * BLOCK_ROWS).min(BLOCK_ROWS) as u32;
        out.extend_from_slice(&e.0.to_le_bytes());
        out.extend_from_slice(&e.1.to_le_bytes());
        out.extend_from_slice(&(at as u64).to_le_bytes());
        out.extend_from_slice(&rows.to_le_bytes());
        out.extend_from_slice(&[e.2, e.3, 0, 0]);
        at = (at + e.4.len()).next_multiple_of(64);
    }
    for e in &enc {
        pad64(&mut out);
        out.extend_from_slice(&e.4);
    }
    std::fs::write(path, &out)?;
    Ok((out.len() as u64, kinds))
}

struct Dir {
    min: i64,
    off: usize,
    rows: usize,
    enc: u8,
    bits: usize,
}

/// A block file mapped into memory.
pub struct Blocks {
    ptr: *const u8,
    len: usize,
    dir: Vec<Dir>,
}
unsafe impl Send for Blocks {}
unsafe impl Sync for Blocks {}

/// `$s` bound to the `n` values of `bw` bytes at `p` as a slice of their own type.
macro_rules! by_width {
    ($bw:expr, $p:expr, $n:expr, |$s:ident| $body:expr) => {
        match $bw {
            1 => { let $s = std::slice::from_raw_parts($p, $n); $body }
            2 => { let $s = std::slice::from_raw_parts($p as *const u16, $n); $body }
            4 => { let $s = std::slice::from_raw_parts($p as *const u32, $n); $body }
            _ => { let $s = std::slice::from_raw_parts($p as *const u64, $n); $body }
        }
    };
}

impl Blocks {
    #[cfg(target_os = "linux")]
    pub fn open(path: &Path) -> std::io::Result<Blocks> {
        use std::os::fd::AsRawFd;
        let f = std::fs::File::open(path)?;
        let len = f.metadata()?.len() as usize;
        let ptr = unsafe { libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ, libc::MAP_PRIVATE, f.as_raw_fd(), 0) };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error());
        }
        let b = unsafe { std::slice::from_raw_parts(ptr as *const u8, len) };
        let bad = || std::io::Error::other("probe: not a block file");
        if len < 24 || &b[..8] != MAGIC {
            return Err(bad());
        }
        let u = |at: usize| u64::from_le_bytes(b[at..at + 8].try_into().unwrap());
        let n = u(16) as usize;
        if 24 + n * DIR_ENTRY > len {
            return Err(bad());
        }
        let mut dir = Vec::with_capacity(n);
        for i in 0..n {
            let e = 24 + i * DIR_ENTRY;
            let d = Dir { min: u(e) as i64, off: u(e + 16) as usize, rows: u32::from_le_bytes(b[e + 24..e + 28].try_into().unwrap()) as usize, enc: b[e + 28], bits: b[e + 29] as usize };
            let groups = d.rows.div_ceil(GROUP);
            let head = |at: usize| -> Option<(usize, usize, usize)> {
                let h = b.get(at..at + 6)?;
                Some((u32::from_le_bytes(h[..4].try_into().unwrap()) as usize, h[4] as usize, h[5] as usize))
            };
            let need = match d.enc {
                E_CONST => Some(0),
                E_FOR if (1..=64).contains(&d.bits) => Some(groups * d.bits * 128),
                E_RLE => head(d.off).filter(|h| matches!(h.1, 1 | 2 | 4 | 8) && h.0 >= 1).map(|(r, bw, _)| 64 + (r * 2).next_multiple_of(64) + r * bw),
                E_DICT => head(d.off).filter(|h| matches!(h.1, 1 | 2 | 4 | 8) && h.0 >= 2 && h.2 == d.bits && d.bits <= 32).map(|(k, bw, wc)| 64 + (k * bw).next_multiple_of(64) + groups * wc * 128),
                _ => None,
            };
            if d.off % 64 != 0 || need.is_none_or(|x| d.off + x > len) {
                return Err(bad());
            }
            dir.push(d);
        }
        Ok(Blocks { ptr: ptr as *const u8, len, dir })
    }
    #[cfg(not(target_os = "linux"))]
    pub fn open(_: &Path) -> std::io::Result<Blocks> {
        Err(std::io::Error::other("probe: Linux only"))
    }

    /// The op over the bit-packed groups at `p` (`bits` wide, `rows` values), each group
    /// unpacked into a buffer that `f` turns into an answer.
    unsafe fn groups(p: *const u8, bits: usize, rows: usize, mut f32: impl FnMut(&[u32]) -> Res, mut f64: impl FnMut(&[u64]) -> Res) -> Res {
        let mut r = EMPTY;
        let groups = rows.div_ceil(GROUP);
        unsafe {
            if bits <= 32 {
                let words = std::slice::from_raw_parts(p as *const u32, groups * bits * 32);
                let (un, mut buf) = (UN32[bits], [0u32; GROUP]);
                for g in 0..groups {
                    un(&words[g * bits * 32..], &mut buf);
                    r = r.add(f32(&buf[..(rows - g * GROUP).min(GROUP)]));
                }
            } else {
                let words = std::slice::from_raw_parts(p as *const u64, groups * bits * 16);
                let (un, mut buf) = (UN64[bits - 33], [0u64; GROUP]);
                for g in 0..groups {
                    un(&words[g * bits * 16..], &mut buf);
                    r = r.add(f64(&buf[..(rows - g * GROUP).min(GROUP)]));
                }
            }
        }
        r
    }

    fn block(&self, i: usize, op: Op) -> Res {
        let d = &self.dir[i];
        // SAFETY: bounds checked at open; payloads 64-byte aligned, so every width is aligned
        let p = unsafe { self.ptr.add(d.off) };
        let head = || unsafe { (std::ptr::read(p as *const u32) as usize, *p.add(4) as usize) };
        unsafe {
            match d.enc {
                E_CONST => match op {
                    Op::Sum => Res(d.min as i128 * d.rows as i128, i64::MAX, i64::MIN),
                    Op::CountEq(k) => Res(if k == d.min { d.rows as i128 } else { 0 }, i64::MAX, i64::MIN),
                    Op::MinMax => Res(0, d.min, d.min),
                },
                E_FOR => Self::groups(p, d.bits, d.rows, |v| run_op(v, d.min, op), |v| run_op(v, d.min, op)),
                E_RLE => {
                    let (runs, bw) = head();
                    let lens = std::slice::from_raw_parts(p.add(64) as *const u16, runs);
                    let vals = p.add(64 + (runs * 2).next_multiple_of(64));
                    by_width!(bw, vals, runs, |vals| match op {
                        Op::Sum => {
                            let s: i128 = vals.iter().zip(lens).map(|(&v, &n)| v as i128 * (n as i128 + 1)).sum();
                            Res(s + d.min as i128 * d.rows as i128, i64::MAX, i64::MIN)
                        }
                        Op::CountEq(k) => {
                            let k = k.wrapping_sub(d.min) as u64;
                            Res(vals.iter().zip(lens).filter(|(v, _)| **v as u64 == k).map(|(_, &n)| n as i128 + 1).sum(), i64::MAX, i64::MIN)
                        }
                        Op::MinMax => {
                            let (lo, hi) = vals.iter().fold((u64::MAX, 0u64), |(a, b), &v| (a.min(v as u64), b.max(v as u64)));
                            Res(0, d.min.wrapping_add(lo as i64), d.min.wrapping_add(hi as i64))
                        }
                    })
                }
                _ => {
                    let (k, bw) = head();
                    let dict = p.add(64);
                    let codes = p.add(64 + (k * bw).next_multiple_of(64));
                    by_width!(bw, dict, k, |dict| match op {
                        // sorted: the ends are the extremes
                        Op::MinMax => Res(0, d.min.wrapping_add(dict[0] as i64), d.min.wrapping_add(dict[k - 1] as i64)),
                        Op::CountEq(x) => match dict.binary_search_by(|v| (*v as u64).cmp(&(x.wrapping_sub(d.min) as u64))) {
                            // not in the block: its codes are not read
                            Err(_) => Res(0, i64::MAX, i64::MIN),
                            Ok(c) => Self::groups(codes, d.bits, d.rows, |v| Res(v.iter().filter(|&&x| x as usize == c).count() as i128, i64::MAX, i64::MIN), |_| unreachable!()),
                        },
                        Op::Sum => {
                            let s = Self::groups(codes, d.bits, d.rows, |v| Res(v.iter().map(|&c| *dict.get_unchecked(c as usize) as u128).sum::<u128>() as i128, i64::MAX, i64::MIN), |_| unreachable!());
                            Res(s.0 + d.min as i128 * d.rows as i128, i64::MAX, i64::MIN)
                        }
                    })
                }
            }
        }
    }

    /// The op over every block on `threads` threads (blocks taken from a shared queue).
    pub fn run(&self, threads: usize, op: Op) -> Res {
        let next = AtomicUsize::new(0);
        std::thread::scope(|s| {
            let hs: Vec<_> = (0..threads)
                .map(|_| {
                    s.spawn(|| {
                        let mut r = EMPTY;
                        loop {
                            let i = next.fetch_add(1, Relaxed);
                            if i >= self.dir.len() {
                                break r;
                            }
                            r = r.add(self.block(i, op));
                        }
                    })
                })
                .collect();
            hs.into_iter().fold(EMPTY, |a, h| a.add(h.join().unwrap()))
        })
    }
}

impl Drop for Blocks {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        unsafe {
            libc::munmap(self.ptr as *mut libc::c_void, self.len);
        }
    }
}

/// Drops a file's pages from the page cache (Linux; elsewhere nothing).
fn uncache(path: &Path) {
    #[cfg(target_os = "linux")]
    if let Ok(f) = std::fs::File::open(path) {
        use std::os::fd::AsRawFd;
        unsafe {
            libc::fsync(f.as_raw_fd());
            libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = path;
}

fn uncache_dir(dir: &Path) {
    if dir.is_file() {
        return uncache(dir);
    }
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = e.path();
        if p.is_dir() { uncache_dir(&p) } else { uncache(&p) }
    }
}

fn dir_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir).into_iter().flatten().flatten().map(|e| if e.path().is_dir() { dir_bytes(&e.path()) } else { e.metadata().map_or(0, |m| m.len()) }).sum()
}

// ---- the Vortex side ------------------------------------------------------------------------

impl SqlEngine {
    /// `SELECT col FROM t`, every output partition read at once, the op applied to each batch.
    fn probe_scan(&self, col: &str, op: Op) -> Result<Res, String> {
        self.rt.block_on(async {
            let df = self.ctx.sql(&format!("SELECT \"{col}\" FROM t")).await.map_err(|e| e.to_string())?;
            let plan = df.create_physical_plan().await.map_err(|e| e.to_string())?;
            let streams = datafusion::physical_plan::execute_stream_partitioned(plan, self.ctx.task_ctx()).map_err(|e| e.to_string())?;
            let tasks: Vec<_> = streams
                .into_iter()
                .map(|mut s| {
                    tokio::spawn(async move {
                        let mut r = EMPTY;
                        while let Some(b) = s.next().await {
                            let b = b.map_err(|e| e.to_string())?;
                            r = r.add(arrow_op(b.column(0), op));
                        }
                        Ok::<Res, String>(r)
                    })
                })
                .collect();
            let mut r = EMPTY;
            for t in tasks {
                r = r.add(t.await.map_err(|e| e.to_string())??);
            }
            Ok(r)
        })
    }

    fn probe_column(&self, col: &str) -> Result<(DataType, Vec<i64>), String> {
        self.rt.block_on(async {
            let df = self.ctx.sql(&format!("SELECT \"{col}\" FROM t")).await.map_err(|e| e.to_string())?;
            let batches = df.collect().await.map_err(|e| e.to_string())?;
            let t = batches.first().map_or(DataType::Null, |b| b.column(0).data_type().clone());
            let mut v = Vec::new();
            for b in &batches {
                v.extend(to_i64(b.column(0)).ok_or(format!("{col}: type {t} not measured"))?);
            }
            Ok((t, v))
        })
    }

    fn probe_vortex_size(&self, col: &str, out: &Path) -> Result<u64, String> {
        let _ = std::fs::remove_dir_all(out);
        std::fs::create_dir_all(out).map_err(|e| e.to_string())?;
        self.rt.block_on(async {
            let df = self.ctx.sql(&format!("SELECT \"{col}\" FROM t")).await.map_err(|e| e.to_string())?;
            super::files::write_parts(df, out, 256 << 20, 0).await
        })?;
        Ok(dir_bytes(out))
    }
}

fn best(reps: usize, mut f: impl FnMut() -> Result<Res, String>) -> Result<(f64, Res), String> {
    let (mut lo, mut ans) = (f64::MAX, None);
    for _ in 0..reps {
        let t = Instant::now();
        let r = std::hint::black_box(f()?);
        lo = lo.min(t.elapsed().as_secs_f64() * 1e3);
        assert!(ans.is_none_or(|a| a == r), "probe: answers differ between repeats");
        ans = Some(r);
    }
    Ok((lo, ans.unwrap()))
}

fn timed(f: impl FnOnce() -> Result<Res, String>) -> Result<(f64, Res), String> {
    let t = Instant::now();
    let r = f()?;
    Ok((t.elapsed().as_secs_f64() * 1e3, r))
}

pub fn run(args: &[String]) -> Result<(), String> {
    const USAGE: &str = "usage: speedydb probe-storage <table dir> <out dir> --cols a,b [--threads 1,4,16] [--reps 5]";
    let (table, out) = match args {
        [t, o, ..] if !t.starts_with("--") && !o.starts_with("--") => (PathBuf::from(t), PathBuf::from(o)),
        _ => return Err(USAGE.into()),
    };
    let opt = |name: &str| args.windows(2).find(|w| w[0] == name).map(|w| w[1].clone());
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let threads: Vec<usize> = opt("--threads").map_or(vec![1, 4, cpus], |s| s.split(',').filter_map(|x| x.parse().ok()).collect());
    let reps: usize = opt("--reps").and_then(|s| s.parse().ok()).unwrap_or(5);
    std::fs::create_dir_all(&out).map_err(|e| e.to_string())?;

    // one engine per thread count: DataFusion reads with as many streams as target partitions
    let engines: Vec<(usize, SqlEngine)> = threads
        .iter()
        .map(|&t| {
            unsafe { std::env::set_var("DATAFUSION_EXECUTION_TARGET_PARTITIONS", t.to_string()) };
            let e = SqlEngine::new(None)?;
            e.register_files("t", &table)?;
            Ok((t, e))
        })
        .collect::<Result<_, String>>()?;
    let e0 = &engines[0].1;
    // columns come from the caller: engine code names no benchmark's columns
    let cols: Vec<String> = opt("--cols").ok_or("--cols a,b,... is required")?.split(',').map(str::to_string).collect();

    println!("column            type            op        threads | vortex first  best | blocks first  best | best x");
    let mut json = Vec::new();
    for col in &cols {
        let (t, v) = e0.probe_column(col)?;
        let bpath = out.join(format!("{col}.blk"));
        let (ours, kinds) = write_blocks(&v, &bpath).map_err(|e| e.to_string())?;
        let theirs = e0.probe_vortex_size(col, &out.join(format!("vx_{col}")))?;
        let k = v[v.len() / 2];
        drop(v);
        println!(
            "# {col} ({t}): blocks {:.1} MB, Vortex alone {:.1} MB ({:.2}x); blocks one value {}, bit-packed {}, runs {}, dictionary {}",
            ours as f64 / 1e6, theirs as f64 / 1e6, ours as f64 / theirs as f64, kinds[0], kinds[1], kinds[2], kinds[3]
        );
        for op in [Op::Sum, Op::CountEq(k), Op::MinMax] {
            for (th, e) in &engines {
                uncache_dir(&table);
                let (vf, va) = timed(|| e.probe_scan(col, op))?;
                let (vb, vb_ans) = best(reps, || e.probe_scan(col, op))?;
                uncache(&bpath);
                let (bf, ba) = timed(|| Blocks::open(&bpath).map_err(|e| e.to_string()).map(|b| b.run(*th, op)))?;
                let b = Blocks::open(&bpath).map_err(|e| e.to_string())?;
                let (bb, bb_ans) = best(reps, || Ok(b.run(*th, op)))?;
                if va != ba || va != vb_ans || va != bb_ans {
                    return Err(format!("{col} {op:?}: answers differ: vortex {va:?}, blocks {ba:?}"));
                }
                let opn = match op { Op::Sum => "sum", Op::CountEq(_) => "count=k", Op::MinMax => "min/max" };
                println!("{col:17} {:15} {opn:9} {th:7} | {vf:12.1} {vb:5.1} | {bf:12.1} {bb:5.1} | {:5.2}", t.to_string(), vb / bb);
                json.push(format!(
                    "{{\"column\":\"{col}\",\"type\":\"{t}\",\"op\":\"{opn}\",\"threads\":{th},\"vortex_first_ms\":{vf:.3},\"vortex_best_ms\":{vb:.3},\"blocks_first_ms\":{bf:.3},\"blocks_best_ms\":{bb:.3},\"blocks_bytes\":{ours},\"vortex_bytes\":{theirs}}}"
                ));
            }
        }
    }
    std::fs::write(out.join("probe.json"), format!("[\n{}\n]\n", json.join(",\n"))).map_err(|e| e.to_string())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_give_the_plain_answers() {
        let dir = std::env::temp_dir().join(format!("probe-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut x = 7u64;
        let mut rnd = || { x ^= x << 13; x ^= x >> 7; x ^= x << 17; x };
        let cases: Vec<Vec<i64>> = vec![
            vec![5],
            vec![-3; 70_000],
            (0..200_000).map(|i| (i % 200) as i64 - 50).collect(),
            (0..140_001).map(|_| (rnd() % 60_000) as i64).collect(),
            (0..70_000).map(|_| (rnd() >> 20) as i64).collect(),
            (0..70_000).map(|i| if i % 2 == 0 { i64::MIN } else { i64::MAX }).collect(),
            (0..66_000).map(|_| rnd() as i64).collect(),
            // runs
            (0..150_000).map(|i| (i / 777) as i64 * 1_000_003 - 7).collect(),
            // few distinct values spread wide: a dictionary
            (0..100_000).map(|i| [i64::MIN / 3, -5, 0, 17, 1 << 40, i64::MAX / 2][(i * 7919 % 6) as usize]).collect(),
        ];
        // every bit width, with a partial last group and a partial last block
        let mut cases = cases;
        for w in 1..=64u32 {
            let m = if w == 64 { u64::MAX } else { (1u64 << w) - 1 };
            cases.push((0..66_001).map(|i| if i == 0 { 1000 } else if i == 1 { 1000i64.wrapping_add(m as i64) } else { 1000i64.wrapping_add((rnd() & m) as i64) }).collect());
        }
        let mut seen = [0usize; 4];
        for (n, v) in cases.iter().enumerate() {
            let p = dir.join(format!("{n}.blk"));
            let (_, kinds) = write_blocks(v, &p).unwrap();
            (0..4).for_each(|k| seen[k] += kinds[k]);
            let b = Blocks::open(&p).unwrap();
            let plain = |op| run_op(v, 0, op);
            for th in [1, 3] {
                for op in [Op::Sum, Op::CountEq(v[v.len() / 2]), Op::CountEq(12345), Op::MinMax] {
                    assert_eq!(b.run(th, op), plain(op), "case {n} {op:?}");
                }
            }
            assert_eq!(plain(Op::Sum).0, v.iter().map(|&x| x as i128).sum::<i128>());
        }
        assert!(seen.iter().all(|&n| n > 0), "every encoding tested: {seen:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
