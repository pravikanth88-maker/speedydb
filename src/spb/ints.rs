// Integer blocks of SPB (docs/PLAN_PHASE2_STORAGE.md, S2), from the S1 probe's round 2.
//
// A block holds up to 65,536 values as distances from its minimum, in the smallest of:
//   CONST  one value: no payload;
//   FOR    bit-packed at the exact width, in groups of 1,024 values laid out in lanes
//          (FastLanes' idea): 32 lanes of u32 words up to 32 bits, 16 lanes of u64 above.
//          Value r*LANES+l sits in lane l, so one shift and mask unpacks every lane at once
//          and the compiler vectorizes the loop;
//   RLE    runs, cascaded as BtrBlocks and Vortex do: run lengths (length-1) packed at their
//          exact width; run values packed at theirs, or as a sorted dictionary of them plus
//          packed codes when that is smaller (runs of dictionary codes);
//   DICT   the block's distinct values, sorted (1, 2, 4 or 8 bytes), and bit-packed codes;
//          only when it saves at least 10% against FOR.
// DICT payloads start with a 64-byte header: count u32, value bytes u8, code bits u8. RLE
// payloads with: runs u32, length bits u8, value mode u8 (0 packed, 1 dictionary), value bits
// u8, zero u8, dictionary size u32, dictionary value bytes u8. A packed list of n values is
// bit-packed in groups of 1,024 when n >= 1,024, else n values of 1, 2, 4 or 8 bytes (a short
// list would pay for a whole group).
// Payloads must sit at 64-byte aligned addresses (the file writer aligns them; `Aligned`
// holds one in memory).
//
// Values are i64 here; every integer-like Arrow type (8 to 64 bits, signed or not, dates,
// times, timestamps) maps to it bit for bit (u64 as its two's complement). NULL slots are
// written as the block's minimum (they never widen it); the validity bitmap is kept apart.

use std::mem::MaybeUninit;

pub const BLOCK_ROWS: usize = 65_536;
pub const CONST: u8 = 0;
pub const FOR: u8 = 1;
pub const RLE: u8 = 2;
pub const DICT: u8 = 3;
pub const GROUP: usize = 1024;

/// One encoded block.
#[derive(Clone, Debug)]
pub struct Encoded {
    pub enc: u8,
    pub bits: u8,
    pub min: i64,
    pub max: i64,
    pub payload: Vec<u8>,
}

/// A block as read from a file: its directory fields and its payload bytes.
#[derive(Clone, Copy, Debug)]
pub struct Block<'a> {
    pub enc: u8,
    pub bits: u8,
    pub min: i64,
    pub rows: usize,
    pub payload: &'a [u8],
}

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

/// One group of 1,024 values of `W` bits (W <= 32) from `W * 32` words, in their order.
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

/// One group of 1,024 values of `W` bits (32 < W <= 64) from `W * 16` words, in their order.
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

/// Bytes of a packed list of `n` values of `bits` bits (see the top).
fn list_bytes(n: usize, bits: usize) -> usize {
    if bits == 0 {
        0
    } else if n >= GROUP {
        n.div_ceil(GROUP) * bits * 128
    } else {
        n * byte_width(if bits >= 64 { u64::MAX } else { (1u64 << bits) - 1 })
    }
}

/// Appends the packed list of `v` (each below 2^bits), padded to 64 bytes.
fn put_list(v: &[u64], bits: usize, out: &mut Vec<u8>) {
    if bits > 0 && v.len() >= GROUP {
        pack(v, bits, out);
    } else if bits > 0 {
        let bw = byte_width(if bits >= 64 { u64::MAX } else { (1u64 << bits) - 1 });
        v.iter().for_each(|x| out.extend_from_slice(&x.to_le_bytes()[..bw]));
    }
    pad64(out);
}

/// The packed list of `n` values of `bits` bits at `p` (64-byte aligned, `list_bytes` long).
fn get_list(p: &[u8], n: usize, bits: usize) -> Vec<u64> {
    let mut out = vec![0u64; n];
    if bits == 0 {
        return out;
    }
    if n >= GROUP {
        let groups = n.div_ceil(GROUP);
        if bits <= 32 {
            // SAFETY: the caller checked length and alignment
            let words = unsafe { std::slice::from_raw_parts(p.as_ptr() as *const u32, groups * bits * 32) };
            let mut buf = [0u32; GROUP];
            for g in 0..groups {
                UN32[bits](&words[g * bits * 32..], &mut buf);
                let m = (n - g * GROUP).min(GROUP);
                out[g * GROUP..g * GROUP + m].iter_mut().zip(&buf[..m]).for_each(|(o, &x)| *o = x as u64);
            }
        } else {
            let words = unsafe { std::slice::from_raw_parts(p.as_ptr() as *const u64, groups * bits * 16) };
            let mut buf = [0u64; GROUP];
            for g in 0..groups {
                UN64[bits - 33](&words[g * bits * 16..], &mut buf);
                let m = (n - g * GROUP).min(GROUP);
                out[g * GROUP..g * GROUP + m].copy_from_slice(&buf[..m]);
            }
        }
    } else {
        let bw = byte_width(if bits >= 64 { u64::MAX } else { (1u64 << bits) - 1 });
        for (o, c) in out.iter_mut().zip(p.chunks_exact(bw)) {
            let mut b = [0u8; 8];
            b[..bw].copy_from_slice(c);
            *o = u64::from_le_bytes(b);
        }
    }
    out
}

/// Runs of `off`: (each run's length - 1, each run's value).
fn runs_of(off: &[u64]) -> (Vec<u64>, Vec<u64>) {
    let (mut lens, mut vals) = (Vec::new(), Vec::new());
    let mut start = 0;
    for i in 1..=off.len() {
        if i == off.len() || off[i] != off[start] {
            lens.push((i - start - 1) as u64);
            vals.push(off[start]);
            start = i;
        }
    }
    (lens, vals)
}

/// The RLE layout for these runs: (bytes, length bits, dictionary of values if used, value
/// bits).
fn rle_plan(lens: &[u64], vals: &[u64], w: usize) -> (usize, usize, Option<Vec<u64>>, usize) {
    let runs = lens.len();
    let lb = bits_for(*lens.iter().max().unwrap());
    let packed = list_bytes(runs, w);
    let mut d = vals.to_vec();
    d.sort_unstable();
    d.dedup();
    let cb = bits_for(d.len() as u64 - 1);
    let bw = byte_width(*d.last().unwrap());
    let dict = (d.len() * bw).next_multiple_of(64) + list_bytes(runs, cb).next_multiple_of(64);
    let base = 64 + list_bytes(runs, lb).next_multiple_of(64);
    if dict < packed.next_multiple_of(64) {
        (base + dict, lb, Some(d), cb)
    } else {
        (base + packed.next_multiple_of(64), lb, None, w)
    }
}

/// Encodes one block (1 to 65,536 values).
pub fn encode(c: &[i64]) -> Encoded {
    debug_assert!(!c.is_empty() && c.len() <= BLOCK_ROWS);
    let (min, max) = c.iter().fold((i64::MAX, i64::MIN), |(a, b), &x| (a.min(x), b.max(x)));
    if min == max {
        return Encoded { enc: CONST, bits: 0, min, max, payload: vec![] };
    }
    let off: Vec<u64> = c.iter().map(|&x| x.wrapping_sub(min) as u64).collect();
    let range = max.wrapping_sub(min) as u64;
    let (w, bw, groups) = (bits_for(range), byte_width(range), c.len().div_ceil(GROUP));
    let for_bytes = groups * w * 128;
    let (lens, vals) = runs_of(&off);
    // runs only pay with few of them: skip planning them otherwise
    let rle = (lens.len() * 4 < c.len()).then(|| rle_plan(&lens, &vals, w));
    let rle_bytes = rle.as_ref().map_or(usize::MAX, |r| r.0);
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
    // the smallest; a dictionary only when it saves 10% against FOR (decoding goes through it)
    let use_dict = dict_bytes * 10 <= for_bytes * 9 && dict_bytes < rle_bytes;
    if !use_dict && rle_bytes < for_bytes {
        let (_, lb, d, vb) = rle.unwrap();
        out.extend_from_slice(&(lens.len() as u32).to_le_bytes());
        out.extend_from_slice(&[lb as u8, d.is_some() as u8, vb as u8, 0]);
        let (k, dbw) = d.as_ref().map_or((0, 0), |d| (d.len(), byte_width(*d.last().unwrap())));
        out.extend_from_slice(&(k as u32).to_le_bytes());
        out.push(dbw as u8);
        pad64(&mut out);
        put_list(&lens, lb, &mut out);
        match &d {
            Some(d) => {
                d.iter().for_each(|x| out.extend_from_slice(&x.to_le_bytes()[..dbw]));
                pad64(&mut out);
                let codes: Vec<u64> = vals.iter().map(|x| d.binary_search(x).unwrap() as u64).collect();
                put_list(&codes, vb, &mut out);
            }
            None => put_list(&vals, vb, &mut out),
        }
        Encoded { enc: RLE, bits: 0, min, max, payload: out }
    } else if use_dict {
        header(&mut out, dict.len(), wc);
        dict.iter().for_each(|d| out.extend_from_slice(&d.to_le_bytes()[..bw]));
        pad64(&mut out);
        let codes: Vec<u64> = off.iter().map(|x| dict.binary_search(x).unwrap() as u64).collect();
        pack(&codes, wc, &mut out);
        Encoded { enc: DICT, bits: wc as u8, min, max, payload: out }
    } else {
        pack(&off, w, &mut out);
        Encoded { enc: FOR, bits: w as u8, min, max, payload: out }
    }
}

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
#[allow(unused_imports)]
pub(crate) use by_width;

impl Block<'_> {
    /// The header of a RLE or DICT payload: (count, value bytes, code bits).
    fn head(&self) -> (usize, usize, usize) {
        let h = &self.payload[..6];
        (u32::from_le_bytes(h[..4].try_into().unwrap()) as usize, h[4] as usize, h[5] as usize)
    }

    /// The header of a RLE payload, when its fields make sense.
    fn rle_head(&self) -> Option<RleHead> {
        let h = self.payload.get(..64)?;
        let runs = u32::from_le_bytes(h[..4].try_into().unwrap()) as usize;
        let (lb, dict, vb) = (h[4] as usize, h[5], h[6] as usize);
        let k = u32::from_le_bytes(h[8..12].try_into().unwrap()) as usize;
        let dbw = h[12] as usize;
        if !(1..=self.rows).contains(&runs) || lb > 16 || vb > 64 || dict > 1 {
            return None;
        }
        let lens_at = 64;
        let vals_at = lens_at + list_bytes(runs, lb).next_multiple_of(64);
        let (dict_at, need) = if dict == 1 {
            if !matches!(dbw, 1 | 2 | 4 | 8) || k == 0 || k > runs || vb > 32 || bits_for(k as u64 - 1) > vb {
                return None;
            }
            let codes_at = vals_at + (k * dbw).next_multiple_of(64);
            (Some((vals_at, k, dbw)), codes_at + list_bytes(runs, vb).next_multiple_of(64))
        } else {
            (None, vals_at + list_bytes(runs, vb).next_multiple_of(64))
        };
        let codes_at = dict_at.map_or(vals_at, |(at, k, dbw)| at + (k * dbw).next_multiple_of(64));
        Some(RleHead { runs, lb, vb, lens_at, codes_at, dict: dict_at, need })
    }

    /// Run lengths and run values (offsets from the minimum) of a valid RLE block.
    fn rle_runs(&self) -> Option<(Vec<u64>, Vec<u64>)> {
        let h = self.rle_head()?;
        let lens = get_list(&self.payload[h.lens_at..], h.runs, h.lb);
        let codes = get_list(&self.payload[h.codes_at..], h.runs, h.vb);
        let vals = match h.dict {
            None => codes,
            Some((at, k, dbw)) => {
                let d = get_list_raw(&self.payload[at..], k, dbw);
                codes.iter().map(|&c| d.get(c as usize).copied()).collect::<Option<Vec<u64>>>()?
            }
        };
        Some((lens, vals))
    }

    /// The payload bytes the block needs, or None when its fields do not make sense.
    pub fn need(&self) -> Option<usize> {
        let groups = self.rows.div_ceil(GROUP);
        let bits = self.bits as usize;
        let head = || -> Option<(usize, usize, usize)> { (self.payload.len() >= 64).then(|| self.head()) };
        match self.enc {
            CONST => Some(0),
            FOR if (1..=64).contains(&bits) => Some(groups * bits * 128),
            RLE => self.rle_head().map(|h| h.need),
            // codes as narrow as the writer makes them: decoding sizes its table by them
            DICT => head().filter(|h| matches!(h.1, 1 | 2 | 4 | 8) && h.0 >= 2 && h.2 == bits && (1..=32).contains(&bits) && bits == bits_for(h.0 as u64 - 1)).map(|(k, bw, wc)| 64 + (k * bw).next_multiple_of(64) + groups * wc * 128),
            _ => None,
        }
    }

    /// True when the payload is long enough, aligned, and RLE run lengths add up to `rows`.
    pub fn valid(&self) -> bool {
        if self.rows == 0 || self.rows > BLOCK_ROWS || self.payload.as_ptr() as usize % 64 != 0 {
            return false;
        }
        let Some(n) = self.need() else { return false };
        if self.payload.len() < n {
            return false;
        }
        if self.enc == RLE {
            // lengths add up to the rows, dictionary codes stay inside it
            return self.rle_runs().is_some_and(|(lens, _)| lens.iter().map(|&l| l as usize + 1).sum::<usize>() == self.rows);
        }
        true
    }

    /// Calls `f` with each group of 1,024 bit-packed values at `at` (`bits` <= 32 wide) in
    /// order, with the group's first row; the last group cut to the rows left.
    pub(crate) fn groups32(&self, at: usize, bits: usize, mut f: impl FnMut(usize, &[u32])) {
        let groups = self.rows.div_ceil(GROUP);
        // SAFETY: `valid` checked length and alignment (`at` is 0 or a multiple of 64)
        let words = unsafe { std::slice::from_raw_parts(self.payload[at..].as_ptr() as *const u32, groups * bits * 32) };
        let (un, mut buf) = (UN32[bits], [0u32; GROUP]);
        for g in 0..groups {
            un(&words[g * bits * 32..], &mut buf);
            f(g * GROUP, &buf[..(self.rows - g * GROUP).min(GROUP)]);
        }
    }

    /// `groups32` for 33 to 64 bits.
    pub(crate) fn groups64(&self, at: usize, bits: usize, mut f: impl FnMut(usize, &[u64])) {
        let groups = self.rows.div_ceil(GROUP);
        // SAFETY: as in groups32
        let words = unsafe { std::slice::from_raw_parts(self.payload[at..].as_ptr() as *const u64, groups * bits * 16) };
        let (un, mut buf) = (UN64[bits - 33], [0u64; GROUP]);
        for g in 0..groups {
            un(&words[g * bits * 16..], &mut buf);
            f(g * GROUP, &buf[..(self.rows - g * GROUP).min(GROUP)]);
        }
    }

    /// The sum of every row's distance from the block's minimum, from the encoding itself:
    /// nothing for CONST, each group of 1,024 summed as it is unpacked for FOR (no buffer of
    /// the block's values), runs times their lengths for RLE, codes counted then times their
    /// values for DICT. NULL slots hold the minimum, so they add nothing. The block must be
    /// `valid`.
    pub fn sum_offsets(&self) -> u128 {
        let bits = self.bits as usize;
        match self.enc {
            CONST => 0,
            FOR if bits <= 32 => {
                let mut s = 0u128;
                self.groups32(0, bits, |_, v| s += v.iter().map(|&x| x as u64).sum::<u64>() as u128);
                s
            }
            FOR if bits <= 53 => {
                let mut s = 0u128;
                self.groups64(0, bits, |_, v| s += v.iter().sum::<u64>() as u128);
                s
            }
            FOR => {
                let mut s = 0u128;
                self.groups64(0, bits, |_, v| s += v.iter().map(|&x| x as u128).sum::<u128>());
                s
            }
            RLE => {
                let (lens, vals) = self.rle_runs().expect("a valid block");
                lens.iter().zip(&vals).map(|(&l, &v)| (l as u128 + 1) * v as u128).sum()
            }
            _ => {
                let (k, bw, wc) = self.head();
                let at = 64 + (k * bw).next_multiple_of(64);
                let mut count = vec![0u32; k];
                self.groups32(at, wc, |_, v| {
                    for &c in v {
                        if let Some(n) = count.get_mut(c as usize) {
                            *n += 1;
                        }
                    }
                });
                get_list_raw(&self.payload[64..], k, bw).iter().zip(&count).map(|(&v, &n)| v as u128 * n as u128).sum()
            }
        }
    }

    /// False when no row holds any of `vs` (exact for CONST, RLE and DICT, from their lists of
    /// values; FOR answers true). A NULL slot holds the minimum, so it may answer true for it.
    /// The block must be `valid`.
    pub fn holds_any(&self, vs: &[i64]) -> bool {
        let min = self.min;
        // the values as offsets from the minimum, as the lists store them
        let offs: Vec<u64> = vs.iter().map(|v| v.wrapping_sub(min) as u64).collect();
        match self.enc {
            CONST => offs.contains(&0),
            RLE => {
                let Some(h) = self.rle_head() else { return true };
                match h.dict {
                    // read in place, no list built
                    Some((at, k, dbw)) => (0..k).any(|i| offs.contains(&raw_at(&self.payload[at..], i, dbw))),
                    None => get_list(&self.payload[h.codes_at..], h.runs, h.vb).iter().any(|v| offs.contains(v)),
                }
            }
            DICT => {
                // sorted distinct values, searched in place
                let (k, bw, _) = self.head();
                let d = &self.payload[64..];
                offs.iter().any(|&o| {
                    let (mut lo, mut hi) = (0, k);
                    while lo < hi {
                        let m = (lo + hi) / 2;
                        match raw_at(d, m, bw).cmp(&o) {
                            std::cmp::Ordering::Less => lo = m + 1,
                            std::cmp::Ordering::Greater => hi = m,
                            std::cmp::Ordering::Equal => return true,
                        }
                    }
                    false
                })
            }
            _ => true,
        }
    }

    /// How many rows' values pass `keep`, from the encoding: CONST and RLE per run, DICT per
    /// distinct value (codes counted), FOR per group of 1,024 as it is unpacked (no buffer of
    /// the block's values). NULL slots count as the minimum: callers use it on blocks without
    /// NULLs. The block must be `valid`.
    pub fn count_where(&self, keep: impl Fn(i64) -> bool) -> usize {
        let (bits, min) = (self.bits as usize, self.min);
        match self.enc {
            CONST => if keep(min) { self.rows } else { 0 },
            FOR if bits <= 32 => {
                let mut n = 0;
                self.groups32(0, bits, |_, v| n += v.iter().filter(|&&x| keep(min.wrapping_add(x as i64))).count());
                n
            }
            FOR => {
                let mut n = 0;
                self.groups64(0, bits, |_, v| n += v.iter().filter(|&&x| keep(min.wrapping_add(x as i64))).count());
                n
            }
            RLE => {
                let (lens, vals) = self.rle_runs().expect("a valid block");
                lens.iter().zip(&vals).filter(|(_, v)| keep(min.wrapping_add(**v as i64))).map(|(&l, _)| l as usize + 1).sum()
            }
            _ => {
                let (k, bw, wc) = self.head();
                let at = 64 + (k * bw).next_multiple_of(64);
                let pass: Vec<bool> = get_list_raw(&self.payload[64..], k, bw).iter().map(|&v| keep(min.wrapping_add(v as i64))).collect();
                let mut n = 0;
                self.groups32(at, wc, |_, v| n += v.iter().filter(|&&c| pass.get(c as usize).copied().unwrap_or(false)).count());
                n
            }
        }
    }

    /// The rows whose values pass `keep`, a bit each in 64-bit words, from the encoding: CONST
    /// once, RLE once per run, DICT once per distinct value (then a table lookup per code), FOR
    /// per group of 1,024 as it is unpacked (no buffer of the block's values). NULL slots hold
    /// the minimum: callers AND with the validity. The block must be `valid`.
    pub fn mask_where(&self, keep: impl Fn(i64) -> bool) -> Vec<u64> {
        let (bits, min, rows) = (self.bits as usize, self.min, self.rows);
        let mut w = vec![0u64; rows.div_ceil(64)];
        // bits of consecutive values from row `at` (a multiple of 64)
        fn put(w: &mut [u64], at: usize, pass: impl Iterator<Item = bool>) {
            let (mut i, mut word, mut b) = (at / 64, 0u64, 0);
            for p in pass {
                word |= (p as u64) << b;
                b += 1;
                if b == 64 {
                    w[i] = word;
                    i += 1;
                    word = 0;
                    b = 0;
                }
            }
            if b > 0 {
                w[i] = word;
            }
        }
        fn set_range(w: &mut [u64], from: usize, to: usize) {
            let mut r = from;
            while r < to {
                let (i, o) = (r / 64, r % 64);
                let n = (64 - o).min(to - r);
                w[i] |= if n == 64 { u64::MAX } else { ((1u64 << n) - 1) << o };
                r += n;
            }
        }
        match self.enc {
            CONST => {
                if keep(min) {
                    set_range(&mut w, 0, rows);
                }
            }
            FOR if bits <= 32 => self.groups32(0, bits, |at, v| put(&mut w, at, v.iter().map(|&x| keep(min.wrapping_add(x as i64))))),
            FOR => self.groups64(0, bits, |at, v| put(&mut w, at, v.iter().map(|&x| keep(min.wrapping_add(x as i64))))),
            RLE => {
                let (lens, vals) = self.rle_runs().expect("a valid block");
                let mut at = 0;
                for (&l, &v) in lens.iter().zip(&vals) {
                    let n = l as usize + 1;
                    if keep(min.wrapping_add(v as i64)) {
                        set_range(&mut w, at, at + n);
                    }
                    at += n;
                }
            }
            _ => {
                let (k, bw, wc) = self.head();
                let at = 64 + (k * bw).next_multiple_of(64);
                let pass: Vec<bool> = get_list_raw(&self.payload[64..], k, bw).iter().map(|&v| keep(min.wrapping_add(v as i64))).collect();
                if pass.iter().all(|&p| p) {
                    set_range(&mut w, 0, rows);
                } else if pass.iter().any(|&p| p) {
                    self.groups32(at, wc, |o, v| put(&mut w, o, v.iter().map(|&c| pass.get(c as usize).copied().unwrap_or(false))));
                }
            }
        }
        w
    }

    /// The values of rows `sel` (ascending) into `out` (one each), unpacking only the groups of
    /// 1,024 that hold them: a filter that kept few rows does not pay for decoding the block.
    /// The block must be `valid`.
    pub fn decode_rows<T: FromI64>(&self, sel: &[usize], out: &mut [T]) {
        let (min, bits) = (self.min, self.bits as usize);
        let out = &mut out[..sel.len()];
        // each run of selected rows in one group: (group, first index into sel, end)
        let mut each_group = |f: &mut dyn FnMut(usize, usize, usize)| {
            let mut s = 0;
            while s < sel.len() {
                let g = sel[s] / GROUP;
                let mut e = s + 1;
                while e < sel.len() && sel[e] / GROUP == g {
                    e += 1;
                }
                f(g, s, e);
                s = e;
            }
        };
        match self.enc {
            CONST => out.fill(T::from_i64(min)),
            FOR if bits <= 32 => {
                // SAFETY: as in groups32
                let words = unsafe { std::slice::from_raw_parts(self.payload.as_ptr() as *const u32, self.rows.div_ceil(GROUP) * bits * 32) };
                let (un, mut buf) = (UN32[bits], [0u32; GROUP]);
                each_group(&mut |g, s, e| {
                    un(&words[g * bits * 32..], &mut buf);
                    for k in s..e {
                        out[k] = T::from_i64(min.wrapping_add(buf[sel[k] % GROUP] as i64));
                    }
                });
            }
            FOR => {
                // SAFETY: as in groups64
                let words = unsafe { std::slice::from_raw_parts(self.payload.as_ptr() as *const u64, self.rows.div_ceil(GROUP) * bits * 16) };
                let (un, mut buf) = (UN64[bits - 33], [0u64; GROUP]);
                each_group(&mut |g, s, e| {
                    un(&words[g * bits * 16..], &mut buf);
                    for k in s..e {
                        out[k] = T::from_i64(min.wrapping_add(buf[sel[k] % GROUP] as i64));
                    }
                });
            }
            RLE => {
                let (lens, vals) = self.rle_runs().expect("a valid block");
                let (mut run, mut end) = (0, lens.first().map_or(0, |&l| l as usize + 1));
                for (k, &i) in sel.iter().enumerate() {
                    while i >= end && run + 1 < lens.len() {
                        run += 1;
                        end += lens[run] as usize + 1;
                    }
                    out[k] = T::from_i64(min.wrapping_add(vals[run] as i64));
                }
            }
            _ => {
                let (k, bw, wc) = self.head();
                let at = 64 + (k * bw).next_multiple_of(64);
                let d: Vec<T> = get_list_raw(&self.payload[64..], k, bw).iter().map(|&v| T::from_i64(min.wrapping_add(v as i64))).collect();
                // SAFETY: as in groups32
                let words = unsafe { std::slice::from_raw_parts(self.payload[at..].as_ptr() as *const u32, self.rows.div_ceil(GROUP) * wc * 32) };
                let (un, mut buf) = (UN32[wc], [0u32; GROUP]);
                each_group(&mut |g, s, e| {
                    un(&words[g * wc * 32..], &mut buf);
                    for j in s..e {
                        out[j] = d.get(buf[sel[j] % GROUP] as usize).copied().unwrap_or_default();
                    }
                });
            }
        }
    }

    /// Decodes the block into `out` (`rows` values), each value converted by `T::from_i64`.
    /// The block must be `valid`.
    pub fn decode<T: FromI64>(&self, out: &mut [T]) {
        // SAFETY: MaybeUninit<T> has T's layout, and only initialized values are written
        let out = unsafe { &mut *(&mut out[..self.rows] as *mut [T] as *mut [MaybeUninit<T>]) };
        self.decode_into(out);
    }

    /// The block's values in a new vector, without first filling it with zeros (a 64K-row
    /// block of i64 is 512 KB, as large as a core's L2 cache).
    pub fn decode_vec<T: FromI64>(&self) -> Vec<T> {
        let mut v = Vec::with_capacity(self.rows);
        self.decode_into(&mut v.spare_capacity_mut()[..self.rows]);
        // SAFETY: decode_into wrote all `rows` values (each encoding covers every row)
        unsafe { v.set_len(self.rows) };
        v
    }

    /// The block's values after those of `v`.
    pub fn decode_onto<T: FromI64>(&self, v: &mut Vec<T>) {
        v.reserve(self.rows);
        self.decode_into(&mut v.spare_capacity_mut()[..self.rows]);
        // SAFETY: as in `decode_vec`
        unsafe { v.set_len(v.len() + self.rows) };
    }

    fn decode_into<T: FromI64>(&self, out: &mut [MaybeUninit<T>]) {
        let min = self.min;
        let w = |x: i64| MaybeUninit::new(T::from_i64(x));
        match self.enc {
            CONST => out.fill(w(min)),
            FOR if self.bits <= 32 => self.groups32(0, self.bits as usize, |at, v| out[at..at + v.len()].iter_mut().zip(v).for_each(|(o, &x)| *o = w(min.wrapping_add(x as i64)))),
            FOR => self.groups64(0, self.bits as usize, |at, v| out[at..at + v.len()].iter_mut().zip(v).for_each(|(o, &x)| *o = w(min.wrapping_add(x as i64)))),
            RLE => {
                // valid() checked that the runs decode and add up to the rows
                let (lens, vals) = self.rle_runs().expect("a valid block");
                let mut at = 0;
                for (v, n) in vals.iter().zip(&lens) {
                    let n = *n as usize + 1;
                    out[at..at + n].fill(w(min.wrapping_add(*v as i64)));
                    at += n;
                }
            }
            _ => {
                let (k, bw, wc) = self.head();
                let at = 64 + (k * bw).next_multiple_of(64);
                let p = self.payload[64..].as_ptr();
                // SAFETY: as above
                unsafe {
                    by_width!(bw, p, k, |dict| {
                        // one slot for every code `wc` bits can hold: a damaged block's code past
                        // the dictionary reads the minimum, never outside the table
                        let mut d: Vec<MaybeUninit<T>> = dict.iter().map(|&v| w(min.wrapping_add(v as u64 as i64))).collect();
                        d.resize(1usize << wc, w(min));
                        self.groups32(at, wc, |o, v| out[o..o + v.len()].iter_mut().zip(v).for_each(|(o, &c)| *o = *d.get_unchecked(c as usize)));
                    })
                }
            }
        }
    }
}

struct RleHead {
    runs: usize,
    lb: usize,
    vb: usize,
    lens_at: usize,
    codes_at: usize,
    /// (offset, size, value bytes) of the dictionary of run values
    dict: Option<(usize, usize, usize)>,
    need: usize,
}

/// Value `i` of a list of `bw`-byte values.
#[inline]
fn raw_at(p: &[u8], i: usize, bw: usize) -> u64 {
    let mut b = [0u8; 8];
    b[..bw].copy_from_slice(&p[i * bw..i * bw + bw]);
    u64::from_le_bytes(b)
}

/// `n` values of `bw` bytes each.
fn get_list_raw(p: &[u8], n: usize, bw: usize) -> Vec<u64> {
    p.chunks_exact(bw)
        .take(n)
        .map(|c| {
            let mut b = [0u8; 8];
            b[..bw].copy_from_slice(c);
            u64::from_le_bytes(b)
        })
        .collect()
}

/// A value type a block decodes into: the low bits of the i64 (as `as` casts do).
pub trait FromI64: Copy + Default {
    fn from_i64(x: i64) -> Self;
}
macro_rules! from_i64 { ($($t:ty),*) => { $(impl FromI64 for $t { #[inline(always)] fn from_i64(x: i64) -> Self { x as $t } })* } }
from_i64!(i8, i16, i32, i64, u8, u16, u32, u64, i128);
impl FromI64 for datafusion::arrow::datatypes::i256 {
    #[inline(always)]
    fn from_i64(x: i64) -> Self {
        Self::from_i128(x as i128)
    }
}

/// A payload copied to a 64-byte aligned address (for tests and for blocks built in memory).
pub struct Aligned {
    buf: Vec<u64>,
    skip: usize,
    len: usize,
}
impl Aligned {
    pub fn new(b: &[u8]) -> Aligned {
        let mut buf = vec![0u64; b.len().div_ceil(8) + 8];
        let skip = (64 - buf.as_ptr() as usize % 64) % 64;
        // SAFETY: buf has room for `skip` bytes plus b
        unsafe { std::ptr::copy_nonoverlapping(b.as_ptr(), (buf.as_mut_ptr() as *mut u8).add(skip), b.len()) };
        Aligned { buf, skip, len: b.len() }
    }
    pub fn bytes(&self) -> &[u8] {
        // SAFETY: written in `new`
        unsafe { std::slice::from_raw_parts((self.buf.as_ptr() as *const u8).add(self.skip), self.len) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(v: &[i64]) -> u8 {
        let e = encode(v);
        let a = Aligned::new(&e.payload);
        let b = Block { enc: e.enc, bits: e.bits, min: e.min, rows: v.len(), payload: a.bytes() };
        assert!(b.valid(), "enc {} bits {}", e.enc, e.bits);
        assert_eq!((e.min, e.max), (*v.iter().min().unwrap(), *v.iter().max().unwrap()));
        let mut out = vec![0i64; v.len()];
        b.decode(&mut out);
        assert_eq!(out, v, "enc {} bits {}", e.enc, e.bits);
        let mut o16 = vec![0i16; v.len()];
        b.decode(&mut o16);
        assert!(o16.iter().zip(v).all(|(a, &b)| *a == b as i16));
        // sums, counts and membership from the encoding equal those of the values
        let offs: u128 = v.iter().map(|&x| x.wrapping_sub(e.min) as u64 as u128).sum();
        assert_eq!(b.sum_offsets(), offs, "sum, enc {}", e.enc);
        let mid = v[v.len() / 2];
        assert_eq!(b.count_where(|x| x < mid), v.iter().filter(|&&x| x < mid).count(), "count, enc {}", e.enc);
        assert_eq!(b.count_where(|x| x == mid), v.iter().filter(|&&x| x == mid).count());
        let sel: Vec<usize> = (0..v.len()).filter(|i| i % 7 == 3 || i % 1500 < 3).collect();
        let mut picked = vec![0i64; sel.len()];
        b.decode_rows(&sel, &mut picked);
        assert!(sel.iter().zip(&picked).all(|(&i, &x)| x == v[i]), "rows, enc {}", e.enc);
        let m = b.mask_where(|x| x < mid);
        assert!((0..v.len()).all(|i| (m[i / 64] >> (i % 64) & 1 == 1) == (v[i] < mid)), "mask, enc {}", e.enc);
        let m = b.mask_where(|x| x != mid);
        assert!((0..v.len()).all(|i| (m[i / 64] >> (i % 64) & 1 == 1) == (v[i] != mid)), "mask, enc {}", e.enc);
        for probe in [mid, e.min, e.max, mid.wrapping_add(1), mid.wrapping_sub(1), 123_456_789] {
            let has = v.contains(&probe);
            assert!(b.holds_any(&[probe]) || !has, "holds, enc {}", e.enc);
            if e.enc != FOR {
                assert_eq!(b.holds_any(&[probe]), has, "holds exactly, enc {}", e.enc);
            }
        }
        e.enc
    }

    #[test]
    fn every_encoding_and_width_decodes_in_order() {
        let mut x = 7u64;
        let mut rnd = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let mut seen = [0usize; 4];
        let cases: Vec<Vec<i64>> = vec![
            vec![5],
            vec![-3; 65_536],
            (0..65_536).map(|i| (i % 200) as i64 - 50).collect(),
            (0..40_001).map(|_| (rnd() % 60_000) as i64).collect(),
            (0..65_536).map(|i| if i % 2 == 0 { i64::MIN } else { i64::MAX }).collect(),
            (0..65_536).map(|i| (i / 777) as i64 * 1_000_003 - 7).collect(),
            (0..50_000).map(|i| [i64::MIN / 3, -5, 0, 17, 1 << 40, i64::MAX / 2][(i * 7919 % 6) as usize]).collect(),
            (0..3).map(|i| i as i64).collect(),
            // runs of a few wide values (a dictionary of run values), and long runs
            (0..65_536).map(|i| [1024i64, 1280, 1920, 2560, 1_000_000][(i / 37 * 7919 % 5) as usize]).collect(),
            (0..65_536).map(|i| (i / 3000) as i64 * 977).collect(),
            (0..65_536).map(|i| (i / 40) as i64).collect(),
        ];
        for v in &cases {
            seen[round_trip(v) as usize] += 1;
        }
        for w in 1..=64u32 {
            let m = if w == 64 { u64::MAX } else { (1u64 << w) - 1 };
            let v: Vec<i64> = (0..5_001).map(|i| if i == 0 { 1000 } else if i == 1 { 1000i64.wrapping_add(m as i64) } else { 1000i64.wrapping_add((rnd() & m) as i64) }).collect();
            seen[round_trip(&v) as usize] += 1;
        }
        assert!(seen.iter().all(|&n| n > 0), "every encoding tested: {seen:?}");
    }

    #[test]
    fn damaged_blocks_are_refused() {
        let v: Vec<i64> = (0..10_000).map(|i| (i / 100) as i64).collect();
        let e = encode(&v);
        assert_eq!(e.enc, RLE);
        let a = Aligned::new(&e.payload);
        let ok = Block { enc: e.enc, bits: e.bits, min: e.min, rows: v.len(), payload: a.bytes() };
        assert!(ok.valid());
        assert!(!Block { rows: v.len() + 1, ..ok }.valid(), "run lengths must add up");
        assert!(!Block { payload: &a.bytes()[..70], ..ok }.valid(), "short payload");
        assert!(!Block { enc: 9, ..ok }.valid());
        assert!(!Block { enc: FOR, bits: 65, ..ok }.valid());
    }
}
