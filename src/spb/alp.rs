// ALP, Adaptive Lossless floating-Point compression (Afroozeh, Kuffó, Boncz, SIGMOD 2024), the
// scheme DuckDB and Vortex use for doubles. A double that is a decimal at heart (a price, a
// reading) is the integer n = round(v * 10^e / 10^f), and v == n * 10^f / 10^e bit for bit; a
// block's integers are stored by `ints` (FOR, dictionary, runs, bit packing). Values that do not
// come back exactly (true doubles, -0.0, NaN, infinities) are kept apart as exceptions: their
// positions and raw bits. One (e, f) per block, chosen on a sample of it.
//
// Payload: a 64-byte head (e, f, the integers' encoding and bit width, exception count, the
// integers' base and payload length), the integers (64-byte aligned, as `ints` reads them),
// then the exceptions' positions (u32) and bits (u64), each run padded to 8 bytes.

use super::ints;

pub const HEAD: usize = 64;
const MAX_E: usize = 18;
const MAX_E32: usize = 10;
const F10: [f64; MAX_E + 1] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18];
const IF10: [f64; MAX_E + 1] = [1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18];
/// Integers past 2^52 have no exact neighbours as doubles: such values are exceptions.
const LIMIT: f64 = 4_503_599_627_370_496.0;
/// Integers past 2^23 have no exact neighbours as f32: such values are exceptions.
const LIMIT_F32: f64 = 8_388_608.0;

#[inline]
fn dec(n: i64, e: usize, f: usize) -> f64 {
    n as f64 * F10[f] * IF10[e]
}

/// `v` as the integer for (e, f), when it comes back exactly.
#[inline]
fn exact(v: f64, e: usize, f: usize) -> Option<i64> {
    let x = v * F10[e] * IF10[f];
    if !(x.abs() < LIMIT) {
        return None; // also NaN
    }
    let n = x.round() as i64;
    (dec(n, e, f).to_bits() == v.to_bits()).then_some(n)
}

/// The (e, f) that stores `sample` in the fewest bits, counting each exception as its position
/// and raw bits.
fn choose(sample: &[f64]) -> (usize, usize) {
    let mut best = (usize::MAX, 0, 0);
    for e in 0..=MAX_E {
        for f in 0..=e {
            let (mut exc, mut lo, mut hi) = (0usize, i64::MAX, i64::MIN);
            for &x in sample {
                match exact(x, e, f) {
                    Some(n) => {
                        lo = lo.min(n);
                        hi = hi.max(n);
                    }
                    None => exc += 1,
                }
            }
            let bits = if lo > hi { 64 } else { 64 - ((hi as i128 - lo as i128) as u64).leading_zeros() as usize };
            let cost = (sample.len() - exc) * bits + exc * 96;
            if cost < best.0 {
                best = (cost, e, f);
            }
        }
    }
    (best.1, best.2)
}

fn pad8(out: &mut Vec<u8>) {
    out.resize(out.len().next_multiple_of(8), 0);
}

type Ints = (Vec<i64>, Vec<u32>, Vec<u64>);

/// `v` as (e, f)'s integers, exception positions and bits; or, past one exception in eight
/// (raw is about as small then, and decodes faster), Err with the positions that failed so far.
fn with(v: &[f64], (e, f): (usize, usize)) -> Result<(usize, usize, Ints), Vec<u32>> {
    let mut n = Vec::with_capacity(v.len());
    let (mut pos, mut raw) = (Vec::new(), Vec::new());
    for (i, &x) in v.iter().enumerate() {
        match exact(x, e, f) {
            Some(k) => n.push(k),
            None => {
                pos.push(i as u32);
                raw.push(x.to_bits());
                n.push(i64::MIN);
                if pos.len() * 8 > v.len() {
                    return Err(pos);
                }
            }
        }
    }
    Ok((e, f, (n, pos, raw)))
}

/// `v` (a block, NULL slots as they are) as an ALP payload, or None when that would not save
/// a tenth of the raw bytes.
pub fn encode(v: &[f64]) -> Option<Vec<u8>> {
    if v.is_empty() {
        return None;
    }
    // scattered positions (a fixed stride can fall in step with a pattern in the data)
    let sample: Vec<f64> = (0..256u64.min(v.len() as u64)).map(|k| v[(k.wrapping_mul(0x9E37_79B1) % v.len() as u64) as usize]).collect();
    let (e, f, (mut n, pos, raw)) = match with(v, choose(&sample)) {
        Ok(r) => r,
        // too many exceptions: choose again, half of the sample from the values that failed
        Err(failed) => {
            let mut again: Vec<f64> = failed.iter().take(128).map(|&i| v[i as usize]).collect();
            again.extend(sample.iter().take(256 - again.len()));
            with(v, choose(&again)).ok()?
        }
    };
    // exceptions take a neighbour's integer, so they widen nothing
    let fill = *n.iter().find(|&&k| k != i64::MIN)?;
    for &p in &pos {
        n[p as usize] = fill;
    }
    let enc = ints::encode(&n);
    let mut out = vec![0u8; HEAD];
    out[0] = e as u8;
    out[1] = f as u8;
    out[2] = enc.enc;
    out[3] = enc.bits;
    out[4..8].copy_from_slice(&(pos.len() as u32).to_le_bytes());
    out[8..16].copy_from_slice(&enc.min.to_le_bytes());
    out[16..24].copy_from_slice(&(enc.payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&enc.payload);
    pad8(&mut out);
    pos.iter().for_each(|p| out.extend_from_slice(&p.to_le_bytes()));
    pad8(&mut out);
    raw.iter().for_each(|b| out.extend_from_slice(&b.to_le_bytes()));
    (out.len() * 10 < v.len() * 8 * 9).then_some(out)
}

/// The `rows` doubles of an ALP payload (`p` 64-byte aligned, as payloads are), or None when
/// it is damaged.
pub fn decode(p: &[u8], rows: usize) -> Option<Vec<f64>> {
    let mut v = Vec::new();
    decode_onto(p, rows, &mut v).then_some(v)
}

/// `decode`, after the values `to` holds; false when the payload is damaged (`to` is then of no use).
pub fn decode_onto(p: &[u8], rows: usize, to: &mut Vec<f64>) -> bool {
    let from = to.len();
    put(p, rows, to).is_some() && to.len() == from + rows
}

fn put(p: &[u8], rows: usize, to: &mut Vec<f64>) -> Option<()> {
    if p.len() < HEAD {
        return None;
    }
    let (e, f) = (p[0] as usize, p[1] as usize);
    let nexc = u32::from_le_bytes(p[4..8].try_into().unwrap()) as usize;
    let min = i64::from_le_bytes(p[8..16].try_into().unwrap());
    let len = usize::try_from(u64::from_le_bytes(p[16..24].try_into().unwrap())).ok()?;
    if e > MAX_E || f > e || nexc > rows {
        return None;
    }
    let ints_end = HEAD.checked_add(len)?;
    let pos_at = ints_end.next_multiple_of(8);
    let raw_at = pos_at.checked_add(nexc * 4)?.next_multiple_of(8);
    if p.len() < raw_at.checked_add(nexc * 8)? {
        return None;
    }
    let b = ints::Block { enc: p[2], bits: p[3], min, rows, payload: &p[HEAD..ints_end] };
    if !b.valid() {
        return None;
    }
    let from = to.len();
    to.reserve(rows);
    if b.enc == ints::FOR && b.bits <= 32 {
        // 1,024 integers at a time, so they stay in the cache
        b.groups32(0, b.bits as usize, |_, v| to.extend(v.iter().map(|&x| dec(min.wrapping_add(x as i64), e, f))));
    } else {
        to.extend(b.decode_vec::<i64>().into_iter().map(|n| dec(n, e, f)));
    }
    let out = to.get_mut(from..)?;
    for k in 0..nexc {
        let at = u32::from_le_bytes(p[pos_at + 4 * k..pos_at + 4 * k + 4].try_into().unwrap()) as usize;
        let bits = u64::from_le_bytes(p[raw_at + 8 * k..raw_at + 8 * k + 8].try_into().unwrap());
        *out.get_mut(at)? = f64::from_bits(bits);
    }
    Some(())
}

// ---- Float32 ALP (same 64-byte head and `ints` encoding, 32-bit raw exceptions) --------------

#[inline]
fn dec_f32(n: i64, e: usize, f: usize) -> f32 {
    ((n as f64) * F10[f] * IF10[e]) as f32
}

#[inline]
fn exact_f32(v: f32, e: usize, f: usize) -> Option<i64> {
    let x = (v as f64) * F10[e] * IF10[f];
    if !(x.abs() < LIMIT_F32) {
        return None;
    }
    let n = x.round() as i64;
    (dec_f32(n, e, f).to_bits() == v.to_bits()).then_some(n)
}

fn choose_f32(sample: &[f32]) -> (usize, usize) {
    let mut best = (usize::MAX, 0, 0);
    for e in 0..=MAX_E32 {
        for f in 0..=e {
            let (mut exc, mut lo, mut hi) = (0usize, i64::MAX, i64::MIN);
            for &x in sample {
                match exact_f32(x, e, f) {
                    Some(n) => {
                        lo = lo.min(n);
                        hi = hi.max(n);
                    }
                    None => exc += 1,
                }
            }
            let bits = if lo > hi { 32 } else { 64 - ((hi as i128 - lo as i128) as u64).leading_zeros() as usize };
            // Exception costs position (u32) + raw bits (u32) = 64 bits.
            let cost = (sample.len() - exc) * bits + exc * 64;
            if cost < best.0 {
                best = (cost, e, f);
            }
        }
    }
    (best.1, best.2)
}

type Ints32 = (Vec<i64>, Vec<u32>, Vec<u32>);

fn with_f32(v: &[f32], (e, f): (usize, usize)) -> Result<(usize, usize, Ints32), Vec<u32>> {
    let mut n = Vec::with_capacity(v.len());
    let (mut pos, mut raw) = (Vec::new(), Vec::new());
    for (i, &x) in v.iter().enumerate() {
        match exact_f32(x, e, f) {
            Some(k) => n.push(k),
            None => {
                pos.push(i as u32);
                raw.push(x.to_bits());
                n.push(i64::MIN);
                if pos.len() * 8 > v.len() {
                    return Err(pos);
                }
            }
        }
    }
    Ok((e, f, (n, pos, raw)))
}

/// `v` (an f32 block, NULL slots as they are) as an ALP payload, or None when that would not
/// save a tenth of the raw 4-byte representation.
pub fn encode_f32(v: &[f32]) -> Option<Vec<u8>> {
    if v.is_empty() {
        return None;
    }
    let sample: Vec<f32> = (0..256u64.min(v.len() as u64)).map(|k| v[(k.wrapping_mul(0x9E37_79B1) % v.len() as u64) as usize]).collect();
    let (e, f, (mut n, pos, raw)) = match with_f32(v, choose_f32(&sample)) {
        Ok(r) => r,
        Err(failed) => {
            let mut again: Vec<f32> = failed.iter().take(128).map(|&i| v[i as usize]).collect();
            again.extend(sample.iter().take(256 - again.len()));
            with_f32(v, choose_f32(&again)).ok()?
        }
    };
    let fill = *n.iter().find(|&&k| k != i64::MIN)?;
    for &p in &pos {
        n[p as usize] = fill;
    }
    let enc = ints::encode(&n);
    let mut out = vec![0u8; HEAD];
    out[0] = e as u8;
    out[1] = f as u8;
    out[2] = enc.enc;
    out[3] = enc.bits;
    out[4..8].copy_from_slice(&(pos.len() as u32).to_le_bytes());
    out[8..16].copy_from_slice(&enc.min.to_le_bytes());
    out[16..24].copy_from_slice(&(enc.payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&enc.payload);
    pad8(&mut out);
    pos.iter().for_each(|p| out.extend_from_slice(&p.to_le_bytes()));
    pad8(&mut out);
    raw.iter().for_each(|b| out.extend_from_slice(&b.to_le_bytes()));
    (out.len() * 10 < v.len() * 4 * 9).then_some(out)
}

/// The `rows` f32 values of an ALP payload (`p` 64-byte aligned), or None when damaged.
pub fn decode_f32(p: &[u8], rows: usize) -> Option<Vec<f32>> {
    let mut v = Vec::new();
    let from = v.len();
    put_f32(p, rows, &mut v)?;
    (v.len() == from + rows).then_some(v)
}

fn put_f32(p: &[u8], rows: usize, to: &mut Vec<f32>) -> Option<()> {
    if p.len() < HEAD {
        return None;
    }
    let (e, f) = (p[0] as usize, p[1] as usize);
    let nexc = u32::from_le_bytes(p[4..8].try_into().unwrap()) as usize;
    let min = i64::from_le_bytes(p[8..16].try_into().unwrap());
    let len = usize::try_from(u64::from_le_bytes(p[16..24].try_into().unwrap())).ok()?;
    if e > MAX_E32 || f > e || nexc > rows {
        return None;
    }
    let ints_end = HEAD.checked_add(len)?;
    let pos_at = ints_end.next_multiple_of(8);
    let raw_at = pos_at.checked_add(nexc * 4)?.next_multiple_of(8);
    if p.len() < raw_at.checked_add(nexc * 4)? {
        return None;
    }
    let b = ints::Block { enc: p[2], bits: p[3], min, rows, payload: &p[HEAD..ints_end] };
    if !b.valid() {
        return None;
    }
    let from = to.len();
    to.reserve(rows);
    if b.enc == ints::FOR && b.bits <= 32 {
        b.groups32(0, b.bits as usize, |_, v| to.extend(v.iter().map(|&x| dec_f32(min.wrapping_add(x as i64), e, f))));
    } else {
        to.extend(b.decode_vec::<i64>().into_iter().map(|n| dec_f32(n, e, f)));
    }
    let out = to.get_mut(from..)?;
    for k in 0..nexc {
        let at = u32::from_le_bytes(p[pos_at + 4 * k..pos_at + 4 * k + 4].try_into().unwrap()) as usize;
        let bits = u32::from_le_bytes(p[raw_at + 4 * k..raw_at + 4 * k + 4].try_into().unwrap());
        *out.get_mut(at)? = f32::from_bits(bits);
    }
    Some(())
}

// ---------------------------------------------------------------------------
// ClickHouse-style Gorilla/byte-shuffle + ZSTD fallback for non-decimal floats
// (e.g., adjusted stock prices, log returns, scientific measurements where ALP
// exceeds MAX_E decimal places).
//
// Payload header (8 bytes):
//   [0] width in bytes (4 = f32, 8 = f64)
//   [1] mode: 0 = byte-shuffled raw + ZSTD, 1 = XOR-delta + byte-shuffled + ZSTD
//   [2..8] reserved zeros
// Followed by ZSTD-compressed stream of exactly `rows * width` bytes.
// ---------------------------------------------------------------------------

const FLOAT_ZSTD_HEAD: usize = 8;

fn encode_float_zstd_raw(raw: &[u8], w: usize) -> Option<Vec<u8>> {
    let n = raw.len() / w;
    if raw.len() < 4096 || raw.len() % w != 0 {
        return None;
    }
    // Mode 0: byte-plane shuffle (groups exponents, high mantissa, low mantissa)
    let mut shuf0 = vec![0u8; raw.len()];
    for i in 0..n {
        let base = i * w;
        for b in 0..w {
            shuf0[b * n + i] = raw[base + b];
        }
    }
    // Mode 1: XOR delta + byte-plane shuffle (ClickHouse Gorilla/Chimp-style for time series)
    let mut shuf1 = vec![0u8; raw.len()];
    let mut prev = [0u8; 8];
    for i in 0..n {
        let base = i * w;
        for b in 0..w {
            let cur = raw[base + b];
            shuf1[b * n + i] = cur ^ prev[b];
            prev[b] = cur;
        }
    }
    let z0 = zstd::bulk::compress(&shuf0, 3).ok();
    let z1 = zstd::bulk::compress(&shuf1, 3).ok();
    let (mode, z) = match (z0, z1) {
        (Some(a), Some(b)) => if b.len() < a.len() { (1u8, b) } else { (0u8, a) },
        (Some(a), None) => (0u8, a),
        (None, Some(b)) => (1u8, b),
        (None, None) => return None,
    };
    let total = FLOAT_ZSTD_HEAD + z.len();
    // Keep only when at least 15% smaller than raw IEEE floats.
    if total * 100 >= raw.len() * 85 {
        return None;
    }
    let mut out = Vec::with_capacity(total);
    out.push(w as u8);
    out.push(mode);
    out.extend_from_slice(&[0u8; FLOAT_ZSTD_HEAD - 2]);
    out.extend_from_slice(&z);
    Some(out)
}

fn decode_float_zstd_raw(p: &[u8], rows: usize, w: usize) -> Option<Vec<u8>> {
    if p.len() < FLOAT_ZSTD_HEAD || p[0] as usize != w || p[1] > 1 {
        return None;
    }
    let mode = p[1];
    let expected = rows.checked_mul(w)?;
    let shuf = zstd::bulk::decompress(&p[FLOAT_ZSTD_HEAD..], expected).ok()?;
    if shuf.len() != expected {
        return None;
    }
    let mut raw = vec![0u8; expected];
    if mode == 0 {
        for i in 0..rows {
            let base = i * w;
            for b in 0..w {
                raw[base + b] = shuf[b * rows + i];
            }
        }
    } else {
        let mut prev = [0u8; 8];
        for i in 0..rows {
            let base = i * w;
            for b in 0..w {
                let cur = shuf[b * rows + i] ^ prev[b];
                raw[base + b] = cur;
                prev[b] = cur;
            }
        }
    }
    Some(raw)
}

pub fn encode_f64_zstd(v: &[f64]) -> Option<Vec<u8>> {
    let mut raw = Vec::with_capacity(v.len() * 8);
    for &x in v {
        raw.extend_from_slice(&x.to_le_bytes());
    }
    encode_float_zstd_raw(&raw, 8)
}

pub fn decode_f64_zstd(p: &[u8], rows: usize) -> Option<Vec<f64>> {
    let mut out = Vec::with_capacity(rows);
    decode_f64_zstd_onto(p, rows, &mut out).then_some(out)
}

pub fn decode_f64_zstd_onto(p: &[u8], rows: usize, to: &mut Vec<f64>) -> bool {
    let Some(raw) = decode_float_zstd_raw(p, rows, 8) else { return false };
    to.extend(raw.chunks_exact(8).map(|c| f64::from_le_bytes(c.try_into().unwrap())));
    true
}

pub fn encode_f32_zstd(v: &[f32]) -> Option<Vec<u8>> {
    let mut raw = Vec::with_capacity(v.len() * 4);
    for &x in v {
        raw.extend_from_slice(&x.to_le_bytes());
    }
    encode_float_zstd_raw(&raw, 4)
}

pub fn decode_f32_zstd(p: &[u8], rows: usize) -> Option<Vec<f32>> {
    let raw = decode_float_zstd_raw(p, rows, 4)?;
    Some(raw.chunks_exact(4).map(|c| f32::from_le_bytes(c.try_into().unwrap())).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A payload as a file holds it: 64-byte aligned.
    fn aligned(p: &[u8]) -> (Vec<u8>, usize) {
        let mut v = vec![0u8; p.len() + 64];
        let at = v.as_ptr().align_offset(64);
        v[at..at + p.len()].copy_from_slice(p);
        (v, at)
    }

    fn round_trip(v: &[f64]) -> Option<usize> {
        let p = encode(v)?;
        let (buf, at) = aligned(&p);
        let back = decode(&buf[at..at + p.len()], v.len()).expect("decodes");
        assert_eq!(back.len(), v.len());
        for (i, (a, b)) in v.iter().zip(&back).enumerate() {
            assert_eq!(a.to_bits(), b.to_bits(), "value {i}: {a} came back as {b}");
        }
        Some(p.len())
    }

    #[test]
    fn decimals_round_trip_bit_for_bit_and_shrink() {
        // prices in quarters, two-decimal readings, integers stored as doubles
        let prices: Vec<f64> = (0..65_536).map(|i| 100.0 + ((i * 7) % 4000) as f64 * 0.25).collect();
        let n = round_trip(&prices).expect("prices compress");
        assert!(n * 4 < prices.len() * 8, "prices: {n} bytes");
        // as parsed from text: the double nearest each two-decimal value (one rounding)
        let readings: Vec<f64> = (0..65_536).map(|i| (((i * 37) % 100_000) as i64 - 30_000) as f64 / 100.0).collect();
        assert!(round_trip(&readings).is_some());
        let parsed: Vec<f64> = (0..65_536).map(|i| format!("{}.{:03}", i % 977, (i * 13) % 1000).parse().unwrap()).collect();
        assert!(round_trip(&parsed).is_some());
        let whole: Vec<f64> = (0..10_000).map(|i| (i * 1_000) as f64).collect();
        assert!(round_trip(&whole).is_some());
    }

    /// Values with a second rounding in them (`x / 100 - 300`) are not the nearest double to a
    /// short decimal: they must still come back exactly, ALP or raw.
    #[test]
    fn computed_values_come_back_exactly() {
        let v: Vec<f64> = (0..65_536).map(|i| ((i * 37) % 100_000) as f64 / 100.0 - 300.0).collect();
        let _ = round_trip(&v);
    }

    #[test]
    fn exceptions_come_back_exactly() {
        let mut v: Vec<f64> = (0..65_536).map(|i| (i % 1000) as f64 * 0.01).collect();
        for (k, x) in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.0, std::f64::consts::PI, 1e300, f64::MIN_POSITIVE, 9.007_199_254_740_993e15].into_iter().enumerate() {
            v[k * 997] = x;
        }
        assert!(round_trip(&v).is_some());
        // a short block, every value an exception but one
        let mut w = vec![std::f64::consts::E; 3];
        w.push(1.5);
        let _ = round_trip(&w);
    }

    #[test]
    fn true_doubles_stay_raw() {
        let mut x = 0.123_456_789_f64;
        let v: Vec<f64> = (0..65_536)
            .map(|_| {
                x = (x * 3.999_999 * (1.0 - x)).abs();
                x
            })
            .collect();
        assert!(encode(&v).is_none());
        assert!(encode(&[f64::NAN; 100]).is_none());
    }

    #[test]
    fn damaged_payloads_are_refused() {
        let v: Vec<f64> = (0..5000).map(|i| i as f64 * 0.5).collect();
        let p = encode(&v).unwrap();
        let (buf, at) = aligned(&p);
        let good = &buf[at..at + p.len()];
        assert!(decode(&good[..HEAD - 1], v.len()).is_none());
        let mut bad = good.to_vec();
        bad[0] = 40; // e out of range
        let (b2, at2) = aligned(&bad);
        assert!(decode(&b2[at2..at2 + bad.len()], v.len()).is_none());
        let mut bad = good.to_vec();
        bad[4..8].copy_from_slice(&(v.len() as u32 + 1).to_le_bytes());
        let (b3, at3) = aligned(&bad);
        assert!(decode(&b3[at3..at3 + bad.len()], v.len()).is_none());
    }

    fn round_trip_f32(v: &[f32]) -> Option<usize> {
        let p = encode_f32(v)?;
        let (buf, at) = aligned(&p);
        let back = decode_f32(&buf[at..at + p.len()], v.len()).expect("decodes f32");
        assert_eq!(back.len(), v.len());
        for (i, (a, b)) in v.iter().zip(&back).enumerate() {
            assert_eq!(a.to_bits(), b.to_bits(), "f32 value {i}: {a} came back as {b}");
        }
        Some(p.len())
    }

    #[test]
    fn f32_decimals_exceptions_and_damage() {
        // decimal percentages like nass_data.cv_pct (single-rounded decimal, as parsed from text)
        let pcts: Vec<f32> = (0..65_536).map(|i| (((i * 17) % 10_000) as f32) / 10.0).collect();
        let n = round_trip_f32(&pcts).expect("f32 pcts compress");
        assert!(n * 2 < pcts.len() * 4, "f32 pcts: {n} bytes vs {} raw", pcts.len() * 4);
        // double-rounded (`* 0.1_f32`) must still come back bit-exact (ALP or raw)
        let mul: Vec<f32> = (0..65_536).map(|i| (((i * 17) % 10_000) as f32) * 0.1).collect();
        let _ = round_trip_f32(&mul);
        let parsed: Vec<f32> = (0..65_536).map(|i| format!("{}.{:02}", i % 977, (i * 13) % 100).parse().unwrap()).collect();
        assert!(round_trip_f32(&parsed).is_some());
        let mut exc = parsed.clone();
        for (k, x) in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, -0.0, std::f32::consts::PI, 1e30, f32::MIN_POSITIVE, 16_777_217.0].into_iter().enumerate() {
            exc[k * 997] = x;
        }
        assert!(round_trip_f32(&exc).is_some());
        // true random f32 stays raw
        let mut x = 0.123_456_f32;
        let rnd: Vec<f32> = (0..65_536).map(|_| { x = (x * 3.999_9 * (1.0 - x)).abs(); x }).collect();
        assert!(encode_f32(&rnd).is_none());
        // damaged payload refused
        let p = encode_f32(&pcts).unwrap();
        let (buf, at) = aligned(&p);
        let good = &buf[at..at + p.len()];
        let mut bad = good.to_vec();
        bad[0] = 20; // e > MAX_E32
        let (b2, at2) = aligned(&bad);
        assert!(decode_f32(&b2[at2..at2 + bad.len()], pcts.len()).is_none());
        let mut bad = good.to_vec();
        bad[4..8].copy_from_slice(&(pcts.len() as u32 + 1).to_le_bytes());
        let (b3, at3) = aligned(&bad);
        assert!(decode_f32(&b3[at3..at3 + bad.len()], pcts.len()).is_none());
    }

    #[test]
    fn zstd_float_roundtrip_xor_shuffle_and_damage() {
        // Simulated adjusted stock prices (non-decimal IEEE doubles where ALP fails)
        let mut p = 123.456_789_012_34_f64;
        let prices: Vec<f64> = (0..65_536)
            .map(|i| {
                p *= 1.0 + (((i * 37) % 21) as f64 - 10.0) * 0.000_01;
                p
            })
            .collect();
        assert!(encode(&prices).is_none(), "ALP should skip high-precision adjusted prices");
        let z = encode_f64_zstd(&prices).expect("XOR/byte-shuffle + ZSTD compresses adjusted prices");
        assert!(z.len() * 100 < prices.len() * 8 * 85, "zstd={}", z.len());
        let back = decode_f64_zstd(&z, prices.len()).expect("decodes");
        for (a, b) in prices.iter().zip(&back) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
        // f32 smooth series
        let f32s: Vec<f32> = prices.iter().map(|&x| x as f32).collect();
        if let Some(zf) = encode_f32_zstd(&f32s) {
            let backf = decode_f32_zstd(&zf, f32s.len()).expect("decodes f32");
            for (a, b) in f32s.iter().zip(&backf) {
                assert_eq!(a.to_bits(), b.to_bits());
            }
        }
        // damaged payload refused
        assert!(decode_f64_zstd(&z[..4], prices.len()).is_none());
        let mut bad = z.clone();
        bad[0] = 4; // wrong width
        assert!(decode_f64_zstd(&bad, prices.len()).is_none());
    }
}
