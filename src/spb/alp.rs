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
const F10: [f64; MAX_E + 1] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18];
const IF10: [f64; MAX_E + 1] = [1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18];
/// Integers past 2^52 have no exact neighbours as doubles: such values are exceptions.
const LIMIT: f64 = 4_503_599_627_370_496.0;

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
}
