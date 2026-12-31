// SpeedyDB Phase 3 — Lossless Per-Granule Columnar Encodings
// Zero lossy quantization: every codec guarantees exact bit-for-bit round-trip
// (`f32::to_bits()` preserved, including NaN payloads, ±inf, -0.0, and subnormals).
//
// Codecs implemented:
//   1. Frame-of-Reference (FOR) + tight bit-packing (u32)
//   2. Delta + FOR + bit-packing (sorted u32 timestamps)
//   3. Run-Length Encoding (RLE) (repeated u32 values)
//   4. ALP (Adaptive Lossless Floating-Point) with bit-exact exception patching (f32)

pub mod v2;
pub mod v4;

#[cfg(test)]
pub fn bit_width(max_val: u32) -> u8 {
    (32 - max_val.leading_zeros()) as u8
}

#[cfg(test)]
/// Tight little-endian bit-packer for `u32` values using `width` bits each (0..=32).
pub fn pack_u32(values: &[u32], width: u8) -> Vec<u8> {
    if values.is_empty() || width == 0 {
        return Vec::new();
    }
    let total_bits = values.len() * width as usize;
    let mut out = vec![0u8; total_bits.div_ceil(8)];
    let mut bit_pos = 0usize;
    let mask = if width == 32 { u64::MAX } else { (1u64 << width) - 1 };

    for &v in values {
        let mut val = (v as u64) & mask;
        let mut rem = width as usize;
        while rem > 0 {
            let byte_idx = bit_pos / 8;
            let bit_off = bit_pos % 8;
            let take = rem.min(8 - bit_off);
            let chunk_mask = (1u64 << take) - 1;
            out[byte_idx] |= ((val & chunk_mask) as u8) << bit_off;
            val >>= take;
            bit_pos += take;
            rem -= take;
        }
    }
    out
}

pub fn unpack_u32(bytes: &[u8], count: usize, width: u8) -> Vec<u32> {
    if count == 0 || width == 0 {
        return vec![0u32; count];
    }
    let mut out = Vec::with_capacity(count);
    let mut bit_pos = 0usize;
    for _ in 0..count {
        let mut val = 0u64;
        let mut written = 0usize;
        let mut rem = width as usize;
        while rem > 0 {
            let byte_idx = bit_pos / 8;
            let bit_off = bit_pos % 8;
            let take = rem.min(8 - bit_off);
            let chunk_mask = ((1u16 << take) - 1) as u8;
            let chunk = (bytes[byte_idx] >> bit_off) & chunk_mask;
            val |= (chunk as u64) << written;
            written += take;
            bit_pos += take;
            rem -= take;
        }
        out.push(val as u32);
    }
    out
}

// ---------------------------------------------------------------------------
// 1. FOR + Bit-Pack (u32)
// ---------------------------------------------------------------------------
#[derive(Clone, Debug)]
pub struct ForBlock {
    pub base: u32,
    pub width: u8,
    pub count: usize,
    pub data: Vec<u8>,
}

#[cfg(test)]
pub fn encode_for(values: &[u32]) -> ForBlock {
    if values.is_empty() {
        return ForBlock { base: 0, width: 0, count: 0, data: Vec::new() };
    }
    let min_v = *values.iter().min().unwrap();
    let max_d = values.iter().map(|&v| v - min_v).max().unwrap();
    let width = bit_width(max_d);
    let deltas: Vec<u32> = values.iter().map(|&v| v - min_v).collect();
    ForBlock {
        base: min_v,
        width,
        count: values.len(),
        data: pack_u32(&deltas, width),
    }
}

pub fn decode_for(b: &ForBlock) -> Vec<u32> {
    unpack_u32(&b.data, b.count, b.width)
        .into_iter()
        .map(|d| b.base.wrapping_add(d))
        .collect()
}

// ---------------------------------------------------------------------------
// 2. Delta + FOR + Bit-Pack (monotonically sorted u32 timestamps)
// ---------------------------------------------------------------------------
#[derive(Clone, Debug)]
pub struct DeltaBlock {
    pub first: u32,
    pub deltas: ForBlock,
}

#[cfg(test)]
pub fn encode_delta(values: &[u32]) -> DeltaBlock {
    if values.is_empty() {
        return DeltaBlock { first: 0, deltas: encode_for(&[]) };
    }
    let first = values[0];
    let mut d = Vec::with_capacity(values.len().saturating_sub(1));
    for w in values.windows(2) {
        d.push(w[1].wrapping_sub(w[0]));
    }
    DeltaBlock { first, deltas: encode_for(&d) }
}

pub fn decode_delta(b: &DeltaBlock) -> Vec<u32> {
    if b.deltas.count == 0 {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(b.deltas.count + 1);
    let mut cur = b.first;
    out.push(cur);
    for d in decode_for(&b.deltas) {
        cur = cur.wrapping_add(d);
        out.push(cur);
    }
    out
}

// ---------------------------------------------------------------------------
// 3. Run-Length Encoding (RLE) (u32)
// ---------------------------------------------------------------------------
#[derive(Clone, Debug)]
pub struct RleBlock {
    pub values: Vec<u32>,
    pub lengths: Vec<u32>,
}

#[cfg(test)]
pub fn encode_rle(values: &[u32]) -> RleBlock {
    let mut out_v = Vec::new();
    let mut out_l = Vec::new();
    for &v in values {
        if out_v.last() == Some(&v) {
            *out_l.last_mut().unwrap() += 1;
        } else {
            out_v.push(v);
            out_l.push(1);
        }
    }
    RleBlock { values: out_v, lengths: out_l }
}

pub fn decode_rle(b: &RleBlock) -> Vec<u32> {
    let total: usize = b.lengths.iter().map(|&l| l as usize).sum();
    let mut out = Vec::with_capacity(total);
    for (&v, &l) in b.values.iter().zip(&b.lengths) {
        out.resize(out.len() + l as usize, v);
    }
    out
}

// ---------------------------------------------------------------------------
// 4. ALP — Adaptive Lossless Floating-Point Compression (f32, bit-exact)
// ---------------------------------------------------------------------------
const ALP_POW10: [f32; 8] = [1.0, 10.0, 100.0, 1_000.0, 10_000.0, 100_000.0, 1_000_000.0, 10_000_000.0];

#[derive(Clone, Debug)]
pub struct AlpBlock {
    pub exp: u8,
    pub count: usize,
    pub encoded: ForBlock,
    /// Exact original IEEE-754 bits for any value that does not round-trip bit-identically
    /// (NaN payloads, ±inf, -0.0, subnormals, or high-precision decimals).
    pub exc_positions: Vec<u32>,
    pub exc_bits: Vec<u32>,
}

impl AlpBlock {
    #[allow(dead_code)]
    pub fn byte_size(&self) -> usize {
        8 + self.encoded.data.len() + self.exc_positions.len() * 8
    }
}

#[cfg(test)]
pub fn encode_alp_f32(values: &[f32]) -> AlpBlock {
    if values.is_empty() {
        return AlpBlock {
            exp: 0,
            count: 0,
            encoded: encode_for(&[]),
            exc_positions: Vec::new(),
            exc_bits: Vec::new(),
        };
    }

    // Sample up to 256 values to pick the exponent maximizing bit-exact decimal matches.
    let sample_step = (values.len() / 256).max(1);
    let mut best_exp = 0u8;
    let mut best_hits = 0usize;
    for exp in 0u8..ALP_POW10.len() as u8 {
        let s = ALP_POW10[exp as usize];
        let mut hits = 0usize;
        for &v in values.iter().step_by(sample_step) {
            if !v.is_finite() {
                continue;
            }
            let scaled = (v * s).round();
            if scaled >= 0.0 && scaled <= (i32::MAX as f32) {
                let q = scaled as i32;
                let recon = (q as f32) / s;
                if recon.to_bits() == v.to_bits() {
                    hits += 1;
                }
            }
        }
        if hits > best_hits {
            best_hits = hits;
            best_exp = exp;
        }
    }

    let s = ALP_POW10[best_exp as usize];
    let mut ints = Vec::with_capacity(values.len());
    let mut exc_pos = Vec::new();
    let mut exc_bits = Vec::new();

    for (i, &v) in values.iter().enumerate() {
        let scaled = if v.is_finite() { (v * s).round() } else { f32::NAN };
        if scaled.is_finite() && scaled >= (i32::MIN as f32 / 2.0) && scaled <= (i32::MAX as f32 / 2.0) {
            let q = scaled as i32;
            let recon = (q as f32) / s;
            if recon.to_bits() == v.to_bits() {
                // ZigZag map i32 -> u32 so negative values pack tightly!
                let zz = ((q << 1) ^ (q >> 31)) as u32;
                ints.push(zz);
                continue;
            }
        }
        ints.push(0);
        exc_pos.push(i as u32);
        exc_bits.push(v.to_bits());
    }

    AlpBlock {
        exp: best_exp,
        count: values.len(),
        encoded: encode_for(&ints),
        exc_positions: exc_pos,
        exc_bits,
    }
}

pub fn decode_alp_f32(b: &AlpBlock) -> Vec<f32> {
    if b.count == 0 {
        return Vec::new();
    }
    let s = ALP_POW10[b.exp as usize];
    let zz = decode_for(&b.encoded);
    let mut out: Vec<f32> = zz
        .into_iter()
        .map(|u| {
            let q = ((u >> 1) as i32) ^ -((u & 1) as i32);
            (q as f32) / s
        })
        .collect();
    for (&pos, &bits) in b.exc_positions.iter().zip(&b.exc_bits) {
        out[pos as usize] = f32::from_bits(bits);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn for_roundtrip_and_compression() {
        let vals: Vec<u32> = (0..8192).map(|i| 10_000 + (i % 64)).collect();
        let enc = encode_for(&vals);
        assert_eq!(enc.width, 6);
        assert_eq!(decode_for(&enc), vals);
        assert!(enc.data.len() < vals.len()); // 6 bits/val < 1 byte/val!
    }

    #[test]
    fn delta_roundtrip_sorted_timestamps() {
        let vals: Vec<u32> = (0..8192).map(|i| 19_000 + i / 20).collect();
        let enc = encode_delta(&vals);
        assert_eq!(decode_delta(&enc), vals);
        assert_eq!(enc.deltas.width, 1); // deltas are only 0 or 1!
    }

    #[test]
    fn rle_roundtrip() {
        let vals = vec![5, 5, 5, 9, 9, 2, 2, 2, 2, 7];
        let enc = encode_rle(&vals);
        assert_eq!(enc.values.len(), 4);
        assert_eq!(decode_rle(&enc), vals);
    }

    #[test]
    fn alp_preserves_every_ieee754_edge_case_bit_exact() {
        let vals = vec![
            0.0f32,
            -0.0f32,
            12.50,
            -42.25,
            999.99,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::MIN_POSITIVE,
            f32::from_bits(1), // smallest positive subnormal
            -123456.75,
        ];
        let enc = encode_alp_f32(&vals);
        let dec = decode_alp_f32(&enc);
        assert_eq!(dec.len(), vals.len());
        for (i, (&orig, &got)) in vals.iter().zip(&dec).enumerate() {
            assert_eq!(
                orig.to_bits(),
                got.to_bits(),
                "bit mismatch at {i}: orig={orig} ({:#x}) got={got} ({:#x})",
                orig.to_bits(),
                got.to_bits()
            );
        }
    }

    #[test]
    fn alp_compresses_decimal_prices_losslessly() {
        let vals: Vec<f32> = (0..8192).map(|i| ((i % 5000) as f32) / 100.0).collect();
        let enc = encode_alp_f32(&vals);
        let dec = decode_alp_f32(&enc);
        for (&o, &g) in vals.iter().zip(&dec) {
            assert_eq!(o.to_bits(), g.to_bits());
        }
        assert!(enc.byte_size() < vals.len() * 2, "ALP should beat 50% size on decimal prices: {}", enc.byte_size());
    }
}
