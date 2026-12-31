// Blocks of decimals with more than 18 digits, whose values may not fit in 64 bits.
//
//   NARROW: the values lie within 2^63 of the smallest: that one, and each value's distance
//           from it as an `ints` block (nearly every real column: large types, ordinary values).
//   WORDS:  each value cut into its 64-bit words (2 for Decimal128, 4 for Decimal256), each
//           word's column an `ints` block, so words that repeat cost next to nothing.
//
// Payload: a 64-byte head (the smallest value, 32 bytes; each block's length, 4 x u64), then the
// blocks, each a 64-byte head (min i64, encoding u8, bits u8) and its payload, padded to 64.

use super::ints::{self, Block, FromI64};
use datafusion::arrow::datatypes::i256;

pub const NARROW: u8 = 0;
pub const WORDS: u8 = 1;

fn put(v: &[i64], out: &mut Vec<u8>) -> u64 {
    let at = out.len();
    let e = ints::encode(v);
    out.extend_from_slice(&e.min.to_le_bytes());
    out.extend_from_slice(&[e.enc, e.bits]);
    out.resize(at + 64, 0);
    out.extend_from_slice(&e.payload);
    out.resize(out.len().next_multiple_of(64), 0);
    (out.len() - at) as u64
}

fn words(v: i256) -> [i64; 4] {
    let b = v.to_le_bytes();
    std::array::from_fn(|i| i64::from_le_bytes(b[i * 8..i * 8 + 8].try_into().unwrap()))
}

/// Encodes a block of `n`-word values (2 or 4): its encoding and payload.
pub fn encode(v: &[i256], n: usize) -> (u8, Vec<u8>) {
    let lo = v.iter().copied().min().unwrap_or_default();
    let mut lens = [0u64; 4];
    let mut out = vec![0u8; 64];
    let near: Option<Vec<i64>> = v.iter().map(|x| x.checked_sub(lo)?.to_i128().and_then(|d| i64::try_from(d).ok())).collect();
    let enc = match near {
        Some(d) => {
            lens[0] = put(&d, &mut out);
            NARROW
        }
        None => {
            let w: Vec<[i64; 4]> = v.iter().map(|&x| words(x)).collect();
            for (k, len) in lens.iter_mut().enumerate().take(n) {
                *len = put(&w.iter().map(|x| x[k]).collect::<Vec<_>>(), &mut out);
            }
            WORDS
        }
    };
    out[..32].copy_from_slice(&lo.to_le_bytes());
    lens.iter().enumerate().for_each(|(k, l)| out[32 + k * 8..40 + k * 8].copy_from_slice(&l.to_le_bytes()));
    (enc, out)
}

/// A decimal's stored form: made from the low 64-bit words, and added up without a check
/// (a damaged block gives wrong values at worst, as a damaged integer block does).
pub trait Wide: FromI64 {
    const WORDS: usize;
    fn of(w: [i64; 4]) -> Self;
    fn plus(self, x: i64) -> Self;
}
impl Wide for i128 {
    const WORDS: usize = 2;
    fn of(w: [i64; 4]) -> i128 {
        (w[1] as i128) << 64 | w[0] as u64 as i128
    }
    #[inline(always)]
    fn plus(self, x: i64) -> i128 {
        self.wrapping_add(x as i128)
    }
}
impl Wide for i256 {
    const WORDS: usize = 4;
    fn of(w: [i64; 4]) -> i256 {
        let mut b = [0u8; 32];
        w.iter().enumerate().for_each(|(i, x)| b[i * 8..i * 8 + 8].copy_from_slice(&x.to_le_bytes()));
        i256::from_le_bytes(b)
    }
    #[inline(always)]
    fn plus(self, x: i64) -> i256 {
        self.wrapping_add(i256::from_i128(x as i128))
    }
}

/// Decodes a block of `rows` values, or only its rows `sel`; None when it is damaged.
pub fn decode<T: Wide>(enc: u8, p: &[u8], rows: usize, sel: Option<&[usize]>) -> Option<Vec<T>> {
    let word = |at: usize| i64::from_le_bytes(p[at..at + 8].try_into().unwrap());
    if p.len() < 64 || sel.is_some_and(|s| s.iter().any(|&i| i >= rows)) {
        return None;
    }
    let mut at = 64usize;
    let mut next = |k: usize| -> Option<Vec<i64>> {
        let len = usize::try_from(word(32 + k * 8)).ok()?;
        let b = p.get(at..at.checked_add(len)?)?;
        at += len;
        if b.len() < 64 {
            return None;
        }
        let b = Block { enc: b[8], bits: b[9], min: i64::from_le_bytes(b[..8].try_into().unwrap()), rows, payload: &b[64..] };
        if !b.valid() {
            return None;
        }
        Some(match sel {
            None => b.decode_vec(),
            Some(s) => {
                let mut v = vec![0i64; s.len()];
                b.decode_rows(s, &mut v);
                v
            }
        })
    };
    match enc {
        NARROW => {
            let lo = T::of([word(0), word(8), word(16), word(24)]);
            Some(next(0)?.into_iter().map(|d| lo.plus(d)).collect())
        }
        WORDS => {
            let w: Vec<Vec<i64>> = (0..T::WORDS).map(&mut next).collect::<Option<_>>()?;
            Some((0..w[0].len()).map(|i| T::of(std::array::from_fn(|k| w.get(k).map_or(0, |c| c[i])))).collect())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::super::ints::Aligned;
    use super::*;

    #[test]
    fn wide_blocks_decode_to_the_same_values() {
        let big = i256::from_i128(i128::MAX);
        let mix = |i: i128| (i.wrapping_mul(0x1E37_79B9_7F4A_7C15_1234_5678_9ABC_DEF1)) >> (i % 100);
        let sets: Vec<(u8, Vec<i256>)> = vec![
            (NARROW, (0..3000).map(|i| i256::from_i128(10i128.pow(30) + i * 7)).collect()),
            (NARROW, vec![i256::from_i128(-(10i128.pow(37))); 5]),
            (NARROW, vec![i256::from_i128(0), i256::from_i128(i64::MAX as i128)]),
            (WORDS, vec![i256::from_i128(-1), i256::from_i128(i64::MAX as i128)]),
            (WORDS, (0..7000).map(|i| i256::from_i128(mix(i))).collect()),
            (WORDS, vec![i256::from_i128(i128::MIN), i256::from_i128(i128::MAX), i256::from_i128(0)]),
        ];
        for (want, v) in &sets {
            let (enc, p) = encode(v, 2);
            assert_eq!(enc, *want);
            let a = Aligned::new(&p);
            let got: Vec<i128> = decode(enc, a.bytes(), v.len(), None).unwrap();
            assert!(got.iter().zip(v).all(|(g, w)| i256::from_i128(*g) == *w));
            let sel: Vec<usize> = (0..v.len()).step_by(3).collect();
            let some: Vec<i128> = decode(enc, a.bytes(), v.len(), Some(&sel)).unwrap();
            assert!(sel.iter().zip(&some).all(|(&i, g)| got[i] == *g) && some.len() == sel.len());
            // cut short or of an unknown encoding: refused
            assert!(decode::<i128>(enc, &a.bytes()[..60], v.len(), None).is_none());
            assert!(decode::<i128>(7, a.bytes(), v.len(), None).is_none());
            assert!(decode::<i128>(enc, a.bytes(), v.len(), Some(&[v.len()])).is_none());
        }
        // 256 bits, past what 128 hold
        let v: Vec<i256> = (0..5000).map(|i| big.wrapping_mul(i256::from_i128(mix(i) >> 20))).chain([i256::MIN, i256::MAX]).collect();
        let (enc, p) = encode(&v, 4);
        assert_eq!(enc, WORDS);
        assert_eq!(decode::<i256>(enc, Aligned::new(&p).bytes(), v.len(), None).unwrap(), v);
    }
}
