// Text blocks of SPB (UTF-8 text and binary columns).
//
// A block's payload describes itself: a 128-byte header, then 64-byte aligned pieces.
//   PLAIN  the values' lengths (an integer block, `ints`), then their bytes;
//   DICT   the block's distinct values (their lengths, an integer block, then their bytes),
//          then one code per row (an integer block). Chosen when it takes at most 80% of
//          PLAIN's bytes (values plus codes of just enough bits).
// The bytes (of the rows, or of the distinct values) are OnPair-compressed (arXiv 2508.02280;
// up to 2^16 tokens, trained on those bytes) when that is smaller, raw otherwise. OnPair
// stores a token dictionary and one 16-bit code per token of the input; decoding copies each
// code's token, so a block decodes in one pass. Chosen over FSST and others by measurement:
// docs/PLAN_PHASE2_STORAGE.md, "S2 text compression".
// NULL values are stored as empty ones; the validity bitmap is kept apart.
//
// Header: [0] mode, [1] 1 when the bytes are OnPair-compressed, [8..12) offset and [12..16)
// length of the raw bytes or of OnPair's token bytes; integer pieces: [16..40) the lengths
// (of the rows, or of the dictionary's values), [40..64) the dictionary codes (DICT);
// OnPair: [64..68) offset and [68..72) count of its token lengths (one byte each, 1 to 16),
// [72..76) offset and [76..80) count of its codes (u16 each; a block can have more than an
// integer piece's 65,536); [80..104) an integer piece of each value's number of codes, so a
// search or a row's decoding finds where each value's codes start without adding token
// lengths over the whole block (written since 27 December 2026; older blocks have zeros
// there and are walked instead). An integer piece is enc u8, bits u8, 2 zero bytes, rows u32,
// min i64, offset u32, length u32.

use super::ints::{self, Aligned, Block, Encoded};
use onpair::{Dictionary as _, DictionaryView as _};
use std::collections::HashMap;

/// Bytes of a block's header.
const HEAD: usize = 128;

pub const PLAIN: u8 = 0;
pub const DICT: u8 = 1;

/// Fewer bytes than this are stored raw (too few to learn tokens from).
const MIN_ONPAIR: usize = 4096;
/// Minimum uncompressed block bytes before considering ZSTD (ClickHouse-style codec).
const MIN_ZSTD: usize = 16_384;
/// Header byte [1] value when block bytes are ZSTD-compressed.
pub const ZSTD: u8 = 2;

/// SPEEDYDB_SPB_ZSTD=off disables ZSTD for text and float blocks (for A/B comparisons).
pub(super) fn zstd_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPB_ZSTD").as_deref(), Ok("off") | Ok("0")))
}

fn onpair_config() -> onpair::Config {
    onpair::Config { max_dict_bits: onpair::MaxDictBits::new(16).expect("16 bits"), ..onpair::DEFAULT_CONFIG }
}

/// An integer piece written into a text payload.
fn put_ints(out: &mut Vec<u8>, slot: usize, v: &[i64]) {
    let e: Encoded = ints::encode(v);
    pad64(out);
    let at = out.len();
    out.extend_from_slice(&e.payload);
    let d = &mut out[slot..slot + 24];
    d[0] = e.enc;
    d[1] = e.bits;
    d[4..8].copy_from_slice(&(v.len() as u32).to_le_bytes());
    d[8..16].copy_from_slice(&e.min.to_le_bytes());
    d[16..20].copy_from_slice(&(at as u32).to_le_bytes());
    d[20..24].copy_from_slice(&(e.payload.len() as u32).to_le_bytes());
}

fn pad64(out: &mut Vec<u8>) {
    out.resize(out.len().next_multiple_of(64), 0);
}

/// The bytes of `values` one after the other: OnPair-compressed when that is smaller, raw
/// otherwise.
fn put_bytes(out: &mut Vec<u8>, values: &[&[u8]]) {
    let mut bytes = Vec::with_capacity(values.iter().map(|v| v.len()).sum());
    let mut offs = Vec::with_capacity(values.len() + 1);
    offs.push(0u32);
    for v in values {
        bytes.extend_from_slice(v);
        offs.push(bytes.len() as u32);
    }
    // Measure OnPair first (keeps fast compressed LIKE/= on URLs and short strings).
    let mut onpair_win: Option<(Vec<u8>, Vec<u8>, Vec<u8>, Vec<i64>, usize)> = None;
    if bytes.len() >= MIN_ONPAIR {
        if let Ok(col) = onpair::Column::compress(&bytes, &offs, onpair_config()) {
            let (dict, codes, row_offs) = col.into_raw();
            let ntok = dict.offsets().len() - 1;
            let tokens = dict.bytes();
            let est = tokens.len() + ntok + codes.len() * 2;
            if est < bytes.len() {
                let lens: Vec<u8> = dict.offsets().windows(2).map(|w| (w[1] - w[0]) as u8).collect();
                let cb: Vec<u8> = codes.iter().flat_map(|c| c.to_le_bytes()).collect();
                let counts: Vec<i64> = row_offs.windows(2).map(|w| (w[1] - w[0]) as i64).collect();
                onpair_win = Some((tokens.to_vec(), lens, cb, counts, est));
            }
        }
    }
    let best_len = onpair_win.as_ref().map_or(bytes.len(), |x| x.4);
    // Use ZSTD only when it is at least 2x smaller than the smaller of (OnPair, raw):
    // keeps OnPair's fast compressed LIKE/= on URLs and short strings (e.g. ClickBench hits),
    // while giving ClickHouse-class compression on long plain text / prose (e.g. bls_series).
    if zstd_enabled() && bytes.len() >= MIN_ZSTD {
        if let Ok(z) = zstd::bulk::compress(&bytes, 3) {
            if z.len() + 16 < best_len && z.len() * 2 <= best_len {
                pad64(out);
                let at = out.len();
                out.extend_from_slice(&z);
                out[1] = ZSTD;
                out[8..12].copy_from_slice(&(at as u32).to_le_bytes());
                out[12..16].copy_from_slice(&(z.len() as u32).to_le_bytes());
                return;
            }
        }
    }
    if let Some((tokens, lens, cb, counts, _)) = onpair_win {
        let put = |out: &mut Vec<u8>, slot: usize, b: &[u8], n: usize| {
            pad64(out);
            let at = out.len();
            out.extend_from_slice(b);
            out[slot..slot + 4].copy_from_slice(&(at as u32).to_le_bytes());
            out[slot + 4..slot + 8].copy_from_slice(&(n as u32).to_le_bytes());
        };
        put(out, 8, &tokens, tokens.len());
        put(out, 64, &lens, lens.len());
        put(out, 72, &cb, cb.len() / 2);
        put_ints(out, 80, &counts);
        out[1] = 1;
        return;
    }
    pad64(out);
    let at = out.len();
    out.extend_from_slice(&bytes);
    out[1] = 0;
    out[8..12].copy_from_slice(&(at as u32).to_le_bytes());
    out[12..16].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
}

/// Encodes one block of values (NULLs as empty values).
pub fn encode(values: &[&[u8]]) -> Vec<u8> {
    let mut out = vec![0u8; HEAD];
    let mut ids: HashMap<&[u8], u32> = HashMap::new();
    let mut codes = Vec::with_capacity(values.len());
    let mut distinct: Vec<&[u8]> = Vec::new();
    let plain: usize = values.iter().map(|v| v.len()).sum();
    let (mut dict_bytes, mut gave_up) = (0usize, false);
    for v in values {
        let n = ids.len() as u32;
        let id = *ids.entry(v).or_insert_with(|| {
            distinct.push(v);
            dict_bytes += v.len();
            n
        });
        codes.push(id as i64);
        // past 80% of the plain bytes in distinct values alone: no dictionary
        if dict_bytes * 5 > plain * 4 {
            gave_up = true;
            break;
        }
    }
    // the dictionary's size: its values, plus a code per row of just enough bits
    let bits = (64 - (distinct.len().max(2) as u64 - 1).leading_zeros()) as usize;
    let dict = !gave_up && !values.is_empty() && (dict_bytes + values.len() * bits / 8) * 5 <= plain * 4;
    if dict {
        out[0] = DICT;
        let lens: Vec<i64> = distinct.iter().map(|v| v.len() as i64).collect();
        put_ints(&mut out, 16, &lens);
        put_bytes(&mut out, &distinct);
        put_ints(&mut out, 40, &codes);
    } else {
        out[0] = PLAIN;
        let lens: Vec<i64> = values.iter().map(|v| v.len() as i64).collect();
        put_ints(&mut out, 16, &lens);
        put_bytes(&mut out, values);
    }
    pad64(&mut out);
    out
}

/// An integer piece of a text payload, as a `Block` (payload aligned when `p` is).
fn piece<'a>(p: &'a [u8], slot: usize) -> Option<Block<'a>> {
    let d = p.get(slot..slot + 24)?;
    let rows = u32::from_le_bytes(d[4..8].try_into().unwrap()) as usize;
    let at = u32::from_le_bytes(d[16..20].try_into().unwrap()) as usize;
    let len = u32::from_le_bytes(d[20..24].try_into().unwrap()) as usize;
    let b = Block { enc: d[0], bits: d[1], min: i64::from_le_bytes(d[8..16].try_into().unwrap()), rows, payload: p.get(at..at.checked_add(len)?)? };
    (at % 64 == 0 && b.valid()).then_some(b)
}

/// A decoded block: values' bytes one after the other and where each ends. With `codes`
/// (DICT blocks), those are the distinct values and row i is value `codes[i]`: string views
/// can point at them without copying each row.
pub struct Decoded {
    pub bytes: Vec<u8>,
    pub ends: Vec<usize>,
    pub codes: Option<Vec<u32>>,
}

impl Decoded {
    /// Row `i`'s value index into `ends`.
    pub fn value_of(&self, i: usize) -> usize {
        self.codes.as_ref().map_or(i, |c| c[i] as usize)
    }

    /// Every row's bytes one after the other and where each ends.
    pub fn expand(self) -> (Vec<u8>, Vec<usize>) {
        let Some(codes) = self.codes else { return (self.bytes, self.ends) };
        let start = |i: usize| if i == 0 { 0 } else { self.ends[i - 1] };
        let mut out = Vec::with_capacity(codes.len() * 8);
        let mut oends = Vec::with_capacity(codes.len());
        for &x in &codes {
            let x = x as usize;
            out.extend_from_slice(&self.bytes[start(x)..self.ends[x]]);
            oends.push(out.len());
        }
        (out, oends)
    }
}

/// The views (Arrow's 16-byte form) of a block's values after `views`, into the text returned,
/// which is the array's buffer number `buffer`. `utf8`: checked to be text. None when damaged.
pub fn views_onto(p: &[u8], rows: usize, utf8: bool, buffer: u32, views: &mut Vec<u128>) -> Option<Vec<u8>> {
    let d = decode(p, rows)?;
    i32::try_from(d.bytes.len()).ok()?;
    if utf8 {
        let s = std::str::from_utf8(&d.bytes).ok()?;
        if !d.ends.iter().all(|&e| s.is_char_boundary(e)) {
            return None;
        }
    }
    let mut start = 0;
    let view = |&e: &usize| {
        let s = std::mem::replace(&mut start, e);
        datafusion::arrow::array::make_view(&d.bytes[s..e], buffer, s as u32)
    };
    match &d.codes {
        None => views.extend(d.ends.iter().map(view)),
        Some(codes) => {
            let each: Vec<u128> = d.ends.iter().map(view).collect();
            views.extend(codes.iter().map(|&c| each[c as usize]));
        }
    }
    Some(d.bytes)
}

/// The values of a block after those `bytes` and `offsets` (starting with 0) hold, as an Arrow
/// text array with 32-bit offsets keeps them. `utf8`: checked to be text. None when damaged, or
/// past 2 GB.
pub fn decode_onto(p: &[u8], rows: usize, utf8: bool, bytes: &mut Vec<u8>, offsets: &mut Vec<i32>) -> Option<()> {
    let mut d = decode(p, rows)?;
    if utf8 {
        // the values as stored (a dictionary's once), and each one's end on a character boundary
        let s = std::str::from_utf8(&d.bytes).ok()?;
        if !d.ends.iter().all(|&e| s.is_char_boundary(e)) {
            return None;
        }
    }
    let base = bytes.len();
    offsets.reserve(rows);
    let Some(codes) = &d.codes else {
        i32::try_from(base + d.bytes.len()).ok()?;
        offsets.extend(d.ends.iter().map(|&e| (base + e) as i32));
        if bytes.is_empty() {
            *bytes = d.bytes;
        } else {
            bytes.extend_from_slice(&d.bytes);
        }
        return Some(());
    };
    // each dictionary value's (start, length)
    let mut at = 0;
    let vals: Vec<(usize, usize)> = d.ends.iter().map(|&e| (std::mem::replace(&mut at, e), e)).map(|(s, e)| (s, e - s)).collect();
    let total: usize = codes.iter().map(|&c| vals[c as usize].1).sum();
    i32::try_from(base + total).ok()?;
    // values up to 16 bytes are copied as 16 (one move), so both sides have 16 bytes to spare
    d.bytes.resize(d.bytes.len() + 16, 0);
    bytes.reserve(total + 16);
    let mut to = base;
    for &c in codes {
        let (s, n) = vals[c as usize];
        // SAFETY: `s + n + 16` lies within the padded dictionary, `to + n` is at most
        // `base + total` and 16 bytes more are reserved; the two buffers are apart
        unsafe {
            let (from, dst) = (d.bytes.as_ptr().add(s), bytes.as_mut_ptr().add(to));
            std::ptr::copy_nonoverlapping(from, dst, if n <= 16 { 16 } else { n });
        }
        to += n;
        offsets.push(to as i32);
    }
    // SAFETY: the loop wrote every byte up to `to`, which is `base + total`
    unsafe { bytes.set_len(to) };
    Some(())
}

fn ends_of(lens: &Block) -> Option<Vec<usize>> {
    let mut l = vec![0i64; lens.rows];
    lens.decode(&mut l);
    let mut ends = Vec::with_capacity(l.len());
    let mut at = 0usize;
    for x in l {
        at = at.checked_add(usize::try_from(x).ok()?)?;
        ends.push(at);
    }
    Some(ends)
}

/// A counted run of a payload: (offset u32, count u32) at `slot`, `width` bytes each.
fn run(p: &[u8], slot: usize, width: usize) -> Option<&[u8]> {
    let at = u32::from_le_bytes(p[slot..slot + 4].try_into().unwrap()) as usize;
    let n = u32::from_le_bytes(p[slot + 4..slot + 8].try_into().unwrap()) as usize;
    p.get(at..at.checked_add(n.checked_mul(width)?)?)
}

/// OnPair bytes back to plain ones: exactly `total` of them, else None (damaged).
fn onpair_decode(p: &[u8], tokens: &[u8], total: usize) -> Option<Vec<u8>> {
    let lens = run(p, 64, 1)?;
    let mut offs = Vec::with_capacity(lens.len() + 1);
    offs.push(0u32);
    for &l in lens {
        offs.push(offs.last().unwrap() + l as u32);
    }
    // the dictionary checks the lengths (1 to 16) and that they cover the token bytes
    let view = onpair::CompactDictionaryView::validate_safety(tokens, &offs).ok()?;
    let ntok = view.num_tokens();
    let cb = run(p, 72, 2)?;
    let codes: Vec<u16> = cb.chunks_exact(2).map(|c| u16::from_le_bytes([c[0], c[1]])).collect();
    // a code past the dictionary would make OnPair panic: refuse it here
    if codes.iter().any(|&c| c as usize >= ntok) {
        return None;
    }
    let wide = view.to_wide();
    let mut out: Vec<u8> = Vec::with_capacity(codes.len() * onpair::MAX_TOKEN_SIZE + onpair::DECOMPRESS_PADDING);
    let got = onpair::decompress_into(&codes, wide.as_view(), out.spare_capacity_mut()).ok()?.len();
    if got != total {
        return None;
    }
    // SAFETY: decompress_into wrote `got` bytes
    unsafe { out.set_len(got) };
    Some(out)
}

/// Decodes a block of `rows` values. None when the payload is damaged.
pub fn decode(p: &[u8], rows: usize) -> Option<Decoded> {
    if p.len() < HEAD || p.as_ptr() as usize % 64 != 0 {
        return None;
    }
    let (mode, packed) = (p[0], p[1]);
    let at = u32::from_le_bytes(p[8..12].try_into().unwrap()) as usize;
    let len = u32::from_le_bytes(p[12..16].try_into().unwrap()) as usize;
    let stored = p.get(at..at.checked_add(len)?)?;
    let lens = piece(p, 16)?;
    let ends = ends_of(&lens)?;
    let total = ends.last().copied().unwrap_or(0);
    let bytes = match packed {
        0 if total == len => stored.to_vec(),
        1 => onpair_decode(p, stored, total)?,
        ZSTD => {
            let b = zstd::bulk::decompress(stored, total).ok()?;
            (b.len() == total).then_some(b)?
        }
        _ => return None,
    };
    match mode {
        PLAIN if lens.rows == rows => Some(Decoded { bytes, ends, codes: None }),
        DICT => {
            let codes = piece(p, 40).filter(|c| c.rows == rows)?;
            let mut c = vec![0u32; rows];
            codes.decode(&mut c);
            let k = ends.len();
            if c.iter().any(|&x| x as usize >= k) {
                return None;
            }
            Some(Decoded { bytes, ends, codes: Some(c) })
        }
        _ => None,
    }
}

/// A block's OnPair codes: read in place where they are aligned (little-endian machines), else
/// copied. (Copying them took a quarter of a LIKE's time on ClickBench Q21.)
fn codes_of(cb: &[u8]) -> std::borrow::Cow<'_, [u16]> {
    #[cfg(target_endian = "little")]
    {
        // SAFETY: any two bytes are a valid u16; align_to leaves unaligned ends apart
        let (pre, mid, post) = unsafe { cb.align_to::<u16>() };
        if pre.is_empty() && post.is_empty() {
            return std::borrow::Cow::Borrowed(mid);
        }
    }
    std::borrow::Cow::Owned(cb.chunks_exact(2).map(|c| u16::from_le_bytes([c[0], c[1]])).collect())
}

/// Where each value's codes start, and one past the last value's: from the stored counts
/// (header slot 80) when the block has them, else by adding token lengths (`tl`) up to each
/// value's byte end (`ends`). None when they disagree with the codes (damaged).
fn value_starts(p: &[u8], ends: &[usize], codes: &[u16], tl: &[u8]) -> Option<Vec<u32>> {
    let ntok = tl.len();
    if codes.iter().copied().max().is_some_and(|m| m as usize >= ntok) {
        return None;
    }
    let mut starts: Vec<u32> = Vec::with_capacity(ends.len() + 1);
    starts.push(0);
    if let Some(n) = piece(p, 80).filter(|b| b.rows == ends.len() && !ends.is_empty()) {
        let mut c = vec![0u32; n.rows];
        n.decode(&mut c);
        let mut at = 0u32;
        for x in c {
            at = at.checked_add(x)?;
            starts.push(at);
        }
        return (at as usize == codes.len()).then_some(starts);
    }
    let (mut ci, mut acc) = (0usize, 0usize);
    for &e in ends {
        while acc < e {
            acc += tl[*codes.get(ci)? as usize] as usize;
            ci += 1;
        }
        if acc != e {
            return None;
        }
        starts.push(ci as u32);
    }
    (ci == codes.len()).then_some(starts)
}

/// How `contains` searches OnPair text: OnPair's scan of the whole code stream for a few rare
/// tokens of the pattern, verifying each hit (SIMD), or its automaton stepping once per code
/// of each value (SPEEDYDB_LIKE=dfa).
fn by_dfa() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("SPEEDYDB_LIKE").is_ok_and(|v| v == "dfa"))
}

/// Which of the values (their bytes one after the other, ending at `ends`) contain `pat`: one
/// SIMD search over all the bytes (ClickHouse's way); a hit that crosses a value's end is no hit, and the search goes
/// on from the next byte. After a value's hit, the search goes on from the next value.
pub fn find_in_values(bytes: &[u8], ends: &[usize], pat: &[u8]) -> Vec<bool> {
    let mut out = vec![false; ends.len()];
    let f = memchr::memmem::Finder::new(pat);
    let (mut pos, mut row) = (0usize, 0usize);
    while let Some(i) = f.find(&bytes[pos..]) {
        let s = pos + i;
        while row < ends.len() && ends[row] <= s {
            row += 1;
        }
        let Some(&end) = ends.get(row) else { break };
        if s + pat.len() <= end {
            out[row] = true;
            pos = end;
            row += 1;
        } else {
            pos = s + 1;
        }
        if pos >= bytes.len() {
            break;
        }
    }
    out
}

/// Which of a block's `rows` values contain `pat` (not empty), found without decoding where
/// the text is OnPair-compressed: OnPair's substring automaton steps once per code over each
/// value's codes (arXiv 2508.02280, search in the compressed domain). A value's codes are
/// found by adding token lengths up to its byte length (values are tokenized one by one).
/// DICT blocks search their distinct values and map the answer to rows by code. None when
/// the block cannot be searched so (the caller decodes it instead).
pub fn contains(p: &[u8], rows: usize, pat: &[u8]) -> Option<Vec<bool>> {
    if pat.is_empty() {
        return None;
    }
    search(p, rows, |v| match v {
        Values::Plain(bytes, ends) => Some(find_in_values(bytes, ends, pat)),
        Values::Codes(v) => v.contains(pat),
    })
}

/// A block's stored values: their bytes one after the other with each one's end, or OnPair codes.
enum Values<'a> {
    Plain(&'a [u8], &'a [usize]),
    Codes(Coded<'a>),
}

struct Coded<'a> {
    ends: &'a [usize],
    codes: &'a [u16],
    /// where each value's codes start, and one past the last value's
    starts: Vec<u32>,
    /// the tokens' bytes, and where each starts
    dict: &'a [u8],
    offs: &'a [u32],
}

impl Coded<'_> {
    fn of(&self, v: usize) -> &[u16] {
        &self.codes[self.starts[v] as usize..self.starts[v + 1] as usize]
    }

    fn token(&self, c: u16) -> &[u8] {
        &self.dict[self.offs[c as usize] as usize..self.offs[c as usize + 1] as usize]
    }

    fn contains(&self, pat: &[u8]) -> Option<Vec<bool>> {
        // search needs the dictionary's order and its 256 one-byte tokens: full checks
        let view = onpair::CompactDictionaryView::validate(self.dict, self.offs).ok()?;
        if by_dfa() {
            let dfa = onpair::search::ContainsDfa::new(pat, view).ok()?;
            return Some((0..self.ends.len()).map(|v| onpair::search::row_contains(self.of(v), &dfa)).collect());
        }
        // OnPair's scan of the whole code stream
        let scan = onpair::search::ContainsScan::new_sampled(pat, view, self.codes).ok()?;
        let mut hits = Vec::new();
        scan.scan(self.codes, &self.starts, &mut hits);
        let mut out = vec![false; self.ends.len()];
        for h in hits {
            *out.get_mut(h)? = true;
        }
        Some(out)
    }

    /// Per token, whether a value whose first (`last`: last) token it is can begin (end) with
    /// `pat`: 0 no, 1 as far as the token goes, 2 yes.
    fn edge(&self, pat: &[u8], last: bool) -> Vec<u8> {
        (0..self.offs.len() - 1)
            .map(|c| {
                let t = self.token(c as u16);
                let n = t.len().min(pat.len());
                let same = if last { t[t.len() - n..] == pat[pat.len() - n..] } else { t[..n] == pat[..n] };
                if !same { 0 } else if n == pat.len() { 2 } else { 1 }
            })
            .collect()
    }

    fn starts_with(&self, v: usize, pat: &[u8], edge: &[u8]) -> bool {
        let codes = self.of(v);
        match codes.first().map_or(0, |&c| edge[c as usize]) {
            1 => {}
            x => return x == 2,
        }
        let mut left = pat;
        for &c in codes {
            let t = self.token(c);
            let n = t.len().min(left.len());
            if t[..n] != left[..n] {
                return false;
            }
            left = &left[n..];
            if left.is_empty() {
                return true;
            }
        }
        false
    }

    fn ends_with(&self, v: usize, pat: &[u8], edge: &[u8]) -> bool {
        let codes = self.of(v);
        match codes.last().map_or(0, |&c| edge[c as usize]) {
            1 => {}
            x => return x == 2,
        }
        let mut left = pat;
        for &c in codes.iter().rev() {
            let t = self.token(c);
            let n = t.len().min(left.len());
            if t[t.len() - n..] != left[left.len() - n..] {
                return false;
            }
            left = &left[..left.len() - n];
            if left.is_empty() {
                return true;
            }
        }
        false
    }
}

/// `LIKE` with `%` as its only wildcard, or `=`.
#[derive(Debug, Clone)]
pub struct Like {
    start: Vec<u8>,
    /// texts between two `%`, in order
    middle: Vec<memchr::memmem::Finder<'static>>,
    end: Vec<u8>,
    /// the whole value is `start`
    exact: bool,
}

impl Like {
    /// None: a pattern with other wildcards or escapes, or one that any text passes.
    pub fn new(pattern: &str) -> Option<Like> {
        if pattern.contains(['_', '\\']) || !pattern.contains('%') {
            return None;
        }
        let mut parts: Vec<&str> = pattern.split('%').collect();
        let (end, start) = (parts.pop()?, parts.remove(0));
        let middle: Vec<_> = parts.into_iter().filter(|m| !m.is_empty()).map(|m| memchr::memmem::Finder::new(m).into_owned()).collect();
        (!(start.is_empty() && end.is_empty() && middle.is_empty())).then(|| Like { start: start.into(), middle, end: end.into(), exact: false })
    }

    pub fn equal(value: &str) -> Option<Like> {
        (!value.is_empty()).then(|| Like { start: value.into(), middle: Vec::new(), end: Vec::new(), exact: true })
    }

    /// The text of `%text%`.
    pub fn only_contains(&self) -> Option<&[u8]> {
        match &self.middle[..] {
            [m] if self.start.is_empty() && self.end.is_empty() => Some(m.needle()),
            _ => None,
        }
    }

    fn matches(&self, v: &[u8]) -> bool {
        if self.exact {
            return v == self.start;
        }
        let Some(mut v) = v.strip_prefix(&self.start[..]).and_then(|v| v.strip_suffix(&self.end[..])) else { return false };
        self.middle.iter().all(|m| match m.find(v) {
            Some(i) => {
                v = &v[i + m.needle().len()..];
                true
            }
            None => false,
        })
    }
}

/// A test of one text column made of `LIKE` and `=`: `IN`, `AND`, `OR` and `NOT` of them. A NULL
/// makes each of them NULL and so the whole: such rows never pass, whatever is asked.
#[derive(Debug, Clone)]
pub enum Test {
    Like(Like),
    Not(Box<Test>),
    All(Vec<Test>),
    Any(Vec<Test>),
}

impl Test {
    fn on(&self, v: &Values) -> Option<Vec<bool>> {
        let fold = |ts: &[Test], and: bool| {
            let mut out: Option<Vec<bool>> = None;
            for t in ts {
                let x = t.on(v)?;
                match &mut out {
                    None => out = Some(x),
                    Some(o) => o.iter_mut().zip(x).for_each(|(o, x)| if and { *o &= x } else { *o |= x }),
                }
            }
            out
        };
        match self {
            Test::Like(l) => like_on(v, l),
            Test::Not(t) => t.on(v).map(|mut x| {
                x.iter_mut().for_each(|b| *b = !*b);
                x
            }),
            Test::All(ts) => fold(ts, true),
            Test::Any(ts) => fold(ts, false),
        }
    }
}

/// `like` for a whole `Test`: the block is opened once.
pub fn test(p: &[u8], rows: usize, t: &Test) -> Option<Vec<bool>> {
    search(p, rows, |v| t.on(&v))
}

/// Which of a block's `rows` values match `like`, without decoding them where the text is
/// OnPair-compressed. A value too short is out by its stored length; a start or end is compared
/// token by token from that side, most values being refused by one look-up of their first or last
/// token; of the texts in between, the longest is searched as `contains` does, and only its hits
/// are decoded and matched in full. None when the block cannot be searched so.
pub fn like(p: &[u8], rows: usize, like: &Like) -> Option<Vec<bool>> {
    if let Some(pat) = like.only_contains() {
        return contains(p, rows, pat);
    }
    search(p, rows, |v| like_on(&v, like))
}

fn like_on(v: &Values, like: &Like) -> Option<Vec<bool>> {
    if let Some(pat) = like.only_contains() {
        return match v {
            Values::Plain(bytes, ends) => Some(find_in_values(bytes, ends, pat)),
            Values::Codes(c) => c.contains(pat),
        };
    }
    let least = like.start.len() + like.end.len() + like.middle.iter().map(|m| m.needle().len()).sum::<usize>();
    let longest = like.middle.iter().map(|m| m.needle()).max_by_key(|m| m.len());
    let len = |ends: &[usize], v: usize| ends[v] - if v == 0 { 0 } else { ends[v - 1] };
    let fits = |n: usize| if like.exact { n == least } else { n >= least };
    match v {
        Values::Plain(bytes, ends) => {
            let hit = longest.map(|m| find_in_values(bytes, ends, m));
            Some((0..ends.len()).map(|v| hit.as_ref().is_none_or(|h| h[v]) && fits(len(ends, v)) && like.matches(&bytes[ends[v] - len(ends, v)..ends[v]])).collect())
        }
        Values::Codes(c) => {
            let hit = match longest {
                Some(m) => Some(c.contains(m)?),
                None => None,
            };
            let first = (!like.start.is_empty()).then(|| c.edge(&like.start, false));
            let last = (!like.end.is_empty()).then(|| c.edge(&like.end, true));
            let mut text = Vec::new();
            Some(
                (0..c.ends.len())
                    .map(|v| {
                        hit.as_ref().is_none_or(|h| h[v])
                            && fits(len(c.ends, v))
                            && first.as_ref().is_none_or(|e| c.starts_with(v, &like.start, e))
                            && last.as_ref().is_none_or(|e| c.ends_with(v, &like.end, e))
                            && (like.middle.is_empty() || {
                                text.clear();
                                c.of(v).iter().for_each(|&t| text.extend_from_slice(c.token(t)));
                                like.matches(&text)
                            })
                    })
                    .collect(),
            )
        }
    }
}

/// `find` over a block's stored values, its answer mapped to the block's `rows`: DICT blocks
/// store each distinct value once.
fn search(p: &[u8], rows: usize, find: impl FnOnce(Values) -> Option<Vec<bool>>) -> Option<Vec<bool>> {
    if p.len() < HEAD || p.as_ptr() as usize % 64 != 0 {
        return None;
    }
    let (mode, packed) = (p[0], p[1]);
    let at = u32::from_le_bytes(p[8..12].try_into().unwrap()) as usize;
    let len = u32::from_le_bytes(p[12..16].try_into().unwrap()) as usize;
    let stored = p.get(at..at.checked_add(len)?)?;
    let lens = piece(p, 16)?;
    let ends = ends_of(&lens)?;
    let total = ends.last().copied().unwrap_or(0);
    let found: Vec<bool> = match packed {
        0 if total == len => find(Values::Plain(stored, &ends))?,
        1 => {
            let tl = run(p, 64, 1)?;
            let mut offs = Vec::with_capacity(tl.len() + 1);
            offs.push(0u32);
            for &l in tl {
                offs.push(offs.last().unwrap() + l as u32);
            }
            if *offs.last().unwrap() as usize > stored.len() {
                return None;
            }
            let codes = codes_of(run(p, 72, 2)?);
            let starts = value_starts(p, &ends, &codes, tl)?;
            find(Values::Codes(Coded { ends: &ends, codes: &codes, starts, dict: stored, offs: &offs }))?
        }
        ZSTD => {
            let b = zstd::bulk::decompress(stored, total).ok()?;
            if b.len() != total {
                return None;
            }
            find(Values::Plain(&b, &ends))?
        }
        _ => return None,
    };
    match mode {
        PLAIN if lens.rows == rows => Some(found),
        DICT => {
            let codes = piece(p, 40).filter(|c| c.rows == rows)?;
            let mut c = vec![0u32; rows];
            codes.decode(&mut c);
            if c.iter().copied().max().is_some_and(|m| m as usize >= found.len()) {
                return None;
            }
            Some(c.iter().map(|&x| found[x as usize]).collect())
        }
        _ => None,
    }
}

/// The byte length of each of a block's `rows` values, from the stored lengths alone (no
/// decoding): `octet_length` without reading the text.
pub fn lengths(p: &[u8], rows: usize) -> Option<Vec<i32>> {
    if p.len() < HEAD || p.as_ptr() as usize % 64 != 0 {
        return None;
    }
    let lens = piece(p, 16)?;
    let mut l = vec![0i32; lens.rows];
    lens.decode(&mut l);
    match p[0] {
        PLAIN if lens.rows == rows => Some(l),
        DICT => {
            let codes = piece(p, 40).filter(|c| c.rows == rows)?;
            let mut c = vec![0u32; rows];
            codes.decode(&mut c);
            c.iter().map(|&x| l.get(x as usize).copied()).collect()
        }
        _ => None,
    }
}

/// Which of a block's `rows` values are empty, from the stored lengths alone (no decoding).
pub fn empty(p: &[u8], rows: usize) -> Option<Vec<bool>> {
    if p.len() < HEAD || p.as_ptr() as usize % 64 != 0 {
        return None;
    }
    let lens = piece(p, 16)?;
    let mut l = vec![0i64; lens.rows];
    lens.decode(&mut l);
    match p[0] {
        PLAIN if lens.rows == rows => Some(l.iter().map(|&x| x == 0).collect()),
        DICT => {
            let codes = piece(p, 40).filter(|c| c.rows == rows)?;
            let mut c = vec![0u32; rows];
            codes.decode(&mut c);
            c.iter().map(|&x| l.get(x as usize).map(|&n| n == 0)).collect()
        }
        _ => None,
    }
}

/// The values of the rows `sel` picks (in order), decoding only those: their bytes one after
/// the other and where each ends. OnPair decodes a value from its own codes, found by adding
/// token lengths. None when the payload is damaged.
pub fn decode_rows(p: &[u8], rows: usize, sel: &[usize]) -> Option<(Vec<u8>, Vec<usize>)> {
    if p.len() < HEAD || p.as_ptr() as usize % 64 != 0 {
        return None;
    }
    let (mode, packed) = (p[0], p[1]);
    let at = u32::from_le_bytes(p[8..12].try_into().unwrap()) as usize;
    let len = u32::from_le_bytes(p[12..16].try_into().unwrap()) as usize;
    let stored = p.get(at..at.checked_add(len)?)?;
    let lens = piece(p, 16)?;
    let ends = ends_of(&lens)?;
    let total = ends.last().copied().unwrap_or(0);
    // the value each picked row shows
    let vals: Vec<usize> = match mode {
        PLAIN if lens.rows == rows => sel.to_vec(),
        DICT => {
            let codes = piece(p, 40).filter(|c| c.rows == rows)?;
            let mut c = vec![0u32; rows];
            codes.decode(&mut c);
            sel.iter().map(|&i| c.get(i).map(|&x| x as usize)).collect::<Option<_>>()?
        }
        _ => return None,
    };
    if vals.iter().any(|&v| v >= ends.len()) {
        return None;
    }
    let start = |v: usize| if v == 0 { 0 } else { ends[v - 1] };
    let mut out = Vec::new();
    let mut oends = Vec::with_capacity(vals.len());
    match packed {
        0 if total == len => {
            for &v in &vals {
                out.extend_from_slice(&stored[start(v)..ends[v]]);
                oends.push(out.len());
            }
        }
        1 => {
            let tl = run(p, 64, 1)?;
            let mut offs = Vec::with_capacity(tl.len() + 1);
            offs.push(0u32);
            for &l in tl {
                offs.push(offs.last().unwrap() + l as u32);
            }
            let view = onpair::CompactDictionaryView::validate_safety(stored, &offs).ok()?;
            let codes = codes_of(run(p, 72, 2)?);
            let codes = &codes[..];
            if view.num_tokens() != tl.len() {
                return None;
            }
            // each value's first code
            let first = value_starts(p, &ends, codes, tl)?;
            let wide = view.to_wide();
            let want: usize = vals.iter().map(|&v| ends[v] - start(v)).sum();
            out.reserve(want + onpair::MAX_TOKEN_SIZE + onpair::DECOMPRESS_PADDING);
            for &v in &vals {
                let n = ends[v] - start(v);
                if out.capacity() - out.len() < n + onpair::MAX_TOKEN_SIZE + onpair::DECOMPRESS_PADDING {
                    out.reserve(n + onpair::MAX_TOKEN_SIZE + onpair::DECOMPRESS_PADDING);
                }
                let got = onpair::decompress_into(&codes[first[v] as usize..first[v + 1] as usize], wide.as_view(), out.spare_capacity_mut()).ok()?.len();
                if got != n {
                    return None;
                }
                // SAFETY: decompress_into wrote `got` bytes past the current length
                unsafe { out.set_len(out.len() + got) };
                oends.push(out.len());
            }
        }
        ZSTD => {
            let bytes = zstd::bulk::decompress(stored, total).ok()?;
            if bytes.len() != total {
                return None;
            }
            for &v in &vals {
                out.extend_from_slice(&bytes[start(v)..ends[v]]);
                oends.push(out.len());
            }
        }
        _ => return None,
    }
    Some((out, oends))
}

/// For tests: a block payload copied to an aligned address.
pub fn aligned(p: &[u8]) -> Aligned {
    Aligned::new(p)
}

#[cfg(test)]
mod tests {
    #[test]
    fn blocks_without_stored_code_counts_search_and_decode_the_same() {
        // enough repeated text for OnPair; DICT and PLAIN blocks
        let owned: Vec<String> = (0..20_000u64).map(|i| format!("http://site{}.example/{}/page?id={}", i % 37, i * 7919 % 1000, i)).collect();
        let few: Vec<String> = (0..20_000u64).map(|i| format!("phrase number {} of the google set", i % 300)).collect();
        for vals in [&owned, &few] {
            let v: Vec<&[u8]> = vals.iter().map(|s| s.as_bytes()).collect();
            let p = super::encode(&v);
            assert!(p[1] == 1 || p[1] == super::ZSTD, "compressed (got {})", p[1]);
            if p[1] == 1 {
                let mut old = p.clone();
                old[80..104].fill(0);
                let (pa, oa) = (super::aligned(&p), super::aligned(&old));
                let (p, old) = (pa.bytes(), oa.bytes());
                for pat in [&b"site3"[..], b"google", b"=19", b"zzz"] {
                    let want: Vec<bool> = v.iter().map(|x| memchr::memmem::find(x, pat).is_some()).collect();
                    assert_eq!(super::contains(p, v.len(), pat).unwrap(), want);
                    assert_eq!(super::contains(old, v.len(), pat).unwrap(), want);
                }
                let sel = [0usize, 5, 777, 19_999];
                let a = super::decode_rows(p, v.len(), &sel).unwrap();
                assert_eq!(a, super::decode_rows(old, v.len(), &sel).unwrap());
                let want: Vec<u8> = sel.iter().flat_map(|&i| v[i].iter().copied()).collect();
                assert_eq!(a.0, want);
            } else {
                // Verify ZSTD block also supports direct contains() and selective decode_rows()
                let pa = super::aligned(&p);
                let p = pa.bytes();
                for pat in [&b"site3"[..], b"google", b"=19", b"zzz"] {
                    let want: Vec<bool> = v.iter().map(|x| memchr::memmem::find(x, pat).is_some()).collect();
                    assert_eq!(super::contains(p, v.len(), pat).unwrap(), want);
                }
                let sel = [0usize, 5, 777, 19_999];
                let a = super::decode_rows(p, v.len(), &sel).unwrap();
                let want: Vec<u8> = sel.iter().flat_map(|&i| v[i].iter().copied()).collect();
                assert_eq!(a.0, want);
            }
        }
    }

    #[test]
    fn find_in_values_matches_a_search_of_each_value() {
        let vals: Vec<&[u8]> = vec![b"", b"goo", b"gle", b"google", b"xgooglex", b"", b"googoogle", b"g", b"oogle", b"google"];
        let mut bytes = Vec::new();
        let mut ends = Vec::new();
        for v in &vals {
            bytes.extend_from_slice(v);
            ends.push(bytes.len());
        }
        for pat in [&b"google"[..], b"goo", b"g", b"oog", b"e", b"zz", b"googlegoogle"] {
            let want: Vec<bool> = vals.iter().map(|v| memchr::memmem::find(v, pat).is_some()).collect();
            assert_eq!(super::find_in_values(&bytes, &ends, pat), want, "{:?}", std::str::from_utf8(pat));
        }
    }

    use super::*;

    fn check(values: Vec<Vec<u8>>, want_mode: Option<u8>, want_packed: Option<bool>) {
        let refs: Vec<&[u8]> = values.iter().map(|v| v.as_slice()).collect();
        let p = encode(&refs);
        if let Some(m) = want_mode {
            assert_eq!(p[0], m);
        }
        if let Some(f) = want_packed {
            assert_eq!(p[1] != 0, f);
        }
        let a = aligned(&p);
        let (bytes, ends) = decode(a.bytes(), refs.len()).expect("decodes").expand();
        let mut at = 0;
        for (v, &e) in refs.iter().zip(&ends) {
            assert_eq!(&bytes[at..e], *v);
            at = e;
        }
        assert_eq!(ends.len(), refs.len());
    }

    #[test]
    fn text_blocks_round_trip() {
        let urls: Vec<Vec<u8>> = (0..20_000).map(|i| format!("https://example.com/item/{}/page?id={}&ref=search", i % 997, i).into_bytes()).collect();
        check(urls, Some(PLAIN), Some(true));
        // repeated long values: a dictionary, though more than a quarter are distinct
        let pages: Vec<Vec<u8>> = (0..20_000).map(|i| format!("https://example.com/a/rather/long/path/to/page/{}", (i / 3) % 6000).into_bytes()).collect();
        check(pages, Some(DICT), Some(true));
        let few: Vec<Vec<u8>> = (0..30_000).map(|i| ["", "alpha", "beta gamma", "δέλτα"][i % 4].as_bytes().to_vec()).collect();
        check(few, Some(DICT), None);
        check(vec![b"one".to_vec()], None, Some(false));
        check(vec![Vec::new(); 100], None, Some(false));
        let random: Vec<Vec<u8>> = (0..5000u32).map(|i| i.wrapping_mul(2_654_435_761).to_le_bytes().to_vec()).collect();
        check(random, Some(PLAIN), None);
        // long values, past OnPair's 16-byte tokens
        let long: Vec<Vec<u8>> = (0..3000).map(|i| format!("{}-{}", "x".repeat(40 + i % 50), i).into_bytes()).collect();
        check(long, None, Some(true));
    }

    /// `LIKE` with `%` alone, the slow and simple way.
    fn regex_like(p: &str) -> impl Fn(&[u8]) -> bool {
        fn go(p: &[u8], v: &[u8]) -> bool {
            match p.split_first() {
                None => v.is_empty(),
                Some((b'%', rest)) => (0..=v.len()).any(|i| go(rest, &v[i..])),
                Some((c, rest)) => v.first() == Some(c) && go(rest, &v[1..]),
            }
        }
        let p = p.as_bytes().to_vec();
        move |v| go(&p, v)
    }

    #[test]
    fn substring_search_on_compressed_text_equals_decoding() {
        let mut x = 99u64;
        let mut rnd = move || { x ^= x << 13; x ^= x >> 7; x ^= x << 17; x };
        let words = ["google", "yandex", "mail", "news", "go", "ogle", "http://", ".ru/", "search?q=", "g"];
        let mk = |n: usize, distinct: usize, rnd: &mut dyn FnMut() -> u64| -> Vec<Vec<u8>> {
            let pool: Vec<Vec<u8>> = (0..distinct).map(|_| (0..rnd() % 9).flat_map(|_| words[(rnd() % 10) as usize].bytes().chain(std::iter::once(b'/'))).collect()).collect();
            (0..n).map(|_| pool[(rnd() % distinct as u64) as usize].clone()).collect()
        };
        for (n, distinct) in [(20_000, 15_000), (30_000, 300), (50, 50)] {
            let vals = mk(n, distinct, &mut rnd);
            let refs: Vec<&[u8]> = vals.iter().map(|v| v.as_slice()).collect();
            let p = encode(&refs);
            let a = aligned(&p);
            let sel: Vec<usize> = (0..n).filter(|i| i % 7 == 3 || *i == n - 1).collect();
            let (bytes, ends) = decode_rows(a.bytes(), n, &sel).expect("decodes");
            let mut start = 0;
            for (&i, &e) in sel.iter().zip(&ends) {
                assert_eq!(&bytes[start..e], &vals[i][..]);
                start = e;
            }
            assert_eq!(empty(a.bytes(), n).unwrap(), vals.iter().map(|v| v.is_empty()).collect::<Vec<_>>());
            for pat in [&b"google"[..], b"ogle/go", b"g", b"/news/mail/", b"zzz", b".ru/search?q="] {
                let got = contains(a.bytes(), n, pat).expect("searchable");
                let want: Vec<bool> = vals.iter().map(|v| v.windows(pat.len()).any(|w| w == pat)).collect();
                assert_eq!(got, want, "n {n} distinct {distinct} pattern {:?} mode {} packed {}", std::str::from_utf8(pat), p[0], p[1]);
            }
            // starts, ends, several texts in order (also overlapping ones), and equality
            let some = String::from_utf8(vals.iter().find(|v| v.len() > 20).unwrap().clone()).unwrap();
            let patterns = ["google%", "%google/", "%mail/%news/", "g%", "%/", "go/%go/", "g%g%g%g/", "%go%go%go%", "http:///%.ru//%", "%a%a", "zzz%", "%zzz", "mail/news/%", "%ogle/yandex/%/", "google/%google/"].map(String::from);
            for (text, eq) in patterns.into_iter().map(|p| (p, false)).chain([(some.clone(), true), (some[1..].to_string(), true), (format!("{}%", &some[..19]), false), (format!("%{}", &some[3..]), false)]) {
                let l = if eq { Like::equal(&text) } else { Like::new(&text) }.unwrap();
                let got = like(a.bytes(), n, &l).expect("searchable");
                let re = regex_like(&text);
                let want: Vec<bool> = vals.iter().map(|v| re(v)).collect();
                assert_eq!(got, want, "n {n} distinct {distinct} {text} mode {} packed {}", p[0], p[1]);
            }
            // (IN of two values, or a LIKE), and not another
            let (two, l) = (vals.iter().rev().find(|v| v.len() > 9).unwrap(), |p: &str| Test::Like(Like::new(p).unwrap()));
            let t = Test::All(vec![Test::Any(vec![Test::Like(Like::equal(&some).unwrap()), Test::Like(Like::equal(std::str::from_utf8(two).unwrap()).unwrap()), l("%yandex%"), l("go%/")]), Test::Not(Box::new(l("%mail%")))]);
            let (y, g, m) = (regex_like("%yandex%"), regex_like("go%/"), regex_like("%mail%"));
            let want: Vec<bool> = vals.iter().map(|v| (v[..] == *some.as_bytes() || v == two || y(v) || g(v)) && !m(v)).collect();
            assert_eq!(test(a.bytes(), n, &t).expect("searchable"), want, "n {n} distinct {distinct}");
        }
    }

    #[test]
    fn urls_compress_well() {
        let urls: Vec<Vec<u8>> = (0..20_000).map(|i| format!("https://www.example.com/catalog/item/{}/details?session={}&utm_source=search", i % 997, i * 7919).into_bytes()).collect();
        let refs: Vec<&[u8]> = urls.iter().map(|v| v.as_slice()).collect();
        let plain: usize = refs.iter().map(|v| v.len()).sum();
        let p = encode(&refs);
        assert!(p.len() * 3 < plain, "{plain} bytes stored in {}", p.len());
    }

    #[test]
    fn damaged_text_is_refused() {
        let vals: Vec<Vec<u8>> = (0..3000).map(|i| format!("value number {i}").into_bytes()).collect();
        let refs: Vec<&[u8]> = vals.iter().map(|v| v.as_slice()).collect();
        let p = encode(&refs);
        assert!(p[1] == 1 || p[1] == ZSTD, "compressed");
        let a = aligned(&p);
        assert!(decode(a.bytes(), refs.len()).is_some());
        assert!(decode(a.bytes(), refs.len() + 1).is_none(), "wrong row count");
        // any changed byte is refused or decodes to something else, never a panic
        for at in (0..p.len()).step_by(7) {
            let mut q = p.clone();
            q[at] ^= 0x5a;
            let _ = decode(aligned(&q).bytes(), refs.len());
        }
        let mut q = p.clone();
        q[12] ^= 0x40; // bytes length
        assert!(decode(aligned(&q).bytes(), refs.len()).is_none());
    }
}
