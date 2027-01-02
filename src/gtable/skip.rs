//! Skip indexes on columns the table declares (`bloom c` / `ngram c` in table.spec): per granule
//! of a part file, a Bloom filter of the column's values (for `c = x`, `c IN (..)`) or of the
//! byte trigrams of its strings (for `c LIKE '%abc%'`). A granule whose filter lacks the value
//! cannot hold a matching row, so scans leave it out (see `sql::Pruning`). Built in the
//! background from the part's Vortex file and kept next to it (`<file>.c<col>.bloom|ngram`);
//! until a part has one, its granules are simply read.

use super::index::GRANULE;
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Kind {
    Bloom,
    Ngram,
}

impl Kind {
    fn ext(self) -> &'static str {
        match self {
            Kind::Bloom => "bloom",
            Kind::Ngram => "ngram",
        }
    }
}

const MAGIC: &[u8; 8] = b"SPSKIP1\0";
const K: u32 = 7;

/// A Bloom filter of 64-bit hashes (power-of-two bits, `K` probes by double hashing).
pub struct Bloom {
    bits: Vec<u64>,
}

impl Bloom {
    /// About 10 bits per item: ~1% false positives.
    fn for_items(n: usize) -> Self {
        let m = (n * 10).max(64).next_power_of_two();
        Bloom { bits: vec![0; m / 64] }
    }
    #[inline]
    fn probes(&self, h: u64) -> impl Iterator<Item = usize> + '_ {
        let mask = (self.bits.len() * 64 - 1) as u64;
        let h2 = mix64(h ^ 0x9e37_79b9_7f4a_7c15) | 1;
        (0..K as u64).map(move |i| (h.wrapping_add(i.wrapping_mul(h2)) & mask) as usize)
    }
    fn insert(&mut self, h: u64) {
        let p: Vec<usize> = self.probes(h).collect();
        for b in p {
            self.bits[b / 64] |= 1 << (b % 64);
        }
    }
    pub fn may_contain(&self, h: u64) -> bool {
        self.probes(h).all(|b| self.bits[b / 64] & (1 << (b % 64)) != 0)
    }
    pub fn bytes(&self) -> usize {
        self.bits.len() * 8
    }
}

/// One column's skip index for one part file: a filter per granule.
pub struct SkipCol {
    pub kind: Kind,
    pub granules: Vec<Bloom>,
}

impl SkipCol {
    pub fn bytes(&self) -> usize {
        self.granules.iter().map(Bloom::bytes).sum()
    }
}

#[inline]
fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[inline]
fn hash_bytes(b: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ b.len() as u64;
    let mut chunks = b.chunks_exact(8);
    for c in &mut chunks {
        h = mix64(h ^ u64::from_le_bytes(c.try_into().unwrap()));
    }
    let mut tail = [0u8; 8];
    tail[..chunks.remainder().len()].copy_from_slice(chunks.remainder());
    mix64(h ^ u64::from_le_bytes(tail))
}

#[inline]
fn trigram(a: u8, b: u8, c: u8) -> u64 {
    mix64(0x5eed ^ ((a as u64) << 16 | (b as u64) << 8 | c as u64))
}

/// Whether a column of this type can have the index.
pub fn supported(kind: Kind, dt: &DataType) -> bool {
    match kind {
        Kind::Ngram => matches!(dt, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View),
        Kind::Bloom => dt.is_integer() || matches!(dt, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Boolean | DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)),
    }
}

/// Each row's value hash (None for NULL): strings by their bytes, everything else as an i64.
fn value_hashes(a: &ArrayRef) -> Result<Vec<Option<u64>>, String> {
    Ok(match a.data_type() {
        DataType::Utf8 => a.as_string::<i32>().iter().map(|s| s.map(|s| hash_bytes(s.as_bytes()))).collect(),
        DataType::LargeUtf8 => a.as_string::<i64>().iter().map(|s| s.map(|s| hash_bytes(s.as_bytes()))).collect(),
        DataType::Utf8View => a.as_string_view().iter().map(|s| s.map(|s| hash_bytes(s.as_bytes()))).collect(),
        _ => {
            let i = cast(a, &DataType::Int64).map_err(|e| e.to_string())?;
            let i = i.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
            i.iter().map(|v| v.map(|v| hash_bytes(&v.to_le_bytes()))).collect()
        }
    })
}

/// The hash a stored value equal to `v` has in a column of type `dt` (None: cannot be equal to
/// any value, or the literal does not convert exactly).
pub fn literal_hash(v: &ScalarValue, dt: &DataType) -> Option<u64> {
    if v.is_null() {
        return None;
    }
    let c = v.cast_to(dt).ok()?;
    // the conversion must be exact (`int_col = 2.5` matches nothing, but stay out of it)
    if c.cast_to(&v.data_type()).ok()? != *v {
        return None;
    }
    let a = c.to_array().ok()?;
    value_hashes(&a).ok()?.first().copied().flatten()
}

/// Trigram hashes every match of `pattern` (LIKE, `%` and `_` wildcards, `\` escapes) contains;
/// empty when it has no literal run of three bytes.
pub fn like_trigrams(pattern: &str) -> Vec<u64> {
    let mut out = Vec::new();
    let mut run: Vec<u8> = Vec::new();
    let mut flush = |run: &mut Vec<u8>, out: &mut Vec<u64>| {
        for w in run.windows(3) {
            out.push(trigram(w[0], w[1], w[2]));
        }
        run.clear();
    };
    let mut it = pattern.bytes();
    while let Some(b) = it.next() {
        match b {
            b'%' | b'_' => flush(&mut run, &mut out),
            b'\\' => match it.next() {
                Some(e) => run.push(e),
                None => run.push(b),
            },
            _ => run.push(b),
        }
    }
    flush(&mut run, &mut out);
    out.sort_unstable();
    out.dedup();
    out
}

/// Builds the index from a part file's column, batches in file order.
pub struct Builder {
    kind: Kind,
    row: u64,
    cur: HashSet<u64>,
    granules: Vec<Bloom>,
}

impl Builder {
    pub fn new(kind: Kind) -> Self {
        Builder { kind, row: 0, cur: HashSet::new(), granules: Vec::new() }
    }
    fn seal(&mut self) {
        let mut b = Bloom::for_items(self.cur.len());
        for &h in &self.cur {
            b.insert(h);
        }
        self.granules.push(b);
        self.cur.clear();
    }
    pub fn push(&mut self, a: &ArrayRef) -> Result<(), String> {
        let hashes = match self.kind {
            Kind::Bloom => Some(value_hashes(a)?),
            Kind::Ngram => None,
        };
        let strs: Option<Vec<Option<&[u8]>>> = match (self.kind, a.data_type()) {
            (Kind::Bloom, _) => None,
            (_, DataType::Utf8) => Some(a.as_string::<i32>().iter().map(|s| s.map(str::as_bytes)).collect()),
            (_, DataType::LargeUtf8) => Some(a.as_string::<i64>().iter().map(|s| s.map(str::as_bytes)).collect()),
            (_, DataType::Utf8View) => Some(a.as_string_view().iter().map(|s| s.map(str::as_bytes)).collect()),
            (_, dt) => return Err(format!("ngram index on a {dt} column")),
        };
        for i in 0..a.len() {
            if self.row > 0 && self.row % GRANULE as u64 == 0 && self.granules.len() as u64 * (GRANULE as u64) < self.row {
                self.seal();
            }
            match (&hashes, &strs) {
                (Some(h), _) => {
                    if let Some(h) = h[i] {
                        self.cur.insert(h);
                    }
                }
                (_, Some(s)) => {
                    if let Some(s) = s[i] {
                        for w in s.windows(3) {
                            self.cur.insert(trigram(w[0], w[1], w[2]));
                        }
                    }
                }
                _ => {}
            }
            self.row += 1;
        }
        Ok(())
    }
    pub fn finish(mut self) -> (SkipCol, u64) {
        if self.row > self.granules.len() as u64 * GRANULE as u64 {
            self.seal();
        }
        (SkipCol { kind: self.kind, granules: self.granules }, self.row)
    }
}

/// Where a part file's index for column `col` lives.
pub fn side_path(file: &Path, col: usize, kind: Kind) -> PathBuf {
    let mut s = file.as_os_str().to_owned();
    s.push(format!(".c{col}.{}", kind.ext()));
    PathBuf::from(s)
}

/// Removes every skip index of a part file.
pub fn remove_for(file: &Path) {
    let (Some(dir), Some(name)) = (file.parent(), file.file_name()) else { return };
    let prefix = format!("{}.c", name.to_string_lossy());
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let n = e.file_name().to_string_lossy().to_string();
            if n.starts_with(&prefix) && (n.ends_with(".bloom") || n.ends_with(".ngram")) {
                let _ = crate::storage::disk::remove_file(e.path());
            }
        }
    }
}

pub fn save(path: &Path, c: &SkipCol, rows: u64) -> Result<(), String> {
    let mut b = Vec::with_capacity(c.bytes() + 64);
    b.extend_from_slice(MAGIC);
    b.push(c.kind as u8);
    b.extend_from_slice(&rows.to_le_bytes());
    b.extend_from_slice(&(c.granules.len() as u32).to_le_bytes());
    for g in &c.granules {
        b.extend_from_slice(&(g.bits.len() as u32).to_le_bytes());
        for w in &g.bits {
            b.extend_from_slice(&w.to_le_bytes());
        }
    }
    let tmp = path.with_extension("skip.tmp");
    std::fs::write(&tmp, &b).map_err(|e| format!("{}: {e}", tmp.display()))?;
    crate::storage::disk::rename(&tmp, path).map_err(|e| format!("{}: {e}", path.display()))
}

/// The index at `path`, if it is one for `rows` rows of this kind.
pub fn load(path: &Path, kind: Kind, rows: u64) -> Option<SkipCol> {
    let b = std::fs::read(path).ok()?;
    let mut at = 0usize;
    let mut take = |n: usize| -> Option<&[u8]> {
        let s = b.get(at..at + n)?;
        at += n;
        Some(s)
    };
    if take(8)? != MAGIC || take(1)?[0] != kind as u8 || u64::from_le_bytes(take(8)?.try_into().ok()?) != rows {
        return None;
    }
    let n = u32::from_le_bytes(take(4)?.try_into().ok()?) as usize;
    let mut granules = Vec::with_capacity(n);
    for _ in 0..n {
        let w = u32::from_le_bytes(take(4)?.try_into().ok()?) as usize;
        let bits = take(w * 8)?.chunks_exact(8).map(|c| u64::from_le_bytes(c.try_into().unwrap())).collect();
        granules.push(Bloom { bits });
    }
    Some(SkipCol { kind, granules })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::StringArray;
    use std::sync::Arc;

    #[test]
    fn bloom_has_no_false_negatives_and_few_false_positives() {
        let mut b = Bloom::for_items(10_000);
        for i in 0..10_000u64 {
            b.insert(hash_bytes(&i.to_le_bytes()));
        }
        assert!((0..10_000u64).all(|i| b.may_contain(hash_bytes(&i.to_le_bytes()))));
        let fp = (10_000..110_000u64).filter(|i| b.may_contain(hash_bytes(&i.to_le_bytes()))).count();
        assert!(fp < 2_000, "false positive rate {}%", fp as f64 / 1000.0);
    }

    #[test]
    fn like_patterns_give_the_trigrams_every_match_contains() {
        assert!(like_trigrams("%ab%").is_empty());
        assert_eq!(like_trigrams("%abcd%").len(), 2);
        assert_eq!(like_trigrams("%abc_def%"), { let mut v = vec![trigram(b'a', b'b', b'c'), trigram(b'd', b'e', b'f')]; v.sort_unstable(); v });
        assert_eq!(like_trigrams("a\\%b%"), vec![trigram(b'a', b'%', b'b')]);
        // every string LIKE the pattern has all its trigrams
        let a: ArrayRef = Arc::new(StringArray::from(vec![Some("xxgoogle.comyy"), None, Some("short")]));
        let mut bld = Builder::new(Kind::Ngram);
        bld.push(&a).unwrap();
        let (c, rows) = bld.finish();
        assert_eq!((rows, c.granules.len()), (3, 1));
        assert!(like_trigrams("%google%").iter().all(|&h| c.granules[0].may_contain(h)));
    }

    #[test]
    fn literal_hashes_equal_stored_hashes_across_types() {
        let a: ArrayRef = Arc::new(datafusion::arrow::array::Int16Array::from(vec![Some(7), None]));
        let h = value_hashes(&a).unwrap();
        assert_eq!(literal_hash(&ScalarValue::Int64(Some(7)), &DataType::Int16), h[0]);
        assert_eq!(literal_hash(&ScalarValue::Float64(Some(7.5)), &DataType::Int16), None);
        let s: ArrayRef = Arc::new(datafusion::arrow::array::StringViewArray::from(vec!["abc"]));
        assert_eq!(literal_hash(&ScalarValue::Utf8(Some("abc".into())), &DataType::Utf8View), value_hashes(&s).unwrap()[0]);
    }
}
