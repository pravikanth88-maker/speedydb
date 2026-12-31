// Deep paging for the grid: rows `offset..offset+limit` of a general table in the order of one
// index column (time or a value column), at any offset, while rows keep arriving.
//
// The order is kept as two ascending runs, as the `.spdb` grid did with its base permutation and
// live runs:
// - the main run: a sort permutation (4 bytes a row) over the parts the table had when it was
//   built, cached per column (2 columns at most), reserved from the memory budget. Its keys are
//   not stored; they are read back through the decoded-block cache when needed (a binary search
//   reads about 30, a page reads `limit`).
// - the small run: the parts written since, and the tail, sorted per request (keys stored).
// The main run is rebuilt when one of its parts is gone (merged away) or the small run grows past
// a quarter of it.
//
// Equal keys are in storage order, main run first. Descending pages read the ascending order
// from the end, so ties come in reverse storage order there.

use super::budget::{budget, Reservation};
use super::index::{self, Hit};
use super::{GTable, Part, Snapshot};
use rayon::prelude::*;
use std::sync::Arc;

/// Order-preserving map of a time value to u64.
fn key_t(t: i64) -> u64 {
    (t as u64) ^ (1 << 63)
}

/// Order-preserving map of a value to u64 (total order; NaN, the index's NULL, last).
fn key_f(x: f64) -> u64 {
    if x.is_nan() {
        return u64::MAX;
    }
    let b = x.to_bits();
    if b >> 63 == 1 { !b } else { b | (1 << 63) }
}

/// Every key of rows `a..a+n` of a part, for column `col` (None: time).
fn part_keys(p: &Part, col: Option<usize>, a: u64, n: usize) -> Result<Vec<u64>, String> {
    Ok(match col {
        None => p.dash.read_t(a, n)?.into_iter().map(key_t).collect(),
        Some(j) => p.dash.read_v(j, a, n)?.into_iter().map(key_f).collect(),
    })
}

/// A sort permutation over a fixed list of parts.
pub struct MainRun {
    pub col: Option<usize>,
    parts: Vec<Arc<Part>>,
    /// First global row of each part, and the total at the end.
    starts: Vec<u64>,
    perm: Vec<u32>,
    _held: Reservation,
    pub build_ms: f64,
}

impl MainRun {
    fn len(&self) -> usize {
        self.perm.len()
    }

    /// (index into `parts`, row in that part) of position `i`.
    fn at(&self, i: usize) -> (usize, u64) {
        let id = self.perm[i] as u64;
        let p = self.starts.partition_point(|&s| s <= id) - 1;
        (p, id - self.starts[p])
    }

    fn key(&self, i: usize) -> Result<u64, String> {
        let (p, r) = self.at(i);
        Ok(part_keys(&self.parts[p], self.col, r, 1)?[0])
    }

    fn build(parts: Vec<Arc<Part>>, col: Option<usize>) -> Result<MainRun, String> {
        let clock = std::time::Instant::now();
        let mut starts = vec![0u64];
        for p in &parts {
            starts.push(starts.last().unwrap() + p.rows);
        }
        let n = *starts.last().unwrap();
        if n > u32::MAX as u64 {
            return Err(format!("the grid sorts at most {} rows; this table has {n}", u32::MAX));
        }
        let n = n as usize;
        // (key, row id) pairs while sorting, then 4 bytes a row are kept.
        let held = budget().reserve(n * 4);
        let _sorting = budget().reserve(n * 16);
        let mut pairs: Vec<(u64, u32)> = vec![(0, 0); n];
        // One job per granule of every part, each filling its own slice.
        let mut jobs: Vec<(usize, u64, usize)> = Vec::new();
        for (pi, p) in parts.iter().enumerate() {
            let mut a = 0u64;
            while a < p.rows {
                let len = (p.rows - a).min(index::GRANULE as u64) as usize;
                jobs.push((pi, a, len));
                a += len as u64;
            }
        }
        let mut slices: Vec<&mut [(u64, u32)]> = Vec::with_capacity(jobs.len());
        let mut rest: &mut [(u64, u32)] = &mut pairs;
        for &(_, _, len) in &jobs {
            let (s, r) = rest.split_at_mut(len);
            slices.push(s);
            rest = r;
        }
        jobs.par_iter().zip(slices.into_par_iter()).try_for_each(|(&(pi, a, len), out)| -> Result<(), String> {
            let keys = part_keys(&parts[pi], col, a, len)?;
            let base = (starts[pi] + a) as u32;
            for (i, (o, k)) in out.iter_mut().zip(keys).enumerate() {
                *o = (k, base + i as u32);
            }
            Ok(())
        })?;
        pairs.par_sort_unstable();
        let perm: Vec<u32> = pairs.par_iter().map(|p| p.1).collect();
        drop(pairs);
        Ok(MainRun { col, parts, starts, perm, _held: held, build_ms: clock.elapsed().as_secs_f64() * 1e3 })
    }
}

/// Cached main runs of one table (at most 2, as the `.spdb` grid's sort cache).
#[derive(Default)]
pub struct GridCache {
    runs: Vec<Arc<MainRun>>,
}

/// How a page was made (reported to the client).
pub struct PageInfo {
    pub total: u64,
    /// "cached", or "sorted" when the main run was (re)built for this page.
    pub backend: &'static str,
    pub main_rows: usize,
    pub small_rows: usize,
    pub build_ms: f64,
}

/// Rows `offset..offset+limit` (fewer at the end) in storage order: parts, then the tail.
pub fn page_storage(t: &GTable, snap: &Snapshot, offset: u64, limit: usize) -> Result<(u64, Vec<Hit>), String> {
    let view = snap.view();
    let total = snap.rows();
    let end = offset.saturating_add(limit as u64).min(total);
    let mut out = Vec::new();
    let mut i = offset;
    while i < end {
        // part (or the tail) holding row i
        let mut base = 0u64;
        let mut loc = None;
        for (pi, p) in snap.parts.iter().enumerate() {
            if i < base + p.rows {
                loc = Some((pi, i - base));
                break;
            }
            base += p.rows;
        }
        let (pi, r) = loc.unwrap_or((usize::MAX, i - base));
        out.push(index::locate(&view, pi, r, t.value_cols.len(), t.group_cols.len())?);
        i += 1;
    }
    Ok((total, out))
}

/// Rows `offset..offset+limit` in the order of `col` (None: time), ascending or descending.
pub fn page_sorted(t: &GTable, snap: &Snapshot, col: Option<usize>, desc: bool, offset: u64, limit: usize) -> Result<(Vec<Hit>, PageInfo), String> {
    let total = snap.rows();
    let pos_of = |p: &Arc<Part>| snap.parts.iter().position(|q| Arc::ptr_eq(p, q));
    // The cached main run of this column, if all its parts are still there.
    let cached = t.grid.lock().unwrap().runs.iter().find(|m| m.col == col).cloned();
    let mut backend = "cached";
    let main = match cached.filter(|m| m.parts.iter().all(|p| pos_of(p).is_some())) {
        Some(m) if (total - m.len() as u64) * 4 <= m.len() as u64 || total < 1 << 20 && (total - m.len() as u64) < 1 << 18 => m,
        _ => {
            backend = "sorted";
            let m = Arc::new(MainRun::build(snap.parts.clone(), col)?);
            let mut g = t.grid.lock().unwrap();
            g.runs.retain(|r| r.col != col);
            if g.runs.len() >= 2 {
                g.runs.remove(0);
            }
            g.runs.push(m.clone());
            m
        }
    };
    let main_pos: Vec<usize> = main.parts.iter().map(|p| pos_of(p).unwrap()).collect();
    // The small run: (key, part position in the snapshot or usize::MAX for the tail, row).
    let mut small: Vec<(u64, usize, u64)> = Vec::new();
    for (pi, p) in snap.parts.iter().enumerate() {
        if !main_pos.contains(&pi) {
            for (r, k) in part_keys(p, col, 0, p.rows as usize)?.into_iter().enumerate() {
                small.push((k, pi, r as u64));
            }
        }
    }
    let mut r = 0u64;
    for c in &snap.tail_idx {
        for i in 0..c.len() {
            let k = match col {
                None => key_t(c.t[i]),
                Some(j) => key_f(c.v[j][i]),
            };
            small.push((k, usize::MAX, r));
            r += 1;
        }
    }
    small.par_sort_unstable();
    let info = PageInfo { total, backend, main_rows: main.len(), small_rows: small.len(), build_ms: main.build_ms };
    // Ascending positions a..b; descending pages read the ascending order from the end.
    let end = offset.saturating_add(limit as u64).min(total) as usize;
    let start = (offset as usize).min(end);
    let (a, b) = if desc { (total as usize - end, total as usize - start) } else { (start, end) };
    // Split at a: the main run's rows ranked before a (rank of main[p] = p + small keys below it).
    let below = |k: u64| small.partition_point(|s| s.0 < k);
    let (mut lo, mut hi) = (0usize, main.len());
    while lo < hi {
        let mid = (lo + hi) / 2;
        if mid + below(main.key(mid)?) < a { lo = mid + 1 } else { hi = mid }
    }
    let (mut pm, mut ps) = (lo, a - lo);
    let mut refs: Vec<(usize, u64)> = Vec::with_capacity(b - a);
    let mut main_key = if pm < main.len() { Some(main.key(pm)?) } else { None };
    while refs.len() < b - a {
        let take_main = match (main_key, small.get(ps)) {
            (Some(k), Some(s)) => k <= s.0,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        if take_main {
            let (p, r) = main.at(pm);
            refs.push((main_pos[p], r));
            pm += 1;
            main_key = if pm < main.len() { Some(main.key(pm)?) } else { None };
        } else {
            refs.push((small[ps].1, small[ps].2));
            ps += 1;
        }
    }
    let view = snap.view();
    let mut out: Vec<Hit> = refs.into_iter().map(|(p, r)| index::locate(&view, p, r, t.value_cols.len(), t.group_cols.len())).collect::<Result<_, _>>()?;
    if desc {
        out.reverse();
    }
    Ok((out, info))
}
