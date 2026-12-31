//! Work sharing between the partitions of one scan. Each partition starts with its own
//! contiguous share of the blocks, so its reads stay sequential; one that runs out takes the
//! back half of the largest share left (Blumofe and Leiserson's work stealing; Leis et al. 2014
//! for scans). With fixed shares everyone waits for the slowest: cores of different speeds, or
//! blocks a filter thins out, leave the others idle. DataFusion's file scans share whole files
//! the same way.
//!
//! Every block is read once per run of the plan, also when a plan node is executed again:
//! - work is only taken from partitions started in the same run (one executed alone reads its
//!   own share);
//! - a stream dropped early gives up its blocks: nobody takes them (the GROUP BY .. LIMIT path
//!   reads a few rows of partition 0, drops it, then runs every partition);
//! - a partition asked for again starts a new run if all streams of the last have ended;
//!   while some are still open, two runs cannot be told apart and new streams get fixed shares.
//! SPEEDYDB_SPB_SHARE=off: fixed shares.

use std::sync::{Arc, Mutex};

pub(super) type Unit = (usize, usize);

fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPB_SHARE").as_deref(), Ok("off") | Ok("0")))
}

#[derive(Debug)]
struct Share {
    units: Arc<Vec<Unit>>,
    /// units [lo, hi) are not yet taken
    lo: usize,
    hi: usize,
    started: bool,
}

#[derive(Debug, Default)]
struct Run {
    shares: Vec<Share>,
    /// streams not yet dropped
    open: usize,
    /// asked again for a partition while streams were open: fixed shares from then on
    again: bool,
}

impl Run {
    fn new(parts: &[Vec<Unit>]) -> Arc<Mutex<Run>> {
        let shares = parts.iter().map(|u| Share { units: Arc::new(u.clone()), lo: 0, hi: u.len(), started: false }).collect();
        Arc::new(Mutex::new(Run { shares, open: 0, again: false }))
    }
}

/// The latest run of one plan node.
#[derive(Debug, Default)]
pub(super) struct Shares(Mutex<Option<Arc<Mutex<Run>>>>);

impl Shares {
    /// Partition `p`'s blocks for one run over `parts`.
    pub(super) fn start(&self, parts: &[Vec<Unit>], p: usize) -> Take {
        self.start_with(parts, p, enabled())
    }

    /// `start`; `steal`: whether it takes over others' blocks.
    pub(super) fn start_with(&self, parts: &[Vec<Unit>], p: usize, steal: bool) -> Take {
        let mut last = self.0.lock().unwrap();
        let ended = last.as_ref().is_some_and(|r| {
            let r = r.lock().unwrap();
            r.open == 0 && (r.again || r.shares[p].started)
        });
        if ended {
            *last = None;
        }
        let home = last.get_or_insert_with(|| Run::new(parts)).clone();
        let mut r = home.lock().unwrap();
        r.open += 1;
        if r.again || r.shares[p].started {
            r.again = true;
            drop(r);
            return Take { run: Run::new(parts), home, p, steal: false };
        }
        r.shares[p].started = true;
        drop(r);
        Take { run: home.clone(), home, p, steal }
    }
}

/// One partition's side of a run.
pub(super) struct Take {
    /// where its blocks are: the shared run, or one of its own (fixed share)
    run: Arc<Mutex<Run>>,
    /// the run its end is counted in
    home: Arc<Mutex<Run>>,
    p: usize,
    steal: bool,
}

impl Drop for Take {
    fn drop(&mut self) {
        if let Ok(mut r) = self.run.lock() {
            let s = &mut r.shares[self.p];
            s.lo = s.hi;
        }
        if let Ok(mut r) = self.home.lock() {
            r.open -= 1;
        }
    }
}

impl Take {
    /// The next block: `units[i]`. The same `units` as before while the blocks follow on from
    /// the last one; others after taking over part of another partition's share.
    pub(super) fn next(&mut self) -> Option<(Arc<Vec<Unit>>, usize)> {
        let s = &mut self.run.lock().unwrap().shares;
        if s[self.p].lo == s[self.p].hi {
            if !self.steal {
                return None;
            }
            let v = s.iter_mut().filter(|v| v.started && v.lo < v.hi).max_by_key(|v| v.hi - v.lo)?;
            let mid = v.lo + (v.hi - v.lo) / 2;
            let units = Arc::new(v.units[mid..v.hi].to_vec());
            v.hi = mid;
            let me = &mut s[self.p];
            (me.lo, me.hi, me.units) = (0, units.len(), units);
        }
        let me = &mut s[self.p];
        me.lo += 1;
        Some((me.units.clone(), me.lo - 1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts(sizes: &[usize]) -> Vec<Vec<Unit>> {
        sizes.iter().enumerate().map(|(p, &n)| (0..n).map(|b| (p, b)).collect()).collect()
    }

    fn drain(t: &mut Take) -> Vec<Unit> {
        std::iter::from_fn(|| t.next().map(|(u, i)| u[i])).collect()
    }

    #[test]
    fn every_block_is_read_once_per_run() {
        let ps = parts(&[50, 0, 1, 200, 13]);
        let mut want: Vec<Unit> = ps.concat();
        want.sort_unstable();
        let shares = Shares::default();
        for _ in 0..50 {
            let takes: Vec<Take> = (0..ps.len()).map(|p| shares.start(&ps, p)).collect();
            let mut got: Vec<Unit> = std::thread::scope(|s| {
                let hs: Vec<_> = takes.into_iter().map(|mut t| s.spawn(move || drain(&mut t))).collect();
                hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
            });
            got.sort_unstable();
            assert_eq!(got, want);
        }
    }

    #[test]
    fn an_idle_partition_takes_the_back_half_of_the_largest_share() {
        let ps = parts(&[1, 4, 10]);
        let shares = Shares::default();
        let mut t: Vec<Take> = (0..3).map(|p| shares.start(&ps, p)).collect();
        assert_eq!(drain(&mut t[0])[..3], [(0, 0), (2, 5), (2, 6)]);
        // all taken by the first
        assert!(t[1].next().is_none() && t[2].next().is_none());
    }

    #[test]
    fn a_partition_run_alone_or_again_reads_its_own_share() {
        let ps = parts(&[3, 5]);
        let shares = Shares::default();
        // alone, again and again: the other partition never started, nothing is taken from it
        for _ in 0..20 {
            assert_eq!(drain(&mut shares.start(&ps, 0)), ps[0]);
        }
        // started late, in a run whose other partition has finished: still its whole share
        assert_eq!(drain(&mut shares.start(&ps, 1)), ps[1]);
    }

    #[test]
    fn a_run_after_an_abandoned_one_reads_every_block_once() {
        let ps = parts(&[6, 6, 6]);
        for order in [[0, 1, 2], [2, 1, 0], [1, 2, 0]] {
            let shares = Shares::default();
            let mut peek = shares.start(&ps, 0);
            peek.next().unwrap();
            drop(peek);
            let mut takes: Vec<Take> = order.iter().map(|&p| shares.start(&ps, p)).collect();
            let mut got: Vec<Unit> = takes.iter_mut().flat_map(drain).collect();
            got.sort_unstable();
            assert_eq!(got, ps.concat(), "{order:?}");
        }
    }

    #[test]
    fn overlapping_runs_each_read_every_block_once() {
        let ps = parts(&[4, 9]);
        let shares = Shares::default();
        let mut a0 = shares.start(&ps, 0);
        a0.next().unwrap();
        // the second run starts while the first is open and has not started partition 1
        let (mut b0, mut b1) = (shares.start(&ps, 0), shares.start(&ps, 1));
        let mut a1 = shares.start(&ps, 1);
        let mut b = [drain(&mut b0), drain(&mut b1)].concat();
        b.sort_unstable();
        assert_eq!(b, ps.concat());
        assert_eq!([drain(&mut a0), drain(&mut a1)].concat(), ps.concat()[1..]);
    }
}
