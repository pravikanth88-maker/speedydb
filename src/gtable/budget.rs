// One memory budget for the background work of all general tables: flushes, compactions,
// merges, imports (through DataFusion's memory pool) and the decoded-block cache of the .dash
// indexes. Without it each of these sized itself and several at once could add up past RAM (two
// fold workers reached 6.3 GB).
//
// SQL queries share it too (`BudgetPool::for_queries`): one cap for the whole process, where
// there used to be a query pool of 75% of RAM next to a background budget of 50%, which could
// promise 125% of RAM between them. Queries may not take the last `background_floor()` of
// the cap, so folds keep room to run while heavy queries hold memory (ingest is not stalled).
//
// `SPEEDYDB_MEMORY_MB` sets the cap (default 75% of RAM; DuckDB's single limit is 80%). Jobs
// `reserve` what they will hold; when the cap is reached the block cache shrinks first, then
// reservations wait. A reservation larger than the whole cap is granted when nothing
// else holds memory, so one big job can always run alone. Commits never reserve: ingest is
// bounded by the tail limit and slowed by backpressure, not blocked here.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

use datafusion::execution::memory_pool::{FairSpillPool, GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};

pub struct Budget {
    cap: usize,
    used: Mutex<usize>,
    freed: Condvar,
    /// Highest `used` + cache seen (for tests and /metrics).
    pub peak: AtomicUsize,
    /// Reservations that had to wait.
    pub waits: AtomicUsize,
}

/// Memory held by a job; given back when dropped.
pub struct Reservation {
    bytes: usize,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            budget().give(self.bytes);
        }
    }
}

/// The machine's (or container's) memory; 16 GB only where it can't be read.
pub fn ram_bytes() -> usize {
    crate::metrics::total_memory_mb().map_or(16 << 30, |mb| (mb as usize) << 20)
}

/// What one GROUP BY or COUNT(DISTINCT) of ours may hold before DataFusion (which can spill)
/// gets the query: 4 GB, or half the budget on smaller machines.
pub fn group_memory() -> usize {
    (budget().cap() / 2).min(4 << 30)
}

pub fn budget() -> &'static Budget {
    static B: OnceLock<Budget> = OnceLock::new();
    B.get_or_init(|| {
        let cap = std::env::var("SPEEDYDB_MEMORY_MB").ok().and_then(|v| v.parse::<usize>().ok()).map(|mb| mb << 20).unwrap_or(ram_bytes() / 4 * 3);
        Budget::new(cap)
    })
}

impl Budget {
    pub fn new(cap: usize) -> Self {
        Budget { cap: cap.max(64 << 20), used: Mutex::new(0), freed: Condvar::new(), peak: AtomicUsize::new(0), waits: AtomicUsize::new(0) }
    }

    pub fn cap(&self) -> usize {
        self.cap
    }

    /// Bytes reserved by jobs now (the block cache not included).
    pub fn used(&self) -> usize {
        *self.used.lock().unwrap()
    }

    /// Room for `bytes` more, shrinking the block cache if that makes room. Called with `used`.
    fn fits(&self, used: usize, bytes: usize) -> bool {
        if used + bytes > self.cap {
            return false;
        }
        let cache = super::index::block_cache_bytes();
        if used + bytes + cache > self.cap {
            super::index::block_cache_shrink_to(self.cap - used - bytes);
        }
        self.peak.fetch_max(used + bytes + super::index::block_cache_bytes(), Ordering::Relaxed);
        true
    }

    /// Takes `bytes` if they fit now.
    pub fn try_reserve(&self, bytes: usize) -> Option<Reservation> {
        self.try_reserve_leaving(bytes, 0)
    }

    /// Takes `bytes` if they fit now with `leave` bytes of the cap still free afterwards.
    pub fn try_reserve_leaving(&self, bytes: usize, leave: usize) -> Option<Reservation> {
        let mut used = self.used.lock().unwrap();
        if !self.fits(*used, bytes.saturating_add(leave)) {
            return None;
        }
        *used += bytes;
        Some(Reservation { bytes })
    }

    /// Takes `bytes`, waiting for other jobs to give memory back. Granted at once when nothing
    /// is reserved (a job larger than the cap runs alone).
    pub fn reserve(&self, bytes: usize) -> Reservation {
        let mut used = self.used.lock().unwrap();
        let mut waited = false;
        while *used > 0 && !self.fits(*used, bytes) {
            waited = true;
            used = self.freed.wait_timeout(used, Duration::from_millis(100)).unwrap().0;
        }
        if *used == 0 {
            self.fits(0, bytes.min(self.cap));
        }
        if waited {
            self.waits.fetch_add(1, Ordering::Relaxed);
        }
        *used += bytes;
        Reservation { bytes }
    }

    /// Takes `bytes` whatever the cap (memory already allocated, e.g. DataFusion's `grow`).
    fn force(&self, bytes: usize) {
        let mut used = self.used.lock().unwrap();
        *used += bytes;
        self.peak.fetch_max(*used, Ordering::Relaxed);
    }

    fn give(&self, bytes: usize) {
        let mut used = self.used.lock().unwrap();
        *used = used.saturating_sub(bytes);
        drop(used);
        self.freed.notify_all();
    }
}

/// Part of the cap queries leave free for background work (folds, merges): a quarter of the
/// cap, at most 2 GB (`SPEEDYDB_BACKGROUND_FLOOR_MB`).
pub fn background_floor() -> usize {
    static F: OnceLock<usize> = OnceLock::new();
    *F.get_or_init(|| std::env::var("SPEEDYDB_BACKGROUND_FLOOR_MB").ok().and_then(|v| v.parse::<usize>().ok()).map(|mb| mb << 20).unwrap_or((budget().cap() / 4).min(2 << 30)))
}

/// DataFusion memory pool over the budget: every byte its consumers hold is also taken from
/// the budget, so a query, merge or import spills (or fails) instead of pushing the process
/// past the cap.
#[derive(Debug)]
pub struct BudgetPool {
    inner: Box<dyn MemoryPool>,
    /// Bytes of the budget this pool leaves free (queries leave the background floor).
    leave: usize,
}

impl BudgetPool {
    /// Consumers share `limit` fairly (as `FairSpillPool`): merges and imports.
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(BudgetPool { inner: Box::new(FairSpillPool::new(limit)), leave: 0 })
    }

    /// For SQL queries: first come, first served up to `limit` (as DataFusion's own
    /// `with_memory_limit`: a fair share per consumer would make every partition of a large
    /// GROUP BY spill at 1/cores of the pool), and never into the background floor.
    pub fn for_queries(limit: usize) -> Arc<Self> {
        Arc::new(BudgetPool { inner: Box::new(GreedyMemoryPool::new(limit)), leave: background_floor() })
    }
}

impl std::fmt::Display for BudgetPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "speedydb_budget({} of {} MB in use)", budget().used() >> 20, budget().cap() >> 20)
    }
}

impl MemoryPool for BudgetPool {
    fn name(&self) -> &str {
        "speedydb_budget"
    }
    fn register(&self, c: &MemoryConsumer) {
        self.inner.register(c)
    }
    fn unregister(&self, c: &MemoryConsumer) {
        self.inner.unregister(c)
    }
    fn grow(&self, r: &MemoryReservation, additional: usize) {
        self.inner.grow(r, additional);
        budget().force(additional);
    }
    fn shrink(&self, r: &MemoryReservation, shrink: usize) {
        self.inner.shrink(r, shrink);
        budget().give(shrink);
    }
    fn try_grow(&self, r: &MemoryReservation, additional: usize) -> datafusion::error::Result<()> {
        self.inner.try_grow(r, additional)?;
        match budget().try_reserve_leaving(additional, self.leave) {
            Some(res) => {
                // The pool's reservation now owns these bytes; `shrink` gives them back.
                std::mem::forget(res);
                Ok(())
            }
            None => {
                self.inner.shrink(r, additional);
                Err(datafusion::error::DataFusionError::ResourcesExhausted(format!(
                    "memory budget: {} MB of {} MB in use",
                    budget().used() >> 20,
                    budget().cap() >> 20
                )))
            }
        }
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserve_waits_until_memory_is_given_back() {
        let b = Arc::new(Budget::new(100 << 20));
        let first = b.try_reserve(80 << 20).expect("fits");
        assert!(b.try_reserve(40 << 20).is_none());
        let b2 = b.clone();
        let t = std::thread::spawn(move || {
            let r = b2.reserve(40 << 20);
            r.bytes
        });
        std::thread::sleep(Duration::from_millis(150));
        assert!(!t.is_finished(), "a reservation past the cap must wait");
        // `first` belongs to budget() on drop; give back through `b` by hand for this local one.
        std::mem::forget(first);
        b.give(80 << 20);
        assert_eq!(t.join().unwrap(), 40 << 20);
        assert_eq!(b.used(), 40 << 20);
    }

    #[test]
    fn oversized_reservation_runs_alone() {
        let b = Budget::new(64 << 20);
        let r = b.reserve(200 << 20);
        assert_eq!(b.used(), 200 << 20);
        std::mem::forget(r);
    }
}
