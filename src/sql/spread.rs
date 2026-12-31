// Spreads a filtered scan's rows over all cores before a partial aggregate.
//
// DataFusion splits a scan into byte ranges, one per partition, before it knows where the rows
// that pass the filter are. On data sorted by the filtered column (ClickBench's `CounterID = 62`
// on hits sorted by CounterID), all of them come out of one range: one partition does the whole
// partial aggregate (hashing string keys) while the others idle; Q38 ran 28 of its 51 ms on one
// core. A round-robin repartition between the scan and the partial aggregate hands its batches
// to every core. Only where the scan's predicate is on the column its files are sorted by (the
// first key of the order `import` recorded, `files::SORT_KEY_FILE`, noted here by `register`): that is when the matching
// rows cluster in one range. Filters on other columns match rows spread over every partition,
// where the shuffle is pure cost (ClickBench Q31 and Q36 took 20% longer with it). And only where
// the aggregate needs no input order. SPEEDYDB_SPREAD_SCANS=off turns it off.

use datafusion::common::Result;
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, Partitioning};
use std::sync::Arc;

#[derive(Debug, Default)]
pub struct SpreadFilteredScans;

pub fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPREAD_SCANS").as_deref(), Ok("off") | Ok("0")))
}

/// Plans where it was added (tests).
pub static SPREAD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Table directories whose parts are sorted, with the leading sort column.
static SORTED_DIRS: std::sync::Mutex<Vec<(String, String)>> = std::sync::Mutex::new(Vec::new());

/// The sorted directories noted, as matched against scans (tests, diagnostics).
pub fn sorted_dirs() -> Vec<(String, String)> {
    SORTED_DIRS.lock().unwrap().clone()
}

/// A directory as a scan lists its files: no leading '/', '/' separators, and lower case on
/// Windows (`C:\Users\X~1\t` is listed as `C:/Users/X~1/t`).
fn scan_form(path: &str) -> String {
    let s = path.replace('\\', "/");
    let s = s.trim_start_matches("//?/").trim_start_matches('/').trim_end_matches('/');
    if cfg!(windows) { s.to_lowercase() } else { s.to_string() }
}

/// `dir`'s parts are sorted by `column` first.
pub fn note_sort_key(dir: &std::path::Path, column: &str) {
    // (the path as given: the scan lists files under it, short 8.3 names and all)
    let d = format!("{}/", scan_form(&dir.to_string_lossy()));
    let mut v = SORTED_DIRS.lock().unwrap();
    v.retain(|(x, _)| *x != d);
    v.push((d, column.to_string()));
}

/// A scan of a sorted table directory whose pushed-down predicate tests the leading sort column.
pub fn filters_leading_sort_key(p: &Arc<dyn ExecutionPlan>) -> bool {
    is_filtered_scan(p)
}

fn is_filtered_scan(p: &Arc<dyn ExecutionPlan>) -> bool {
    if p.name() != "DataSourceExec" {
        return false;
    }
    let dirs = SORTED_DIRS.lock().unwrap();
    if dirs.is_empty() {
        return false;
    }
    let text = datafusion::physical_plan::displayable(p.as_ref()).one_line().to_string();
    let Some((files, pred)) = text.split_once("predicate") else { return false };
    let files = if cfg!(windows) { files.replace('\\', "/").to_lowercase() } else { files.to_string() };
    dirs.iter().any(|(d, col)| files.contains(d.as_str()) && pred.contains(&format!("{col}@")))
}

/// `p` below a partial aggregate: through filters and projections down to a filtered scan.
fn spread_below(p: Arc<dyn ExecutionPlan>, n: usize) -> Result<Arc<dyn ExecutionPlan>> {
    if is_filtered_scan(&p) {
        SPREAD.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Ok(Arc::new(RepartitionExec::try_new(p, Partitioning::RoundRobinBatch(n))?));
    }
    let through = p.downcast_ref::<FilterExec>().is_some() || p.downcast_ref::<ProjectionExec>().is_some() || p.name() == "CoalesceBatchesExec";
    if !through || p.children().len() != 1 || p.required_input_ordering().iter().any(|o| o.is_some()) {
        return Ok(p);
    }
    let child = spread_below(p.children()[0].clone(), n)?;
    if Arc::ptr_eq(&child, p.children()[0]) {
        return Ok(p);
    }
    p.with_new_children(vec![child])
}

fn rewrite(p: Arc<dyn ExecutionPlan>, n: usize) -> Result<Arc<dyn ExecutionPlan>> {
    let partial = p.downcast_ref::<AggregateExec>().is_some_and(|a| matches!(a.mode(), AggregateMode::Partial));
    let kids: Vec<Arc<dyn ExecutionPlan>> = p.children().into_iter().cloned().collect();
    if kids.is_empty() {
        return Ok(p);
    }
    let mut changed = false;
    let mut new_kids = Vec::with_capacity(kids.len());
    for k in kids {
        let nk = if partial && p.required_input_ordering().iter().all(|o| o.is_none()) && k.output_partitioning().partition_count() > 1 {
            spread_below(k.clone(), n)?
        } else {
            rewrite(k.clone(), n)?
        };
        changed |= !Arc::ptr_eq(&nk, &k);
        new_kids.push(nk);
    }
    if changed { p.with_new_children(new_kids) } else { Ok(p) }
}

impl PhysicalOptimizerRule for SpreadFilteredScans {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let n = config.execution.target_partitions;
        if !enabled() || n < 2 {
            return Ok(plan);
        }
        rewrite(plan, n)
    }

    fn name(&self) -> &str {
        "spread_filtered_scans"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
