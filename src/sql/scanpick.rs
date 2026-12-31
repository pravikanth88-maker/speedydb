// Picks Vortex's scan executor per scan.
//
// Vortex has two: V1 (its default) and V2 (planner-driven). Measured on ClickBench, sorted
// hits, all 43 queries each way: V2 wins where little of the table survives, because it
// prunes with the top-k's dynamic bound (V1 leaves that bound to DataFusion's sort and reads
// every row) and has less overhead per kept zone. Q24-Q27 (filter, ORDER BY EventTime LIMIT 10)
// and Q37-Q43 (CounterID = 62) ran 20-55% faster. It loses on heavy scans: Q21 (COUNT with
// URL LIKE over every row) 2.3x slower, Q5 and Q18 25% slower. So V2 is chosen only for:
// - a scan right under a top-k sort (through projections, filters, coalescing, repartitions);
// - a scan of a sorted table filtered on its leading sort column (as `spread` decides).
// The default pushdown of dynamic filters ran before this rule, when every scan was V1 and took
// none, so it is run again over a plan where any scan changed. SPEEDYDB_VORTEX_SCAN=v1|v2
// forces one executor for every scan (measuring).

use datafusion::common::Result;
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::sort::SortExec;
use std::sync::Arc;
use vortex_datafusion::VortexSource;

#[derive(Debug, Default)]
pub struct PickVortexScan;

fn forced() -> Option<bool> {
    static F: std::sync::OnceLock<Option<bool>> = std::sync::OnceLock::new();
    *F.get_or_init(|| match std::env::var("SPEEDYDB_VORTEX_SCAN").as_deref() {
        Ok("v1") => Some(false),
        Ok("v2") => Some(true),
        _ => None,
    })
}

/// Plans where a scan was switched to V2 (tests).
pub static PICKED_V2: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// `p` as a DataSourceExec over Vortex files whose V2 setting is `want`, if it is not already.
fn with_v2(p: &Arc<dyn ExecutionPlan>, want: bool) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(ds) = p.downcast_ref::<DataSourceExec>() else { return Ok(None) };
    let Some(cfg) = ds.data_source().downcast_ref::<FileScanConfig>() else { return Ok(None) };
    let Some(vs) = cfg.file_source().as_ref().downcast_ref::<VortexSource>() else { return Ok(None) };
    if vs.options().scan_v2 == want {
        return Ok(None);
    }
    let mut opts = vs.options().clone();
    opts.scan_v2 = want;
    let src = Arc::new(vs.clone().with_options(opts));
    let c = datafusion::datasource::physical_plan::FileScanConfigBuilder::from(cfg.clone()).with_source(src).build();
    Ok(Some(DataSourceExec::from_data_source(c)))
}

/// Operators a top-k's bound passes through unchanged on its way to the scan.
fn passes_bound(p: &Arc<dyn ExecutionPlan>) -> bool {
    matches!(p.name(), "ProjectionExec" | "FilterExec" | "CoalesceBatchesExec" | "RepartitionExec" | "CoalescePartitionsExec")
}

fn rewrite(p: Arc<dyn ExecutionPlan>, under_topk: bool, changed: &mut bool) -> Result<Arc<dyn ExecutionPlan>> {
    let want = match forced() {
        Some(f) => f,
        None => under_topk || super::spread::filters_leading_sort_key(&p),
    };
    if let Some(n) = with_v2(&p, want)? {
        *changed = true;
        return Ok(n);
    }
    let topk_here = p.downcast_ref::<SortExec>().is_some_and(|s| s.fetch().is_some());
    let child_under = topk_here || (under_topk && passes_bound(&p));
    let kids: Vec<Arc<dyn ExecutionPlan>> = p.children().into_iter().cloned().collect();
    if kids.is_empty() {
        return Ok(p);
    }
    let mut any = false;
    let mut new_kids = Vec::with_capacity(kids.len());
    for k in kids {
        let nk = rewrite(k.clone(), child_under, changed)?;
        any |= !Arc::ptr_eq(&nk, &k);
        new_kids.push(nk);
    }
    #[allow(deprecated)]
    if any { p.with_new_children(new_kids) } else { Ok(p) }
}

impl PhysicalOptimizerRule for PickVortexScan {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let mut changed = false;
        let plan = rewrite(plan, false, &mut changed)?;
        if !changed {
            return Ok(plan);
        }
        PICKED_V2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        FilterPushdown::new_post_optimization().optimize(plan, config)
    }

    fn name(&self) -> &str {
        "pick_vortex_scan"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
