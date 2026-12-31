// GROUP BY on integer keys, adaptive radix aggregation (R5).
//
// DataFusion's hash aggregation spends most of a high-cardinality integer GROUP BY hashing into
// tables far larger than the CPU caches (ClickBench Q16, GROUP BY UserID: ~17M groups). Here each
// input thread collapses runs of equal keys (sorted data repeats them), aggregates into a small
// local table (16K groups, cache-sized), and once that table fills while keys barely repeat,
// scatters (key, rows, partial states) into 512 partitions by hash instead. Each partition is
// then aggregated alone, in parallel, in a table that stays in cache. Few groups never leave the
// local tables; many groups never thrash one big table. See docs/ARCHITECTURE.md §10.1.
//
// Keys are integers (one: a u64; two to four: packed in 128 bits) or, when any key is a string,
// up to four integer and string keys encoded as bytes (integers 8 bytes, strings a 4-byte length
// and their bytes) in arenas, with the same local table, scatter and partitions.
//
// Integer keys (Phase 3 step 1, after a hand-written probe over SPB showed the limits): entries
// are fixed-size structs (key, rows, states; 8-byte states where no argument can be NULL), keys
// are packed a column at a time, partitions grow in chunks that never move, a partition whose
// table would pass 512 KB is split by further hash bits before it is aggregated, and under
// `ORDER BY COUNT(..) LIMIT k` each partition hands on only its own top k.
//
// Handles an Aggregate with
//   - group expressions: up to four keys (columns or expressions, integer or string), plus any
//     expressions over only the key columns (`GROUP BY ClientIP, ClientIP - 1`: grouped by
//     ClientIP, the rest computed after);
//   - aggregates: COUNT(*), COUNT(x), SUM(x), AVG(x), and MIN(x)/MAX(x) of integers, x a
//     numeric column or expression (no DISTINCT, FILTER or ORDER BY);
// over any input but general tables (their index answers grouped aggregates). Gives the query
// back (None) for anything else, a NULL key, an integer SUM out of i64, or past the memory cap,
// and DataFusion runs it as it is. SPEEDYDB_INTGROUP=off turns it off.

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray};
use std::hash::BuildHasher;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::Column;
use datafusion::datasource::{provider_as_source, MemTable};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::prelude::{DataFrame, SessionContext};
use futures::StreamExt;
use hashbrown::HashTable;
use rayon::prelude::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Queries answered here (tests).
pub static ANSWERED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Held by tests that group here, so those that watch `ANSWERED` see only their own queries.
#[cfg(test)]
pub static TESTING: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_INTGROUP").as_deref(), Ok("off") | Ok("0")))
}

/// Per-engine settings (SqlEngine::intgroup).
pub struct Settings {
    /// Two to four integer keys packed in 128 bits: on unless SPEEDYDB_INTGROUP_TWO_KEYS=off.
    /// Measured on hits, warm, 27 December 2026: Q31 (SearchEngineID, ClientIP) 462 ms against
    /// DataFusion's 965, Q32 (WatchID, ClientIP, 13M rows) 712 against ~900.
    pub two_keys: std::sync::atomic::AtomicBool,
    /// Inputs known (from statistics) to have fewer rows go to DataFusion: grouping them costs
    /// little either way, and its plans are cached while ours are not. Not tuned.
    pub min_rows: AtomicUsize,
    /// Keys with strings (bytes path): on unless SPEEDYDB_INTGROUP_STRINGS=off.
    pub strings: std::sync::atomic::AtomicBool,
    /// Keys with strings: queries expected (from a sample) to have fewer entries than this go to
    /// DataFusion. Measured on hits, best of 4 to 8: at about 25M entries and more (Q17, Q18)
    /// this path is 7-12% faster; grouping 1-6M texts it is 10-30% slower, in between equal.
    pub min_text_entries: AtomicUsize,
    /// Groups a thread's local table holds before it decides between aggregating locally (keys
    /// repeat) and scattering to the partitions (they don't). `speedydb tune` may change it.
    pub local_groups: AtomicUsize,
    /// Radix partitions (a power of two). `speedydb tune` may change it.
    pub partitions: AtomicUsize,
}

/// `Settings` as one query uses them.
#[derive(Clone, Copy)]
struct Limits {
    min_rows: usize,
    min_text_entries: usize,
    local: usize,
    bits: u32,
}

impl Settings {
    fn limits(&self) -> Limits {
        Limits { min_rows: self.min_rows.load(Ordering::Relaxed), min_text_entries: self.min_text_entries.load(Ordering::Relaxed), local: self.local_groups.load(Ordering::Relaxed), bits: self.partitions.load(Ordering::Relaxed).ilog2().max(1) }
    }
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            two_keys: std::sync::atomic::AtomicBool::new(!matches!(std::env::var("SPEEDYDB_INTGROUP_TWO_KEYS").as_deref(), Ok("off") | Ok("0"))),
            min_rows: AtomicUsize::new(1_000_000),
            strings: std::sync::atomic::AtomicBool::new(!matches!(std::env::var("SPEEDYDB_INTGROUP_STRINGS").as_deref(), Ok("off") | Ok("0"))),
            min_text_entries: AtomicUsize::new(16_000_000),
            local_groups: AtomicUsize::new(crate::tune::settings().local_groups),
            partitions: AtomicUsize::new(crate::tune::settings().partitions),
        }
    }
}

fn mem_cap() -> usize {
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| std::env::var("SPEEDYDB_INTGROUP_MEMORY_MB").ok().and_then(|v| v.parse::<usize>().ok()).map_or_else(crate::gtable::budget::group_memory, |mb| mb << 20))
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

/// What the aggregate asks for: the keys, the derived group expressions, the aggregates.
struct Shape {
    /// Keys (1 to 4): group expressions that are columns, or expressions not derived from those
    /// columns alone (computed in the input).
    keys: Vec<Expr>,
    /// Each aggregate: kind and argument (None for COUNT(*)).
    aggs: Vec<(Kind, Option<Expr>)>,
}

fn shape(a: &Aggregate) -> Option<Shape> {
    if a.group_expr.is_empty() || a.group_expr.iter().any(|g| matches!(g, Expr::GroupingSet(_))) {
        return None;
    }
    let cols: Vec<Column> = a.group_expr.iter().filter_map(|g| if let Expr::Column(c) = g { Some(c.clone()) } else { None }).collect();
    let mut keys: Vec<Expr> = Vec::new();
    for g in &a.group_expr {
        if matches!(g, Expr::Column(_)) {
            keys.push(g.clone());
            continue;
        }
        // other group expressions: deterministic, no aggregate inside; derived when they use
        // only key columns, otherwise keys themselves
        let mut agg_inside = false;
        g.apply(|e| {
            agg_inside |= matches!(e, Expr::AggregateFunction(_) | Expr::WindowFunction(_) | Expr::ScalarSubquery(_) | Expr::GroupingSet(_));
            Ok(TreeNodeRecursion::Continue)
        })
        .ok()?;
        if agg_inside || g.is_volatile() {
            return None;
        }
        if !g.column_refs().iter().all(|c| cols.iter().any(|k| k == *c)) && !keys.contains(g) {
            keys.push(g.clone());
        }
    }
    if keys.is_empty() || keys.len() > 4 {
        return None;
    }
    let mut aggs = Vec::new();
    for e in &a.aggr_expr {
        let e = if let Expr::Alias(al) = e { al.expr.as_ref() } else { e };
        let Expr::AggregateFunction(AggregateFunction { func, params }) = e else { return None };
        if params.distinct || params.filter.is_some() || !params.order_by.is_empty() || params.args.len() != 1 {
            return None;
        }
        let arg = params.args[0].clone();
        let kind = match func.name() {
            "count" if matches!(arg, Expr::Literal(ref v, _) if !v.is_null()) => Kind::CountStar,
            "count" => Kind::Count,
            "sum" => Kind::Sum,
            "avg" => Kind::Avg,
            "min" => Kind::Min,
            "max" => Kind::Max,
            _ => return None,
        };
        aggs.push((kind, (kind != Kind::CountStar).then_some(arg)));
    }
    Some(Shape { keys, aggs })
}

fn over_general_table(p: &LogicalPlan) -> bool {
    p.exists(|n| {
        Ok(match n {
            LogicalPlan::TableScan(s) => datafusion::datasource::source_as_provider(&s.source).is_ok_and(|p| p.downcast_ref::<crate::gtable::sql::GTableProvider>().is_some()),
            _ => false,
        })
    })
    .unwrap_or(true)
}

/// Whether the keys are columns of one SPB table that have few values together.
fn few_groups(a: &Aggregate, sh: &Shape) -> bool {
    let Some(mut names) = sh.keys.iter().map(|k| if let Expr::Column(c) = k { Some(c.name.clone()) } else { None }).collect::<Option<Vec<_>>>() else { return false };
    let mut p = a.input.as_ref();
    loop {
        match p {
            LogicalPlan::Filter(f) => p = &f.input,
            LogicalPlan::SubqueryAlias(s) => p = &s.input,
            LogicalPlan::Projection(pr) => {
                for n in &mut names {
                    let Some(i) = pr.schema.fields().iter().position(|f| f.name() == n) else { return false };
                    let mut e = &pr.expr[i];
                    while let Expr::Alias(al) = e {
                        e = &al.expr;
                    }
                    let Expr::Column(c) = e else { return false };
                    *n = c.name.clone();
                }
                p = &pr.input;
            }
            LogicalPlan::TableScan(s) => {
                let names: Vec<&str> = names.iter().map(|n| n.as_str()).collect();
                return datafusion::datasource::source_as_provider(&s.source).is_ok_and(|p| {
                    // (a table with codes of its texts reads through the plain one)
                    let p = p.downcast_ref::<super::codes::CodedTable>().map_or(&p, |c| &c.plain);
                    p.downcast_ref::<crate::spb::table::SpbTable>().is_some_and(|t| crate::spb::groups::few(t, &names))
                });
            }
            _ => return false,
        }
    }
}

fn matching(plan: &LogicalPlan) -> Option<Aggregate> {
    let mut found = None;
    plan.apply(|n| {
        if let LogicalPlan::Aggregate(a) = n {
            if shape(a).is_some() && !over_general_table(&a.input) {
                found = Some(a.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .ok()?;
    found
}

fn is_int(t: &DataType) -> bool {
    matches!(t, DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32)
}

fn is_str(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8)
}

fn is_num(t: &DataType) -> bool {
    is_int(t) || matches!(t, DataType::Float32 | DataType::Float64)
}

/// How an aggregate adds up: from its kind and whether its argument is added as f64.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Ak {
    Star,
    Count,
    ISum,
    FSum,
    IMin,
    IMax,
}

fn ak(k: Kind, float: bool) -> Ak {
    match (k, float) {
        (Kind::CountStar, _) => Ak::Star,
        (Kind::Count, _) => Ak::Count,
        (Kind::Sum | Kind::Avg, false) => Ak::ISum,
        (Kind::Sum | Kind::Avg, true) => Ak::FSum,
        (Kind::Min, _) => Ak::IMin,
        (Kind::Max, _) => Ak::IMax,
    }
}

/// One aggregate's partial state in 16 bytes: an integer sum or extreme, or a float sum, as
/// bits (`v`), and the non-null values counted (`n`; 0: no value, so MIN/MAX/SUM are NULL;
/// negative: an integer sum overflowed i64 somewhere, and DataFusion answers the query).
#[derive(Clone, Copy, Default)]
struct P {
    v: u64,
    n: i64,
}

const OVERFLOW: i64 = i64::MIN;

impl P {
    #[inline]
    fn i(&self) -> i64 {
        self.v as i64
    }
    #[inline]
    fn f(&self) -> f64 {
        f64::from_bits(self.v)
    }
    #[inline]
    fn int(v: i64) -> P {
        P { v: v as u64, n: 1 }
    }
    #[inline]
    fn merge(&mut self, o: &P, a: Ak) {
        match a {
            Ak::Star => {}
            Ak::Count => self.n += o.n,
            Ak::ISum => {
                if self.n < 0 || o.n < 0 {
                    self.n = OVERFLOW;
                    return;
                }
                match self.i().checked_add(o.i()) {
                    Some(x) => {
                        self.v = x as u64;
                        self.n += o.n;
                    }
                    None => self.n = OVERFLOW,
                }
            }
            Ak::FSum => {
                self.v = (self.f() + o.f()).to_bits();
                self.n += o.n;
            }
            Ak::IMin | Ak::IMax => {
                if o.n > 0 {
                    let x = if self.n == 0 { o.i() } else if a == Ak::IMin { self.i().min(o.i()) } else { self.i().max(o.i()) };
                    self.v = x as u64;
                    self.n += o.n;
                }
            }
        }
    }
}

/// Bits of an integer key's type, and whether it is signed.
type Width = (u32, bool);

fn width(t: &DataType) -> Width {
    match t {
        DataType::Int8 => (8, true),
        DataType::Int16 => (16, true),
        DataType::Int32 => (32, true),
        DataType::UInt8 => (8, false),
        DataType::UInt16 => (16, false),
        DataType::UInt32 => (32, false),
        _ => (64, true),
    }
}

/// A packed group key: one integer column (u64), or up to four of 128 bits together (u128).
trait Key: Copy + Eq + Default + Send + Sync + 'static {
    /// `k` with the next key column's value `v` (of `bits` bits) added.
    fn fold(k: Self, v: i64, bits: u32) -> Self;
    /// The keys' values, one per width.
    fn unpack(self, w: &[Width], out: &mut [i64; 4]);
    fn hash(self) -> u64;
}

#[inline]
fn mix(k: u64) -> u64 {
    // murmur3 fmix64: every output bit depends on every input bit
    let mut h = k;
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ceb9fe1a85ec53);
    h ^ (h >> 33)
}

impl Key for u64 {
    #[inline]
    fn fold(_: Self, v: i64, _: u32) -> Self {
        v as u64
    }
    fn unpack(self, _: &[Width], out: &mut [i64; 4]) {
        out[0] = self as i64;
    }
    #[inline]
    fn hash(self) -> u64 {
        mix(self)
    }
}

impl Key for u128 {
    #[inline]
    fn fold(k: Self, v: i64, b: u32) -> Self {
        // the value's low bits: all of it, as its type has no more
        (k << b) | (v as u64 & (u64::MAX >> (64 - b))) as u128
    }
    fn unpack(mut self, w: &[Width], out: &mut [i64; 4]) {
        for (o, &(b, signed)) in out.iter_mut().zip(w).rev() {
            let up = (self as u64) << (64 - b);
            *o = if signed { up as i64 >> (64 - b) } else { (up >> (64 - b)) as i64 };
            self >>= b;
        }
    }
    #[inline]
    fn hash(self) -> u64 {
        mix((self >> 64) as u64 ^ mix(self as u64))
    }
}

/// 128 bits as two u64: aligned to 8 bytes, so an entry with no states takes 24 bytes (a u128
/// aligns to 16 and pads it to 32: a third more memory written per entry).
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
struct K2 {
    hi: u64,
    lo: u64,
}

impl K2 {
    #[inline]
    fn get(self) -> u128 {
        ((self.hi as u128) << 64) | self.lo as u128
    }
    #[inline]
    fn of(x: u128) -> K2 {
        K2 { hi: (x >> 64) as u64, lo: x as u64 }
    }
}

impl Key for K2 {
    #[inline]
    fn fold(k: Self, v: i64, b: u32) -> Self {
        K2::of(<u128 as Key>::fold(k.get(), v, b))
    }
    fn unpack(self, w: &[Width], out: &mut [i64; 4]) {
        self.get().unpack(w, out)
    }
    #[inline]
    fn hash(self) -> u64 {
        mix(self.hi ^ mix(self.lo))
    }
}

/// Time spent building output columns (debug).
static COLS_NS: AtomicUsize = AtomicUsize::new(0);

/// Aggregate states an entry holds, at most this many.
const MAX_STATES: usize = 8;

/// A fixed number of aggregate states: `[P; N]` (16 bytes each), or `[V; N]` (8 bytes) when no
/// argument can be NULL and no integer sum can pass the i64 range (integers of 32 bits or
/// fewer: a group would need 2^31 rows; checked at the end).
trait States: Copy + Send + Sync + 'static {
    const N: usize;
    const NARROW: bool;
    fn empty() -> Self;
    /// From a run's partial states (`aks`: how each adds up).
    fn of(ps: &[P], aks: &[Ak]) -> Self;
    fn merge(&mut self, o: &Self, aks: &[Ak]);
    /// State `a` as a `P`, for a group of `rows` rows.
    fn get(&self, a: usize, rows: u64, ak: Ak) -> P;
}

impl<const N: usize> States for [P; N] {
    const N: usize = N;
    const NARROW: bool = false;
    fn empty() -> Self {
        [P::default(); N]
    }
    #[inline]
    fn of(ps: &[P], _: &[Ak]) -> Self {
        std::array::from_fn(|a| ps[a])
    }
    #[inline]
    fn merge(&mut self, o: &Self, aks: &[Ak]) {
        for a in 0..N {
            self[a].merge(&o[a], aks[a]);
        }
    }
    fn get(&self, a: usize, _: u64, _: Ak) -> P {
        self[a]
    }
}

/// An 8-byte state of an argument with no NULLs: a sum, extreme or count (the value count is
/// the group's rows).
#[derive(Clone, Copy, Default)]
struct V(u64);

impl<const N: usize> States for [V; N] {
    const N: usize = N;
    const NARROW: bool = true;
    fn empty() -> Self {
        [V(0); N]
    }
    #[inline]
    fn of(ps: &[P], aks: &[Ak]) -> Self {
        std::array::from_fn(|a| V(if aks[a] == Ak::Count { ps[a].n as u64 } else { ps[a].v }))
    }
    #[inline]
    fn merge(&mut self, o: &Self, aks: &[Ak]) {
        for a in 0..N {
            let (x, y) = (self[a].0, o[a].0);
            self[a].0 = match aks[a] {
                Ak::Star => x,
                Ak::Count => x + y,
                Ak::ISum => (x as i64).wrapping_add(y as i64) as u64,
                Ak::FSum => (f64::from_bits(x) + f64::from_bits(y)).to_bits(),
                Ak::IMin => (x as i64).min(y as i64) as u64,
                Ak::IMax => (x as i64).max(y as i64) as u64,
            };
        }
    }
    fn get(&self, a: usize, rows: u64, ak: Ak) -> P {
        match ak {
            Ak::Count => P { v: 0, n: self[a].0 as i64 },
            _ => P { v: self[a].0, n: rows as i64 },
        }
    }
}

/// One group's entry: packed key, rows, the partial states (unused ones stay empty). Fixed
/// size, so a move is a few stores (variable-length state slices cost a `memcpy` call each).
#[derive(Clone, Copy)]
struct E<K: Key, S: States> {
    k: K,
    /// rows; 0 marks a free table slot (an entry always has at least one row)
    n: u64,
    st: S,
}

impl<K: Key, S: States> Default for E<K, S> {
    fn default() -> Self {
        E { k: K::default(), n: 0, st: S::empty() }
    }
}

impl<K: Key, S: States> E<K, S> {
    #[inline]
    fn merge(&mut self, o: &Self, aks: &[Ak]) {
        self.n += o.n;
        self.st.merge(&o.st, aks);
    }
}

/// Open addressing (linear probing) over fixed entries, sized at twice the groups it may hold.
/// Only the slots used are visited when it empties, so a big table costs nothing to reuse.
struct OTab<K: Key, S: States> {
    slots: Vec<E<K, S>>,
    used: Vec<u32>,
    /// entries added since the last clear (to tell how much the keys repeat)
    adds: usize,
}

impl<K: Key, S: States> OTab<K, S> {
    fn new() -> Self {
        OTab { slots: Vec::new(), used: Vec::new(), adds: 0 }
    }
    /// Room for `groups` groups at half load (the slots kept if already that big).
    fn reserve(&mut self, groups: usize) {
        let cap = (groups * 2).next_power_of_two().max(16);
        if self.slots.len() < cap {
            self.slots = vec![E::default(); cap];
        }
    }
    fn len(&self) -> usize {
        self.used.len()
    }
    fn bytes(&self) -> usize {
        self.slots.capacity() * std::mem::size_of::<E<K, S>>() + self.used.capacity() * 4
    }
    /// Adds entry `e` (hash `h`). false (nothing added): its key is new and the table already
    /// holds `cap` groups.
    #[inline]
    fn add(&mut self, e: &E<K, S>, h: u64, aks: &[Ak], cap: usize) -> bool {
        // the low hash bits: the partitions use the high ones
        let mask = self.slots.len() - 1;
        let mut i = h as usize & mask;
        loop {
            // SAFETY: i <= mask < slots.len()
            let s = unsafe { self.slots.get_unchecked_mut(i) };
            if s.n == 0 {
                if self.used.len() >= cap {
                    return false;
                }
                *s = *e;
                self.used.push(i as u32);
                break;
            }
            if s.k == e.k {
                s.merge(e, aks);
                break;
            }
            i = (i + 1) & mask;
        }
        self.adds += 1;
        true
    }
    /// Calls `f` with each group, then empties the table.
    fn drain(&mut self, mut f: impl FnMut(&E<K, S>)) {
        for &i in &self.used {
            let s = &mut self.slots[i as usize];
            f(s);
            s.n = 0;
        }
        self.used.clear();
        self.adds = 0;
    }
}

/// A batch's aggregate argument, as plain values in buffers kept between batches (fresh
/// buffers per batch cost page faults: zeroed pages were 6% of a GROUP BY's time).
#[derive(Default)]
struct ArgBuf {
    ints: Vec<i64>,
    floats: Vec<f64>,
    nulls: Option<datafusion::arrow::buffer::NullBuffer>,
}

/// `a`'s values as i64 into `out` (integers of any width; anything else cast).
fn to_i64(a: &dyn Array, out: &mut Vec<i64>) -> datafusion::error::Result<()> {
    use datafusion::arrow::datatypes::*;
    out.clear();
    macro_rules! take {
        ($t:ty) => {
            out.extend(a.as_primitive::<$t>().values().iter().map(|&x| x as i64))
        };
    }
    match a.data_type() {
        DataType::Int8 => take!(Int8Type),
        DataType::Int16 => take!(Int16Type),
        DataType::Int32 => take!(Int32Type),
        DataType::Int64 => out.extend_from_slice(a.as_primitive::<Int64Type>().values()),
        DataType::UInt8 => take!(UInt8Type),
        DataType::UInt16 => take!(UInt16Type),
        DataType::UInt32 => take!(UInt32Type),
        _ => out.extend_from_slice(cast(a, &DataType::Int64)?.as_primitive::<Int64Type>().values()),
    }
    Ok(())
}

fn to_f64(a: &dyn Array, out: &mut Vec<f64>) -> datafusion::error::Result<()> {
    use datafusion::arrow::datatypes::*;
    out.clear();
    match a.data_type() {
        DataType::Float64 => out.extend_from_slice(a.as_primitive::<Float64Type>().values()),
        DataType::Float32 => out.extend(a.as_primitive::<Float32Type>().values().iter().map(|&x| x as f64)),
        _ => out.extend_from_slice(cast(a, &DataType::Float64)?.as_primitive::<Float64Type>().values()),
    }
    Ok(())
}

/// The integer sum, minimum or maximum of a run without NULLs.
#[inline]
fn whole_run(v: &[i64], ak: Ak) -> P {
    if let [x] = v {
        return P::int(*x);
    }
    let n = v.len() as i64;
    let x = match ak {
        Ak::IMin => v.iter().copied().min(),
        Ak::IMax => v.iter().copied().max(),
        _ => {
            // every value's magnitude is at most `bits`: no sum of them can overflow when
            // `bits * n` does not
            let (sum, bits) = v.iter().fold((0i64, 0i64), |(s, b), &x| (s.wrapping_add(x), b | (x ^ (x >> 63))));
            if bits.checked_add(1).and_then(|b| b.checked_mul(n)).is_none() {
                let mut p = P::default();
                v.iter().for_each(|&x| p.merge(&P::int(x), Ak::ISum));
                return p;
            }
            Some(sum)
        }
    };
    x.map_or(P::default(), |x| P { v: x as u64, n })
}

/// The partial state of each run (`starts`: run starts, then the end) of one argument, into
/// `out` at `a`.
fn run_partials(arg: &ArgBuf, ak: Ak, starts: &[u32], out: &mut [P], stride: usize, a: usize) {
    let valid = |r: usize| arg.nulls.as_ref().is_none_or(|n| n.is_valid(r));
    let runs = starts.len() - 1;
    match ak {
        Ak::Star => {}
        Ak::Count => {
            for r in 0..runs {
                let (s, e) = (starts[r] as usize, starts[r + 1] as usize);
                let n = if arg.nulls.is_none() { e - s } else { (s..e).filter(|&i| valid(i)).count() };
                out[r * stride + a] =P { v: 0, n: n as i64 };
            }
        }
        Ak::FSum => {
            let v = &arg.floats;
            for r in 0..runs {
                let (s, e) = (starts[r] as usize, starts[r + 1] as usize);
                let mut p = P::default();
                for i in s..e {
                    if valid(i) {
                        p.v = (p.f() + v[i]).to_bits();
                        p.n += 1;
                    }
                }
                out[r * stride + a] =p;
            }
        }
        // without NULLs: one plain loop over each run
        Ak::ISum | Ak::IMin | Ak::IMax if arg.nulls.is_none() => {
            for r in 0..runs {
                out[r * stride + a] = whole_run(&arg.ints[starts[r] as usize..starts[r + 1] as usize], ak);
            }
        }
        Ak::ISum | Ak::IMin | Ak::IMax => {
            let v = &arg.ints;
            for r in 0..runs {
                let (s, e) = (starts[r] as usize, starts[r + 1] as usize);
                let mut p = P::default();
                for i in s..e {
                    if valid(i) {
                        p.merge(&P::int(v[i]), ak);
                    }
                }
                out[r * stride + a] = p;
            }
        }
    }
}

/// A partition's entries in chunks that never move: a chunk is full before the next is made
/// (64 entries, doubling up to 8,192), so the entries are written once (a growing vector
/// copies them on every regrowth: 8% of a GROUP BY's time) and memory follows the entries.
struct Chunks<T> {
    full: Vec<Vec<T>>,
    cur: Vec<T>,
    len: usize,
}

impl<T: Copy> Chunks<T> {
    fn new() -> Self {
        Chunks { full: Vec::new(), cur: Vec::new(), len: 0 }
    }
    #[inline]
    fn push(&mut self, x: T) {
        if self.cur.len() == self.cur.capacity() {
            self.grow();
        }
        self.cur.push(x);
        self.len += 1;
    }
    #[cold]
    fn grow(&mut self) {
        let cap = (self.cur.capacity() * 2).clamp(64, 8192);
        let full = std::mem::replace(&mut self.cur, Vec::with_capacity(cap));
        if !full.is_empty() {
            self.full.push(full);
        }
    }
    fn len(&self) -> usize {
        self.len
    }
    fn iter(&self) -> impl Iterator<Item = &T> {
        self.full.iter().flatten().chain(self.cur.iter())
    }
}

/// The keys of a batch's rows, packed, into `keys`. false: a NULL key.
/// A batch in cache-sized pieces (zero-copy slices), for work that makes several passes over
/// a batch's columns (keys packed, runs found, states worked out, entries placed): a 64K-row
/// SPB block is 512 KB a column, as large as a core's L2 cache, and each pass would read it
/// from memory again. MonetDB/X100 (Boncz et al., CIDR 2005) and DuckDB (2,048) keep vectors
/// in cache for this reason. SPEEDYDB_GROUP_BATCH_ROWS: rows a piece, 0 for whole batches.
pub(crate) fn pieces(b: &RecordBatch) -> Pieces<'_> {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    let per = *N.get_or_init(|| std::env::var("SPEEDYDB_GROUP_BATCH_ROWS").ok().and_then(|v| v.parse().ok()).unwrap_or(8192));
    Pieces { b, per: if per == 0 { usize::MAX } else { per }, at: 0 }
}

pub(crate) struct Pieces<'a> {
    b: &'a RecordBatch,
    per: usize,
    at: usize,
}

impl Iterator for Pieces<'_> {
    type Item = RecordBatch;
    fn next(&mut self) -> Option<RecordBatch> {
        let n = self.b.num_rows();
        if self.at >= n {
            return None;
        }
        let len = self.per.min(n - self.at);
        let r = if self.at == 0 && len == n { self.b.clone() } else { self.b.slice(self.at, len) };
        self.at += len;
        Some(r)
    }
}

impl Pieces<'_> {
    /// `f` on each piece until one gives false (or an error).
    pub(crate) fn all_ok(self, mut f: impl FnMut(RecordBatch) -> datafusion::error::Result<bool>) -> datafusion::error::Result<bool> {
        for b in self {
            if !f(b)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

fn pack_keys<K: Key>(b: &RecordBatch, nk: usize, keys: &mut Vec<K>, kval: &mut Vec<i64>) -> datafusion::error::Result<bool> {
    keys.clear();
    keys.resize(b.num_rows(), K::default());
    for i in 0..nk {
        let c = b.column(i);
        if c.null_count() > 0 {
            return Ok(false);
        }
        let bits = width(c.data_type()).0;
        to_i64(c.as_ref(), kval)?;
        for (k, &v) in keys.iter_mut().zip(kval.iter()) {
            *k = K::fold(*k, v, bits);
        }
    }
    Ok(true)
}

/// One input thread's work: a local table first; scattered entries once the keys stop
/// repeating.
struct IWorker<K: Key, S: States> {
    tab: OTab<K, S>,
    bufs: Vec<Chunks<E<K, S>>>,
    lim: Limits,
    direct: bool,
    aks: [Ak; MAX_STATES],
    /// the states for (real) aggregates
    na: usize,
    // buffers kept between batches
    keys: Vec<K>,
    kval: Vec<i64>,
    args: Vec<ArgBuf>,
    starts: Vec<u32>,
    ps: Vec<P>,
    /// `GROUP BY .. LIMIT k` (no ORDER BY): only these keys are grouped
    only: Option<Arc<Vec<K>>>,
}

impl<K: Key, S: States> IWorker<K, S> {
    #[inline]
    fn scatter(&mut self, e: &E<K, S>, h: u64) {
        // SAFETY: the top `bits` bits index the 1 << bits partitions
        unsafe { self.bufs.get_unchecked_mut((h >> (64 - self.lim.bits)) as usize) }.push(*e);
    }
    #[inline]
    fn put(&mut self, e: &E<K, S>) {
        let h = e.k.hash();
        if self.direct {
            self.scatter(e, h);
            return;
        }
        if self.tab.add(e, h, &self.aks, self.lim.local) {
            return;
        }
        // full: keys that barely repeat (under 2 adds a group) go straight to the partitions
        // from now on; repeating ones keep the emptied local table
        let repeat = self.tab.adds as f64 / self.tab.len().max(1) as f64;
        self.flush_tab();
        if repeat < 2.0 {
            self.direct = true;
            self.scatter(e, h);
        } else {
            self.tab.add(e, h, &self.aks, self.lim.local);
        }
    }
    fn flush_tab(&mut self) {
        let mut tab = std::mem::replace(&mut self.tab, OTab::new());
        tab.drain(|e| self.scatter(e, e.k.hash()));
        self.tab = tab;
    }
}

impl<K: Key, S: States> Grouper for IWorker<K, S> {
    type Keys = Vec<K>;
    fn collect_keys(b: &RecordBatch, nk: usize, k: usize, keys: &mut Vec<K>) -> datafusion::error::Result<Option<bool>> {
        let (mut ks, mut kv) = (Vec::new(), Vec::new());
        if !pack_keys(b, nk, &mut ks, &mut kv)? {
            return Ok(None);
        }
        for (i, &x) in ks.iter().enumerate() {
            if keys.len() >= k {
                break;
            }
            if (i == 0 || ks[i - 1] != x) && !keys.contains(&x) {
                keys.push(x);
            }
        }
        Ok(Some(keys.len() >= k))
    }
    fn restrict(&mut self, keys: Arc<Vec<K>>) {
        self.only = Some(keys);
    }
    type Shared = ();
    fn shared(_: usize) -> Arc<()> {
        Arc::new(())
    }
    fn new(aks: Arc<Vec<Ak>>, _: Arc<()>, lim: Limits) -> Self {
        assert!(aks.len() <= S::N);
        let mut a = [Ak::Star; MAX_STATES];
        a[..aks.len()].copy_from_slice(&aks);
        let mut tab = OTab::new();
        tab.reserve(lim.local);
        IWorker { tab, bufs: (0..1 << lim.bits).map(|_| Chunks::new()).collect(), lim, direct: false, aks: a, na: aks.len(), keys: Vec::new(), kval: Vec::new(), args: Vec::new(), starts: Vec::new(), ps: Vec::new(), only: None }
    }
    fn entries(&self) -> usize {
        self.tab.len() + self.bufs.iter().map(Chunks::len).sum::<usize>()
    }
    fn entry_bytes(&self) -> usize {
        self.entries() * std::mem::size_of::<E<K, S>>()
    }
    /// Keys packed a column at a time, runs of equal keys found, each run's partial states
    /// worked out an aggregate at a time, then one entry per run.
    fn add(&mut self, b: &RecordBatch, nk: usize, kinds: &[(Kind, bool)]) -> datafusion::error::Result<bool> {
        let n = b.num_rows();
        if n == 0 {
            return Ok(true);
        }
        if !pack_keys(b, nk, &mut self.keys, &mut self.kval)? {
            return Ok(false);
        }
        // the arguments (all but COUNT(*), in order)
        if self.args.len() < self.na {
            self.args.resize_with(self.na, ArgBuf::default);
        }
        let mut c = nk;
        let mut ai = 0;
        for &(k, float) in kinds {
            if k == Kind::CountStar {
                continue;
            }
            let col = b.column(c);
            c += 1;
            let arg = &mut self.args[ai];
            arg.nulls = col.logical_nulls().filter(|n| n.null_count() > 0);
            if S::NARROW && arg.nulls.is_some() {
                // the schema said no NULLs: DataFusion answers
                return Ok(false);
            }
            match self.aks[ai] {
                Ak::Count => {}
                _ if float => to_f64(col.as_ref(), &mut arg.floats)?,
                _ => to_i64(col.as_ref(), &mut arg.ints)?,
            }
            ai += 1;
        }
        // runs of equal keys
        self.starts.clear();
        self.starts.push(0);
        for i in 1..n {
            if self.keys[i] != self.keys[i - 1] {
                self.starts.push(i as u32);
            }
        }
        self.starts.push(n as u32);
        let runs = self.starts.len() - 1;
        self.ps.clear();
        self.ps.resize(runs * S::N, P::default());
        for a in 0..self.na {
            run_partials(&self.args[a], self.aks[a], &self.starts, &mut self.ps, S::N, a);
        }
        for r in 0..runs {
            let s = self.starts[r] as usize;
            if let Some(o) = &self.only
                && !o.contains(&self.keys[s])
            {
                continue;
            }
            let e = E { k: self.keys[s], n: (self.starts[r + 1] as usize - s) as u64, st: S::of(&self.ps[r * S::N..(r + 1) * S::N], &self.aks) };
            self.put(&e);
        }
        Ok(true)
    }
    /// The entries' bytes (what grows with the input): the local table's slots and the
    /// per-batch buffers are a fixed 1-2 MB a thread, and counted as entries they would make a
    /// projection from the first rows wrong 50-fold.
    fn bytes(&self) -> usize {
        let e = std::mem::size_of::<E<K, S>>();
        (self.tab.len() + self.bufs.iter().map(Chunks::len).sum::<usize>()) * e
    }
    fn flush(&mut self) {
        self.flush_tab();
    }
    fn direct(&self) -> bool {
        self.direct
    }
    fn merge(all: Vec<Self>, kinds: &[(Kind, bool)], _aks: &[Ak], schema: &Arc<Schema>, key_types: &[DataType], topk: Option<TopK>) -> datafusion::error::Result<Option<Vec<RecordBatch>>> {
        imerge(all, kinds, schema, key_types, topk)
    }
}

/// Bytes of a table that stays in a core's own cache (L2): a partition whose table would be
/// bigger is first split by further hash bits into pieces that fit.
fn piece_bytes() -> usize {
    static B: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *B.get_or_init(|| std::env::var("SPEEDYDB_INTGROUP_PIECE_KB").ok().and_then(|v| v.parse::<usize>().ok()).map_or_else(crate::tune::l2_bytes, |kb| kb << 10))
}

/// The partitions aggregated in parallel, one batch each, with one table and one set of
/// buffers per thread, reused from partition to partition (fresh ones per partition cost page
/// faults and regrowth copies). None: an integer SUM out of the i64 range.
fn imerge<K: Key, S: States>(all: Vec<IWorker<K, S>>, kinds: &[(Kind, bool)], schema: &Arc<Schema>, key_types: &[DataType], topk: Option<TopK>) -> datafusion::error::Result<Option<Vec<RecordBatch>>> {
    let Some(first) = all.first() else { return Ok(Some(Vec::new())) };
    let (aks, bits, parts) = (first.aks, first.lim.bits, first.bufs.len());
    // groups a piece's table holds at half load
    let piece = (piece_bytes() / 2 / std::mem::size_of::<E<K, S>>()).max(1024);
    let next = AtomicUsize::new(0);
    let threads = rayon::current_num_threads().min(parts).max(1);
    let out: Vec<Vec<datafusion::error::Result<Option<RecordBatch>>>> = (0..threads)
        .into_par_iter()
        .map(|_| {
            let (mut tab, mut pieces, mut groups) = (OTab::<K, S>::new(), Vec::<Vec<E<K, S>>>::new(), Vec::<E<K, S>>::new());
            let mut res = Vec::new();
            loop {
                let p = next.fetch_add(1, Ordering::Relaxed);
                if p >= parts {
                    break;
                }
                let n: usize = all.iter().map(|w| w.bufs[p].len()).sum();
                if n == 0 {
                    continue;
                }
                groups.clear();
                if n <= piece {
                    aggregate(&mut tab, all.iter().flat_map(|w| w.bufs[p].iter()), n, &aks, &mut groups);
                } else {
                    let sbits = (n / piece + 1).next_power_of_two().trailing_zeros().min(64 - bits);
                    pieces.resize_with(1 << sbits, Vec::new);
                    for pc in pieces.iter_mut() {
                        pc.clear();
                        pc.reserve((n >> sbits) + (n >> (sbits + 3)) + 64);
                    }
                    for w in &all {
                        for e in w.bufs[p].iter() {
                            let s = ((e.k.hash() << bits) >> (64 - sbits)) as usize;
                            // SAFETY: s < 1 << sbits
                            unsafe { pieces.get_unchecked_mut(s) }.push(*e);
                        }
                    }
                    for pc in pieces[..1 << sbits].iter() {
                        if !pc.is_empty() {
                            aggregate(&mut tab, pc.iter(), pc.len(), &aks, &mut groups);
                            // keep the groups few as they come (a piece's top k is enough)
                            if let Some(t) = topk
                                && groups.len() > 4 * t.k.max(1024)
                            {
                                t.keep(&mut groups);
                            }
                        }
                    }
                }
                if let Some(t) = topk {
                    t.keep(&mut groups);
                }
                let tc = std::time::Instant::now();
                res.push(ecolumns(&groups, &aks, kinds, key_types, schema));
                COLS_NS.fetch_add(tc.elapsed().as_nanos() as usize, Ordering::Relaxed);
            }
            res
        })
        .collect();
    drop(all);
    let mut batches = Vec::with_capacity(parts);
    for b in out.into_iter().flatten() {
        match b? {
            Some(b) => batches.push(b),
            None => return Ok(None),
        }
    }
    Ok(Some(batches))
}

/// `src` (`n` entries) aggregated in `tab`, the groups appended to `groups`.
fn aggregate<'a, K: Key, S: States>(tab: &mut OTab<K, S>, src: impl Iterator<Item = &'a E<K, S>>, n: usize, aks: &[Ak], groups: &mut Vec<E<K, S>>) {
    tab.reserve(n);
    for e in src {
        tab.add(e, e.k.hash(), aks, usize::MAX);
    }
    tab.drain(|g| groups.push(*g));
}

/// Groups as a batch. None: an integer SUM out of the i64 range.
fn ecolumns<K: Key, S: States>(g: &[E<K, S>], aks: &[Ak], kinds: &[(Kind, bool)], key_types: &[DataType], schema: &Arc<Schema>) -> datafusion::error::Result<Option<RecordBatch>> {
    let nk = key_types.len();
    let widths: Vec<Width> = key_types.iter().map(width).collect();
    let mut vals: Vec<Vec<i64>> = (0..nk).map(|_| Vec::with_capacity(g.len())).collect();
    let mut one = [0i64; 4];
    for e in g {
        e.k.unpack(&widths, &mut one);
        vals.iter_mut().zip(one).for_each(|(v, x)| v.push(x));
    }
    let mut cols: Vec<ArrayRef> = vals.into_iter().zip(key_types).map(|(v, t)| cast(&(Arc::new(Int64Array::from(v)) as ArrayRef), t)).collect::<Result<_, _>>()?;
    let rows: Vec<u64> = g.iter().map(|e| e.n).collect();
    // 8-byte sums wrap past i64 only in groups of 2^31 rows or more: DataFusion answers those
    if S::NARROW && aks.contains(&Ak::ISum) && g.iter().any(|e| e.n >= 1 << 31) {
        return Ok(None);
    }
    let st: Vec<P> = g.iter().flat_map(|e| (0..S::N).map(move |a| e.st.get(a, e.n, aks[a]))).collect();
    match agg_columns(&rows, &st, S::N, nk, kinds, schema)? {
        Some(a) => cols.extend(a),
        None => return Ok(None),
    }
    Ok(Some(RecordBatch::try_new(schema.clone(), cols)?))
}


/// A batch's argument columns, ready to add.
enum Arg {
    Int(Int64Array),
    Float(Float64Array),
}

/// A batch's aggregate argument columns (after the `nk` keys), one per aggregate with a state
/// (all but COUNT(*), which is the group's row count).
fn args_of(b: &RecordBatch, nk: usize, kinds: &[(Kind, bool)]) -> datafusion::error::Result<Vec<Arg>> {
    let mut args = Vec::with_capacity(kinds.len());
    let mut c = nk;
    for &(k, float) in kinds {
        if k == Kind::CountStar {
            continue;
        }
        let col = b.column(c);
        c += 1;
        args.push(if float {
            Arg::Float(cast(col, &DataType::Float64)?.as_any().downcast_ref::<Float64Array>().unwrap().clone())
        } else {
            Arg::Int(cast(col, &DataType::Int64)?.as_any().downcast_ref::<Int64Array>().unwrap().clone())
        });
    }
    Ok(args)
}

/// The partial states of rows i..j.
#[inline]
fn partials(args: &[Arg], i: usize, j: usize, aks: &[Ak], ps: &mut [P]) {
    for (a, (arg, p)) in args.iter().zip(ps.iter_mut()).enumerate() {
        *p = P::default();
        match arg {
            Arg::Int(x) => {
                let v = x.values();
                for r in i..j {
                    if x.is_null(r) {
                        continue;
                    }
                    p.merge(&P::int(v[r]), aks[a]);
                }
            }
            Arg::Float(x) => {
                let v = x.values();
                for r in i..j {
                    if x.is_null(r) {
                        continue;
                    }
                    p.v = (p.f() + v[r]).to_bits();
                    p.n += 1;
                }
            }
        }
    }
}

/// One way of grouping: integer keys packed in K, or keys encoded as bytes.
trait Grouper: Send + Sized + 'static {
    /// State the input threads share (the bytes path's partition tables).
    type Shared: Send + Sync + 'static;
    fn shared(na: usize) -> Arc<Self::Shared>;
    fn new(aks: Arc<Vec<Ak>>, shared: Arc<Self::Shared>, lim: Limits) -> Self;
    /// Groups held (an entry each once scattered), as they are stored.
    fn entries(&self) -> usize;
    /// Bytes of those entries, exact (no spare capacity).
    fn entry_bytes(&self) -> usize;
    /// false: a NULL key (DataFusion answers).
    fn add(&mut self, b: &RecordBatch, nk: usize, kinds: &[(Kind, bool)]) -> datafusion::error::Result<bool>;
    fn bytes(&self) -> usize;
    fn flush(&mut self);
    fn direct(&self) -> bool;
    /// The partitions aggregated, one batch each. None: an integer SUM out of the i64 range.
    #[allow(clippy::type_complexity)]
    fn merge(all: Vec<Self>, kinds: &[(Kind, bool)], aks: &[Ak], schema: &Arc<Schema>, key_types: &[DataType], topk: Option<TopK>) -> datafusion::error::Result<Option<Vec<RecordBatch>>>;
    /// Keys chosen for `GROUP BY .. LIMIT k` without ORDER BY.
    type Keys: Default + Send + Sync + 'static;
    /// Adds `b`'s distinct keys to `keys`, up to `k`. None: not done on this path, or a NULL
    /// key; Some(true): `keys` holds `k`.
    fn collect_keys(_b: &RecordBatch, _nk: usize, _k: usize, _keys: &mut Self::Keys) -> datafusion::error::Result<Option<bool>> {
        Ok(None)
    }
    /// Groups only `keys` from now on.
    fn restrict(&mut self, _keys: Arc<Self::Keys>) {}
}

// ---- keys with strings: encoded as bytes ----------------------------------------------------

fn bhasher() -> &'static hashbrown::DefaultHashBuilder {
    static H: std::sync::OnceLock<hashbrown::DefaultHashBuilder> = std::sync::OnceLock::new();
    H.get_or_init(hashbrown::DefaultHashBuilder::default)
}

/// One key column of a batch.
enum KCol<'a> {
    Int(&'a [i64]),
    View(&'a StringViewArray),
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
}

impl KCol<'_> {
    #[inline]
    fn str(&self, i: usize) -> &[u8] {
        match self {
            KCol::View(a) => a.value(i).as_bytes(),
            KCol::Utf8(a) => a.value(i).as_bytes(),
            KCol::Large(a) => a.value(i).as_bytes(),
            KCol::Int(_) => unreachable!(),
        }
    }
    #[inline]
    fn same(&self, i: usize, j: usize) -> bool {
        match self {
            KCol::Int(v) => v[i] == v[j],
            _ => self.str(i) == self.str(j),
        }
    }
    /// Integers: 8 bytes; strings: a 4-byte length, then the bytes.
    #[inline]
    fn write(&self, i: usize, out: &mut Vec<u8>) {
        match self {
            KCol::Int(v) => out.extend_from_slice(&v[i].to_le_bytes()),
            _ => {
                let b = self.str(i);
                out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                out.extend_from_slice(b);
            }
        }
    }
}

/// Encoded keys back to back: key `s` is `arena[ends[s - 1]..ends[s]]`.
#[derive(Default)]
struct Keys {
    arena: Vec<u8>,
    ends: Vec<usize>,
}

impl Keys {
    #[inline]
    fn get(&self, s: usize) -> &[u8] {
        let a = if s == 0 { 0 } else { self.ends[s - 1] };
        &self.arena[a..self.ends[s]]
    }
    #[inline]
    fn push(&mut self, k: &[u8]) {
        self.arena.extend_from_slice(k);
        self.ends.push(self.arena.len());
    }
    fn len(&self) -> usize {
        self.ends.len()
    }
    fn bytes(&self) -> usize {
        self.arena.capacity() + self.ends.capacity() * 8
    }
    fn clear(&mut self) {
        self.arena.clear();
        self.ends.clear();
    }
}

/// Groups with encoded keys: (hash, slot) -> slot's key, hash, rows and `na` partial states.
struct BTab {
    t: HashTable<(u64, u32)>,
    keys: Keys,
    hashes: Vec<u64>,
    rows: Vec<u64>,
    st: Vec<P>,
    na: usize,
    adds: usize,
}

impl BTab {
    fn new(na: usize, cap: usize, bytes: usize) -> Self {
        BTab {
            t: HashTable::with_capacity(cap),
            keys: Keys { arena: Vec::with_capacity(bytes), ends: Vec::with_capacity(cap) },
            hashes: Vec::with_capacity(cap),
            rows: Vec::with_capacity(cap),
            st: Vec::with_capacity(cap * na),
            na,
            adds: 0,
        }
    }
    fn len(&self) -> usize {
        self.keys.len()
    }
    fn bytes(&self) -> usize {
        self.t.capacity() * 17 + self.keys.bytes() + self.hashes.capacity() * 8 + self.rows.capacity() * 8 + self.st.capacity() * std::mem::size_of::<P>()
    }
    /// As `Tab::add`.
    #[inline]
    fn add(&mut self, k: &[u8], h: u64, rows: u64, ps: &[P], aks: &[Ak], cap: usize) -> bool {
        let full = self.keys.len() >= cap;
        let s = self.keys.len() as u32;
        let keys = &self.keys;
        match self.t.entry(h, |e| e.0 == h && keys.get(e.1 as usize) == k, |e| e.0) {
            hashbrown::hash_table::Entry::Occupied(e) => {
                let s = e.get().1 as usize;
                self.rows[s] += rows;
                let base = s * self.na;
                for (j, p) in ps.iter().enumerate() {
                    self.st[base + j].merge(p, aks[j]);
                }
            }
            hashbrown::hash_table::Entry::Vacant(_) if full => return false,
            hashbrown::hash_table::Entry::Vacant(v) => {
                v.insert((h, s));
                self.keys.push(k);
                self.hashes.push(h);
                self.rows.push(rows);
                self.st.extend_from_slice(ps);
            }
        }
        self.adds += 1;
        true
    }
    fn clear(&mut self) {
        self.t.clear();
        self.keys.clear();
        self.hashes.clear();
        self.rows.clear();
        self.st.clear();
        self.adds = 0;
    }
}

/// Scattered entries of one partition, encoded keys.
#[derive(Default)]
struct BBuf {
    keys: Keys,
    hashes: Vec<u64>,
    rows: Vec<u64>,
    st: Vec<P>,
}

impl BBuf {
    fn bytes(&self) -> usize {
        self.keys.bytes() + self.hashes.capacity() * 8 + self.rows.capacity() * 8 + self.st.capacity() * std::mem::size_of::<P>()
    }
}

/// `Worker` with encoded keys. (Merging scattered entries into shared per-partition tables as
/// they come, to bound memory by groups instead of entries, was tried: Q17 went from 2.0 to
/// 2.8-3.1 s, the shared tables being far out of cache, and URL keys still passed 4 GB.)
struct BWorker {
    tab: BTab,
    bufs: Vec<BBuf>,
    lim: Limits,
    direct: bool,
    aks: Arc<Vec<Ak>>,
    /// The key being encoded.
    scratch: Vec<u8>,
}

impl BWorker {
    #[inline]
    fn scatter(&mut self, k: &[u8], h: u64, rows: u64, ps: &[P]) {
        let p = (h >> (64 - self.lim.bits)) as usize;
        let b = &mut self.bufs[p];
        b.keys.push(k);
        b.hashes.push(h);
        b.rows.push(rows);
        b.st.extend_from_slice(ps);
    }
    fn flush_tab(&mut self) {
        let mut tab = std::mem::replace(&mut self.tab, BTab::new(0, 0, 0));
        let na = tab.na;
        for s in 0..tab.len() {
            self.scatter(tab.keys.get(s), tab.hashes[s], tab.rows[s], &tab.st[s * na..(s + 1) * na]);
        }
        tab.clear();
        self.tab = tab;
    }
    /// Adds the key in `scratch`.
    #[inline]
    fn put(&mut self, rows: u64, ps: &[P]) {
        let k = std::mem::take(&mut self.scratch);
        let h = bhasher().hash_one(&k[..]);
        if self.direct {
            self.scatter(&k, h, rows, ps);
        } else if !self.tab.add(&k, h, rows, ps, &self.aks, self.lim.local) {
            let repeat = self.tab.adds as f64 / self.tab.len().max(1) as f64;
            self.flush_tab();
            if repeat < 2.0 {
                self.direct = true;
                self.scatter(&k, h, rows, ps);
            } else {
                self.tab.add(&k, h, rows, ps, &self.aks, self.lim.local);
            }
        }
        self.scratch = k;
    }
}

impl Grouper for BWorker {
    type Keys = ();
    type Shared = ();
    fn shared(_: usize) -> Arc<()> {
        Arc::new(())
    }
    fn entries(&self) -> usize {
        self.tab.len() + self.bufs.iter().map(|b| b.keys.len()).sum::<usize>()
    }
    fn entry_bytes(&self) -> usize {
        let keys = self.tab.keys.arena.len() + self.bufs.iter().map(|b| b.keys.arena.len()).sum::<usize>();
        keys + self.entries() * (8 + 8 + 8 + self.aks.len() * std::mem::size_of::<P>())
    }
    fn new(aks: Arc<Vec<Ak>>, _: Arc<()>, lim: Limits) -> Self {
        let na = aks.len();
        BWorker { tab: BTab::new(na, 1024, 64 * 1024), bufs: (0..1 << lim.bits).map(|_| BBuf::default()).collect(), lim, direct: false, aks, scratch: Vec::new() }
    }
    fn add(&mut self, b: &RecordBatch, nk: usize, kinds: &[(Kind, bool)]) -> datafusion::error::Result<bool> {
        let mut ints: Vec<ArrayRef> = Vec::new();
        for i in 0..nk {
            let c = b.column(i);
            if c.null_count() > 0 {
                return Ok(false);
            }
            if is_int(c.data_type()) {
                ints.push(cast(c, &DataType::Int64)?);
            }
        }
        let mut kc: Vec<KCol> = Vec::with_capacity(nk);
        let mut ii = 0;
        for i in 0..nk {
            let c = b.column(i);
            kc.push(match c.data_type() {
                DataType::Utf8View => KCol::View(c.as_string_view()),
                DataType::Utf8 => KCol::Utf8(c.as_string::<i32>()),
                DataType::LargeUtf8 => KCol::Large(c.as_string::<i64>()),
                _ => {
                    ii += 1;
                    KCol::Int(ints[ii - 1].as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref())
                }
            });
        }
        let args = args_of(b, nk, kinds)?;
        let aks = self.aks.clone();
        let n = b.num_rows();
        let mut ps = vec![P::default(); aks.len()];
        let mut i = 0;
        while i < n {
            let mut j = i + 1;
            while j < n && kc.iter().all(|c| c.same(i, j)) {
                j += 1;
            }
            partials(&args, i, j, &aks, &mut ps);
            self.scratch.clear();
            for c in &kc {
                c.write(i, &mut self.scratch);
            }
            self.put((j - i) as u64, &ps);
            i = j;
        }
        Ok(true)
    }
    fn bytes(&self) -> usize {
        self.tab.bytes() + self.bufs.iter().map(BBuf::bytes).sum::<usize>()
    }
    fn flush(&mut self) {
        self.flush_tab()
    }
    fn direct(&self) -> bool {
        self.direct
    }
    fn merge(all: Vec<Self>, kinds: &[(Kind, bool)], aks: &[Ak], schema: &Arc<Schema>, key_types: &[DataType], _topk: Option<TopK>) -> datafusion::error::Result<Option<Vec<RecordBatch>>> {
        let na = aks.len();
        let out: Vec<datafusion::error::Result<Option<RecordBatch>>> = (0..all.first().map_or(0, |w| w.bufs.len()))
            .into_par_iter()
            .filter_map(|p| {
                let n: usize = all.iter().map(|w| w.bufs[p].keys.len()).sum();
                if n == 0 {
                    return None;
                }
                let bytes: usize = all.iter().map(|w| w.bufs[p].keys.arena.len()).sum();
                let mut tab = BTab::new(na, n, bytes);
                for w in &all {
                    let b = &w.bufs[p];
                    for e in 0..b.keys.len() {
                        tab.add(b.keys.get(e), b.hashes[e], b.rows[e], &b.st[e * na..(e + 1) * na], aks, usize::MAX);
                    }
                }
                let tc = std::time::Instant::now();
                let b = bcolumns(&tab, kinds, key_types, schema);
                COLS_NS.fetch_add(tc.elapsed().as_nanos() as usize, Ordering::Relaxed);
                Some(b)
            })
            .collect();
        let mut batches = Vec::with_capacity(out.len());
        for b in out {
            match b? {
                Some(b) => batches.push(b),
                None => return Ok(None),
            }
        }
        Ok(Some(batches))
    }
}

/// One partition's groups (encoded keys) as a batch. None: an integer SUM out of the i64 range.
/// Strings are gathered into one values buffer and offsets, checked as UTF-8 once, and cast to
/// the key's type (appending 24M strings one by one to a view builder took ~200 ns a group).
fn bcolumns(t: &BTab, kinds: &[(Kind, bool)], key_types: &[DataType], schema: &Arc<Schema>) -> datafusion::error::Result<Option<RecordBatch>> {
    use datafusion::arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
    enum Out {
        Int(Vec<i64>),
        Str(Vec<u8>, Vec<i64>),
    }
    let n = t.len();
    let mut outs: Vec<Out> = key_types.iter().map(|ty| if is_str(ty) { Out::Str(Vec::new(), { let mut o = Vec::with_capacity(n + 1); o.push(0); o }) } else { Out::Int(Vec::with_capacity(n)) }).collect();
    for s in 0..n {
        let mut k = t.keys.get(s);
        for o in outs.iter_mut() {
            match o {
                Out::Int(v) => {
                    v.push(i64::from_le_bytes(k[..8].try_into().unwrap()));
                    k = &k[8..];
                }
                Out::Str(vals, offs) => {
                    let len = u32::from_le_bytes(k[..4].try_into().unwrap()) as usize;
                    vals.extend_from_slice(&k[4..4 + len]);
                    offs.push(vals.len() as i64);
                    k = &k[4 + len..];
                }
            }
        }
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for (o, ty) in outs.into_iter().zip(key_types) {
        cols.push(match o {
            Out::Int(v) => cast(&(Arc::new(Int64Array::from(v)) as ArrayRef), ty)?,
            Out::Str(vals, offs) => {
                let a: ArrayRef = Arc::new(LargeStringArray::try_new(OffsetBuffer::new(ScalarBuffer::from(offs)), Buffer::from_vec(vals), None)?);
                if a.data_type() == ty { a } else { cast(&a, ty)? }
            }
        });
    }
    match agg_columns(&t.rows, &t.st, t.na, key_types.len(), kinds, schema)? {
        Some(a) => cols.extend(a),
        None => return Ok(None),
    }
    Ok(Some(RecordBatch::try_new(schema.clone(), cols)?))
}

/// Replaces the first matching aggregate in `plan` by its result. None: not handled here.
pub async fn rewrite(ctx: &SessionContext, plan: &LogicalPlan, set: &Settings) -> datafusion::error::Result<Option<LogicalPlan>> {
    if !enabled() {
        return Ok(None);
    }
    let Some(agg) = matching(plan) else { return Ok(None) };
    let Some(sh) = shape(&agg) else { return Ok(None) };
    // few possible groups: straight from the blocks (spb::groups), if the plan does turn out so
    if few_groups(&agg, &sh) {
        let p = ctx.state().create_physical_plan(&LogicalPlan::Aggregate(agg.clone())).await?;
        if p.exists(|n| Ok(n.name() == "SpbGroupExec"))? {
            return Ok(None);
        }
    }
    if let Some(p) = Box::pin(two_pass(ctx, plan, &agg, &sh, set)).await? {
        return Ok(Some(p));
    }
    // the key types decide the path
    let keys = LogicalPlanBuilder::from(agg.input.as_ref().clone()).project(sh.keys.clone())?.build()?;
    let types: Vec<DataType> = keys.schema().fields().iter().map(|f| f.data_type().clone()).collect();
    if std::env::var("SPEEDYDB_INTGROUP_DEBUG").is_ok() {
        eprintln!("intgroup: plan\n{}", plan.display_indent());
        eprintln!("intgroup: key types {types:?}");
    }
    if types.iter().all(is_int) {
        // entries hold a fixed number of states: 0, 1, 2, 4 or 8 (more: DataFusion)
        let na = sh.aggs.iter().filter(|a| a.1.is_some()).count();
        // 8-byte states: every argument declared NOT NULL, and integers of 32 bits or fewer
        // (or floats summed, or anything counted)
        let narrow = {
            let args: Vec<Expr> = sh.aggs.iter().filter_map(|a| a.1.clone()).enumerate().map(|(i, a)| a.alias(format!("__a{i}"))).collect();
            let fields = LogicalPlanBuilder::from(agg.input.as_ref().clone()).project(args)?.build()?.schema().fields().clone();
            fields.iter().zip(sh.aggs.iter().filter(|a| a.1.is_some())).all(|(f, (k, _))| {
                !f.is_nullable()
                    && match k {
                        Kind::Count => true,
                        Kind::Sum | Kind::Avg => is_int(f.data_type()) && width(f.data_type()).0 <= 32 || matches!(f.data_type(), DataType::Float32 | DataType::Float64),
                        Kind::Min | Kind::Max => is_int(f.data_type()) && width(f.data_type()).0 <= 32,
                        Kind::CountStar => true,
                    }
            })
        };
        macro_rules! by_states {
            ($k:ty, $s:ident) => {
                match na {
                    0 => run::<IWorker<$k, [P; 0]>>(ctx, plan, agg, sh, set.limits()).await,
                    1 => run::<IWorker<$k, [$s; 1]>>(ctx, plan, agg, sh, set.limits()).await,
                    2 => run::<IWorker<$k, [$s; 2]>>(ctx, plan, agg, sh, set.limits()).await,
                    3 | 4 => run::<IWorker<$k, [$s; 4]>>(ctx, plan, agg, sh, set.limits()).await,
                    5..=8 => run::<IWorker<$k, [$s; MAX_STATES]>>(ctx, plan, agg, sh, set.limits()).await,
                    _ => Ok(None),
                }
            };
            ($k:ty) => {
                if narrow { by_states!($k, V) } else { by_states!($k, P) }
            };
        }
        match types.len() {
            1 => by_states!(u64),
            // up to four in 128 bits; codes of texts among them always (codes.rs): the other way
            // is DataFusion over the same codes
            _ if types.iter().map(|t| width(t).0).sum::<u32>() <= 128 && (set.two_keys.load(Ordering::Relaxed) || sh.keys.iter().any(|k| matches!(k, Expr::Column(c) if c.name.ends_with(super::codes::SUFFIX)))) => by_states!(K2),
            _ => Ok(None),
        }
    } else if types.iter().all(|t| is_int(t) || is_str(t)) && set.strings.load(Ordering::Relaxed) {
        run::<BWorker>(ctx, plan, agg, sh, set.limits()).await
    } else {
        Ok(None)
    }
}

/// Memory taken over the entries' exact size: vectors grow by doubling (1.5x on average).
const SPARE: f64 = 1.5;

/// What a sample says about the whole input.
#[derive(Debug)]
struct Estimate {
    /// Rows that pass the filters.
    rows: f64,
    /// Groups' entries: runs of neighbouring rows that repeat a key count once.
    entries: f64,
    /// Memory of the groups' entries.
    bytes: f64,
}

/// Groups small pieces of the table, spread over its files, with the query's own filters and
/// keys. None: not a plain scan of Vortex files (or their row counts are unknown), or nothing
/// passed the filters in the pieces read.
#[cfg(feature = "vortex")]
async fn sample<G: Grouper>(ctx: &SessionContext, plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>, total: usize, nk: usize, kinds: &Arc<Vec<(Kind, bool)>>, aks: &Arc<Vec<Ak>>, lim: Limits) -> datafusion::error::Result<Option<Estimate>> {
    const PIECES: usize = 16;
    const ROWS: usize = 8192;
    let Some((plan, read)) = super::latemat::sample_scan(plan, PIECES, ROWS)? else { return Ok(None) };
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..plan.output_partitioning().partition_count() {
        let mut stream = plan.execute(i, ctx.task_ctx())?;
        let (kinds, aks) = (kinds.clone(), aks.clone());
        tasks.spawn(async move {
            let shared = G::shared(aks.len());
            let mut w = G::new(aks, shared, Limits { bits: 1, ..lim });
            let mut rows = 0usize;
            'batches: while let Some(b) = stream.next().await {
                let b = b?;
                rows += b.num_rows();
                for b in pieces(&b) {
                    if !w.add(&b, nk, &kinds)? {
                        break 'batches; // a NULL key: the real run gives the query back
                    }
                }
            }
            Ok::<_, datafusion::error::DataFusionError>((rows, w.entries(), w.entry_bytes()))
        });
    }
    let (mut rows, mut entries, mut bytes) = (0usize, 0usize, 0usize);
    while let Some(r) = tasks.join_next().await {
        let (r, e, b) = r.map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))??;
        rows += r;
        entries += e;
        bytes += b;
    }
    let scale = total as f64 / read.max(1) as f64;
    Ok((rows > 0).then_some(Estimate { rows: rows as f64 * scale, entries: entries as f64 * scale, bytes: bytes as f64 * scale * SPARE }))
}

#[cfg(not(feature = "vortex"))]
async fn sample<G: Grouper>(_: &SessionContext, _: &Arc<dyn datafusion::physical_plan::ExecutionPlan>, _: usize, _: usize, _: &Arc<Vec<(Kind, bool)>>, _: &Arc<Vec<Ak>>, _: Limits) -> datafusion::error::Result<Option<Estimate>> {
    Ok(None)
}

/// `ORDER BY COUNT(..) [DESC] LIMIT k` right above the aggregate: each partition need only
/// give its own `k` largest (or smallest) groups, since every group lives in one partition
/// alone. Ties may come out in any order, as SQL allows.
#[derive(Clone, Copy, Debug)]
struct TopK {
    k: usize,
    /// the ordering aggregate's index among the aggregates
    agg: usize,
    /// the count to order by: None, the group's rows (COUNT(*)); Some(s), state `s` (COUNT(x))
    state: Option<usize>,
    desc: bool,
}

impl TopK {
    #[inline]
    fn count<K: Key, S: States>(&self, e: &E<K, S>) -> u64 {
        match self.state {
            None => e.n,
            Some(s) => e.st.get(s, e.n, Ak::Count).n as u64,
        }
    }
    /// Keeps `groups`' top k.
    fn keep<K: Key, S: States>(&self, groups: &mut Vec<E<K, S>>) {
        if groups.len() > self.k {
            if self.desc {
                groups.select_nth_unstable_by_key(self.k, |e| std::cmp::Reverse(self.count(e)));
            } else {
                groups.select_nth_unstable_by_key(self.k, |e| self.count(e));
            }
            groups.truncate(self.k);
        }
    }
}

/// `GROUP BY .. LIMIT k` with no ORDER BY, HAVING or anything else but projections between:
/// any k groups answer it, each with its exact aggregates. So the first k keys met are chosen,
/// and only they are grouped over all rows (instead of every group, then k kept).
fn limit_only(plan: &LogicalPlan, agg: &Aggregate) -> Option<usize> {
    // projections above too (text codes turned back into text)
    let mut top = plan;
    while let LogicalPlan::Projection(p) = top {
        top = p.input.as_ref();
    }
    let LogicalPlan::Limit(l) = top else { return None };
    let skip = match l.get_skip_type().ok()? {
        datafusion::logical_expr::SkipType::Literal(s) => s,
        _ => return None,
    };
    let k = match l.get_fetch_type().ok()? {
        datafusion::logical_expr::FetchType::Literal(Some(f)) => f + skip,
        _ => return None,
    };
    let mut node = l.input.as_ref();
    loop {
        match node {
            LogicalPlan::Projection(p) => node = p.input.as_ref(),
            LogicalPlan::Aggregate(a) if a == agg => return Some(k),
            _ => return None,
        }
    }
}

/// `ORDER BY COUNT(..) LIMIT k` over integer column keys with other aggregates too: first the
/// counts alone (entries without states, and only the key columns read), each partition keeping
/// its top k; then the original query over only the rows of those k groups, found by
/// `key IN (..)`, which skips blocks. Exact: a group's rows all pass the second filter, and any k
/// groups with the k largest counts answer the LIMIT (ties in any order, as SQL allows). After
/// ClickHouse's two-pass top-k (PRs #128065, #128515), whose bounds are exact the same way.
/// SPEEDYDB_TOPK_TWO_PASS=off: one pass.
async fn two_pass(ctx: &SessionContext, plan: &LogicalPlan, agg: &Aggregate, sh: &Shape, set: &Settings) -> datafusion::error::Result<Option<LogicalPlan>> {
    if matches!(std::env::var("SPEEDYDB_TOPK_TWO_PASS").as_deref(), Ok("off") | Ok("0")) || agg.aggr_expr.len() < 2 {
        return Ok(None);
    }
    let Some(tk) = topk_of(plan, agg, sh) else { return Ok(None) };
    let cols: Vec<Column> = agg.group_expr.iter().map(|g| if let Expr::Column(c) = g { Some(c.clone()) } else { None }).collect::<Option<_>>().unwrap_or_default();
    if cols.is_empty() || cols.len() != agg.group_expr.len() || tk.k > 1000 {
        return Ok(None);
    }
    if !cols.iter().all(|c| agg.input.schema().qualified_field_from_column(c).is_ok_and(|(_, f)| is_int(f.data_type()))) {
        return Ok(None);
    }
    let debug = std::env::var("SPEEDYDB_INTGROUP_DEBUG").is_ok();
    let t0 = std::time::Instant::now();
    // pass 1: keys and the ordering count only
    let count = agg.aggr_expr[tk.agg].clone().unalias_nested().data.alias("__c");
    let sort = datafusion::logical_expr::SortExpr::new(Expr::Column(Column::from_name("__c")), !tk.desc, false);
    let p1 = LogicalPlanBuilder::from(agg.input.as_ref().clone()).aggregate(agg.group_expr.clone(), vec![count])?.sort_with_limit(vec![sort], Some(tk.k))?.limit(0, Some(tk.k))?.build()?;
    let Some(p1) = Box::pin(rewrite(ctx, &p1, set)).await? else { return Ok(None) };
    let top = DataFrame::new(ctx.state(), p1).collect().await?;
    // pass 2: the query over the rows of those groups
    let mut ins: Vec<Vec<Expr>> = vec![Vec::new(); cols.len()];
    let mut pairs = Vec::new();
    for b in &top {
        let keys: Vec<ArrayRef> = (0..cols.len()).map(|i| b.column(i).clone()).collect();
        for r in 0..b.num_rows() {
            let mut eqs = Vec::new();
            for (i, k) in keys.iter().enumerate() {
                let v = datafusion::common::ScalarValue::try_from_array(k, r)?;
                if v.is_null() {
                    return Ok(None);
                }
                ins[i].push(datafusion::logical_expr::lit(v.clone()));
                eqs.push(Expr::Column(cols[i].clone()).eq(datafusion::logical_expr::lit(v)));
            }
            pairs.push(datafusion::logical_expr::utils::conjunction(eqs).unwrap());
        }
    }
    if pairs.is_empty() {
        return Ok(None);
    }
    // `key IN (..)` only for keys whose values tell the groups apart (half as many values as
    // groups or more), and always the one with the most: a key shared by the top groups
    // (SearchEngineID) keeps nearly every row and only costs the test
    let distinct: Vec<usize> = ins.iter().map(|v| v.iter().collect::<std::collections::HashSet<_>>().len()).collect();
    let best = (0..cols.len()).max_by_key(|&i| distinct[i]).unwrap_or(0);
    let mut tests: Vec<Expr> = cols
        .iter()
        .zip(ins)
        .enumerate()
        .filter(|(i, _)| *i == best || distinct[*i] * 2 >= pairs.len())
        .map(|(_, (c, v))| Expr::Column(c.clone()).in_list(v, false))
        .collect();
    if cols.len() > 1 {
        tests.push(datafusion::logical_expr::utils::disjunction(pairs).unwrap());
    }
    let input = LogicalPlanBuilder::from(agg.input.as_ref().clone()).filter(datafusion::logical_expr::utils::conjunction(tests).unwrap())?.build()?;
    let narrowed = LogicalPlan::Aggregate(Aggregate::try_new(Arc::new(input), agg.group_expr.clone(), agg.aggr_expr.clone())?);
    let out = plan
        .clone()
        .transform_down(|n| Ok(if matches!(&n, LogicalPlan::Aggregate(a) if a == agg) { Transformed::new(narrowed.clone(), true, TreeNodeRecursion::Jump) } else { Transformed::no(n) }))?
        .data;
    if debug {
        eprintln!("intgroup: two passes, first {:.1} ms, {} groups", t0.elapsed().as_secs_f64() * 1e3, top.iter().map(|b| b.num_rows()).sum::<usize>());
    }
    Ok(Some(out))
}

/// The top-k that `plan` asks of `agg` (`ORDER BY` one COUNT, a `LIMIT`, nothing but
/// projections between), if any.
fn topk_of(plan: &LogicalPlan, agg: &Aggregate, sh: &Shape) -> Option<TopK> {
    let mut node = plan;
    let mut fetch: Option<usize> = None;
    let sort = loop {
        match node {
            LogicalPlan::Limit(l) => {
                let skip = match l.get_skip_type().ok()? {
                    datafusion::logical_expr::SkipType::Literal(s) => s,
                    _ => return None,
                };
                let f = match l.get_fetch_type().ok()? {
                    datafusion::logical_expr::FetchType::Literal(Some(f)) => f + skip,
                    _ => return None,
                };
                fetch = Some(fetch.map_or(f, |x| x.min(f)));
                node = l.input.as_ref();
            }
            LogicalPlan::Projection(p) => node = p.input.as_ref(),
            LogicalPlan::Sort(s) => {
                if let Some(f) = s.fetch {
                    fetch = Some(fetch.map_or(f, |x| x.min(f)));
                }
                break s;
            }
            _ => return None,
        }
    };
    let k = fetch?;
    let [se] = sort.expr.as_slice() else { return None };
    // the sort column, followed down through projections to the aggregate's output
    let mut e = se.expr.clone();
    let mut node = sort.input.as_ref();
    loop {
        // `count(*) AS count(*) AS c`: every alias, not only the outer one
        let Expr::Column(c) = e.clone().unalias_nested().data else { return None };
        match node {
            LogicalPlan::Projection(p) => {
                let i = p.schema.index_of_column(&c).ok()?;
                e = p.expr[i].clone();
                node = p.input.as_ref();
            }
            LogicalPlan::Aggregate(a) if a == agg => {
                let i = a.schema.index_of_column(&c).ok()?;
                let j = i.checked_sub(a.group_expr.len())?;
                let state = match sh.aggs.get(j)?.0 {
                    Kind::CountStar => None,
                    // its state's index: aggregates before it but COUNT(*)
                    Kind::Count => Some(sh.aggs[..j].iter().filter(|a| a.0 != Kind::CountStar).count()),
                    _ => return None,
                };
                return Some(TopK { k, agg: j, state, desc: !se.asc });
            }
            _ => return None,
        }
    }
}

async fn run<G: Grouper>(ctx: &SessionContext, plan: &LogicalPlan, agg: Aggregate, sh: Shape, lim: Limits) -> datafusion::error::Result<Option<LogicalPlan>> {
    let nk = sh.keys.len();
    // input: the keys, then each aggregate's argument
    let mut exprs: Vec<Expr> = sh.keys.iter().enumerate().map(|(i, k)| k.clone().alias(format!("__k{i}"))).collect();
    for (j, (_, a)) in sh.aggs.iter().enumerate() {
        if let Some(a) = a {
            exprs.push(a.clone().alias(format!("__a{j}")));
        }
    }
    let input = LogicalPlanBuilder::from(agg.input.as_ref().clone()).project(exprs)?.build()?;
    let df = DataFrame::new(ctx.state(), input);
    let in_schema = Arc::new(df.schema().as_arrow().clone());
    let key_types: Vec<DataType> = in_schema.fields()[..nk].iter().map(|f| f.data_type().clone()).collect();
    let debug = std::env::var("SPEEDYDB_INTGROUP_DEBUG").is_ok();
    if !key_types.iter().all(|t| is_int(t) || is_str(t)) {
        return Ok(None);
    }
    // aggregate argument types: numeric; MIN/MAX of integers only (float MIN/MAX: NaN order)
    let mut kinds: Vec<(Kind, bool)> = Vec::new();
    let mut arg_types: Vec<Option<DataType>> = Vec::new();
    let mut c = nk;
    for (k, a) in &sh.aggs {
        if a.is_none() {
            kinds.push((*k, false));
            arg_types.push(None);
            continue;
        }
        let t = in_schema.field(c).data_type().clone();
        c += 1;
        let ok = match k {
            Kind::Count => true,
            Kind::Sum | Kind::Avg => is_num(&t),
            Kind::Min | Kind::Max => is_int(&t),
            Kind::CountStar => true,
        };
        if !ok {
            return Ok(None);
        }
        let float = matches!(t, DataType::Float32 | DataType::Float64);
        kinds.push((*k, float && *k != Kind::Count));
        arg_types.push(Some(t));
    }
    // partial states for every aggregate but COUNT(*) (the group's row count)
    let aks: Arc<Vec<Ak>> = Arc::new(kinds.iter().filter(|k| k.0 != Kind::CountStar).map(|&(k, f)| ak(k, f)).collect());
    let tp = std::time::Instant::now();
    let physical = df.create_physical_plan().await?;
    let parts = physical.output_partitioning().partition_count();
    let stats = datafusion::physical_plan::StatisticsContext::new().compute(physical.as_ref(), &datafusion::physical_plan::StatisticsArgs::new())?;
    let total_rows = stats.num_rows.get_value().copied();
    let text = key_types.iter().any(is_str);
    let fewest = if text { lim.min_rows.max(lim.min_text_entries) } else { lim.min_rows };
    if total_rows.is_some_and(|rows| rows < fewest) {
        return Ok(None);
    }
    if debug {
        eprintln!("intgroup: input planned in {:.1} ms", tp.elapsed().as_secs_f64() * 1e3);
    }
    // Is this path worth it, and will it fit in memory? Asked of a small sample before any work
    // is done: a path given up half way costs the query its first run (a text GROUP BY lost
    // ~200 ms that way), and only a sample shows what a filter keeps. Skipped for integer keys
    // that fit even if every row were a new group.
    let kinds = Arc::new(kinds);
    let mut expected_rows = total_rows.filter(|_| !filtered(agg.input.as_ref()));
    let most = |total: usize| total as f64 * (24 + aks.len() * std::mem::size_of::<P>()) as f64 * SPARE;
    if (text && lim.min_text_entries > 0) || total_rows.is_some_and(|t| most(t) > mem_cap() as f64) {
        let ts = std::time::Instant::now();
        let s = match total_rows {
            Some(total) => sample::<G>(ctx, &physical, total, nk, &kinds, &aks, lim).await?,
            None => None,
        };
        if debug {
            eprintln!("intgroup: sampled in {:.1} ms: {s:?}, cap {} MB", ts.elapsed().as_secs_f64() * 1e3, mem_cap() >> 20);
        }
        match s {
            Some(s) if s.bytes > mem_cap() as f64 || (text && s.entries < lim.min_text_entries as f64) => return Ok(None),
            Some(s) => expected_rows = Some((s.rows as usize).max(1)),
            // nothing known about the texts: DataFusion is the safe choice
            None if text => return Ok(None),
            None => {}
        }
    }
    // GROUP BY .. LIMIT k: the first k keys, from at most 1M rows (fewer groups than that: the
    // usual path). k up to 64: each run's key is looked up in them one by one
    let mut only: Option<Arc<G::Keys>> = None;
    if let Some(k) = limit_only(plan, &agg).filter(|&k| (1..=64).contains(&k)) {
        let mut keys = G::Keys::default();
        let mut read = 0usize;
        'pick: for i in 0..parts {
            let mut stream = physical.execute(i, ctx.task_ctx())?;
            while let Some(b) = stream.next().await {
                let b = b?;
                read += b.num_rows();
                match G::collect_keys(&b, nk, k, &mut keys)? {
                    Some(true) => {
                        only = Some(Arc::new(keys));
                        break 'pick;
                    }
                    None => break 'pick,
                    Some(false) if read >= 1 << 20 => break 'pick,
                    Some(false) => {}
                }
            }
        }
        if debug {
            eprintln!("intgroup: LIMIT {k} without ORDER BY: keys chosen from {read} rows: {}", only.is_some());
        }
    }
    // A filter on the sort column leaves nearly all rows in one input: spread the batches over
    // the workers, as DataFusion does (Q37 81-93 -> 53-60 ms, Q38 36-40 -> 21-23). Not without a
    // filter: the inputs are even then, and the extra step cost Q16 and Q17 10-25%.
    let physical: Arc<dyn datafusion::physical_plan::ExecutionPlan> = if parts > 1 && filtered(agg.input.as_ref()) {
        Arc::new(datafusion::physical_plan::repartition::RepartitionExec::try_new(physical, datafusion::physical_plan::Partitioning::RoundRobinBatch(parts))?)
    } else {
        physical
    };
    let t0 = std::time::Instant::now();
    let used = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(AtomicUsize::new(0));
    let pool = ctx.runtime_env().memory_pool.clone();
    let shared = G::shared(aks.len());
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..parts {
        let stream = physical.execute(i, ctx.task_ctx())?;
        let (used, seen, kinds, aks, shared, only) = (used.clone(), seen.clone(), kinds.clone(), aks.clone(), shared.clone(), only.clone());
        let res = MemoryConsumer::new(format!("int_group[{i}]")).register(&pool);
        tasks.spawn(async move {
            let mut stream = stream;
            let mut w = G::new(aks, shared, lim);
            if let Some(o) = only {
                w.restrict(o);
            }
            let mut before = 0usize;
            while let Some(b) = stream.next().await {
                let b = b?;
                if !pieces(&b).all_ok(|b| w.add(&b, nk, &kinds))? {
                    if debug {
                        eprintln!("intgroup: declined, a NULL key");
                    }
                    return Ok(None);
                }
                let now = w.bytes();
                let grown = now.saturating_sub(before);
                if grown > 0 && (used.fetch_add(grown, Ordering::Relaxed) + grown > mem_cap() || res.try_grow(grown).is_err()) {
                    if debug {
                        eprintln!("intgroup: declined at {} MB (cap {} MB or the memory pool)", used.load(Ordering::Relaxed) >> 20, mem_cap() >> 20);
                    }
                    return Ok(None);
                }
                before = before.max(now);
                // past 2% of a known row count: if memory so far, scaled to every row, would
                // pass the cap, give the query back now rather than at the cap (URL keys: 4 GB
                // reached after ~70% of the scan, the work lost). A quarter more for the merge,
                // which copies a partition's entries while it works: 100M entries of 40 bytes
                // (3.7 GB) fit a 4 GB cap without it, ran 9.5 s against DataFusion's 6-15, and
                // pushed the table out of the page cache
                let s = seen.fetch_add(b.num_rows(), Ordering::Relaxed) + b.num_rows();
                if let Some(total) = expected_rows
                    && s * 50 >= total
                    && (used.load(Ordering::Relaxed) as f64 * 1.25 * total as f64 / s as f64) > mem_cap() as f64
                {
                    if debug {
                        eprintln!("intgroup: declined after {s} of {total} rows: {} MB projected", (used.load(Ordering::Relaxed) as f64 * total as f64 / s as f64) as usize >> 20);
                    }
                    return Ok(None);
                }
            }
            w.flush();
            Ok::<_, datafusion::error::DataFusionError>(Some((w, res)))
        });
    }
    let mut all = Vec::with_capacity(parts);
    let mut held = Vec::with_capacity(parts);
    while let Some(r) = tasks.join_next().await {
        match r.map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?? {
            Some((w, r)) => {
                all.push(w);
                held.push(r);
            }
            None => {
                tasks.abort_all();
                return Ok(None);
            }
        }
    }
    let t1 = std::time::Instant::now();
    let direct = all.iter().filter(|w| w.direct()).count();
    COLS_NS.store(0, Ordering::Relaxed);
    let schema = out_schema(&kinds, &sh.aggs, &arg_types, &key_types);
    let topk = topk_of(plan, &agg, &sh);
    if debug {
        eprintln!("intgroup: top-k {topk:?}");
    }
    let Some(batches) = G::merge(all, &kinds, &aks, &schema, &key_types, topk)? else { return Ok(None) };
    drop(held);
    if debug {
        eprintln!(
            "intgroup: {parts} inputs ({direct} scattering), scan+local {:.0} ms, partitions {:.0} ms (columns {:.0} ms of thread time), {} groups",
            (t1 - t0).as_secs_f64() * 1e3,
            t1.elapsed().as_secs_f64() * 1e3,
            COLS_NS.load(Ordering::Relaxed) as f64 / 1e6,
            batches.iter().map(|b| b.num_rows()).sum::<usize>()
        );
    }
    ANSWERED.fetch_add(1, Ordering::Relaxed);
    Ok(Some(substitute(plan, &agg, &sh, schema, batches, parts)?))
}

/// Whether any row filter sits below the aggregate.
fn filtered(p: &LogicalPlan) -> bool {
    match p {
        LogicalPlan::Filter(_) => true,
        LogicalPlan::TableScan(t) if !t.filters.is_empty() => true,
        _ => p.inputs().into_iter().any(filtered),
    }
}

/// The result's schema: keys (their own types), then one column per aggregate.
fn out_schema(kinds: &[(Kind, bool)], aggs: &[(Kind, Option<Expr>)], arg_types: &[Option<DataType>], key_types: &[DataType]) -> Arc<Schema> {
    let nk = key_types.len();
    let mut fields: Vec<Field> = key_types.iter().enumerate().map(|(i, t)| Field::new(format!("c{i}"), t.clone(), false)).collect();
    for (j, &(k, f)) in kinds.iter().enumerate() {
        let t = match (aggs[j].0, &arg_types[j]) {
            (Kind::Min | Kind::Max, Some(t)) => t.clone(),
            _ if k == Kind::Avg || (k == Kind::Sum && f) => DataType::Float64,
            _ => DataType::Int64,
        };
        fields.push(Field::new(format!("c{}", nk + j), t, true));
    }
    Arc::new(Schema::new(fields))
}

/// The aggregate columns of `rows.len()` groups. None: an integer SUM out of the i64 range.
fn agg_columns(rows: &[u64], st: &[P], na: usize, nk: usize, kinds: &[(Kind, bool)], schema: &Arc<Schema>) -> datafusion::error::Result<Option<Vec<ArrayRef>>> {
    let n = rows.len();
    // an integer sum that overflowed i64: DataFusion answers (and reports it)
    if st.iter().any(|p| p.n < 0) {
        return Ok(None);
    }
    let mut cols = Vec::with_capacity(kinds.len());
    let mut si = 0; // state index: aggregates but COUNT(*)
    for (j, &(k, f)) in kinds.iter().enumerate() {
        let sj = si;
        if k != Kind::CountStar {
            si += 1;
        }
        let st = |g: usize| &st[g * na + sj];
        let arr: ArrayRef = match (k, f) {
            (Kind::CountStar, _) => Arc::new(Int64Array::from(rows.iter().map(|&r| r as i64).collect::<Vec<_>>())),
            (Kind::Count, _) => Arc::new(Int64Array::from((0..n).map(|g| st(g).n).collect::<Vec<_>>())),
            (Kind::Sum, false) => {
                Arc::new((0..n).map(|g| (st(g).n > 0).then_some(st(g).i())).collect::<Int64Array>())
            }
            (Kind::Sum, true) => Arc::new((0..n).map(|g| (st(g).n > 0).then_some(st(g).f())).collect::<Float64Array>()),
            (Kind::Avg, false) => Arc::new((0..n).map(|g| (st(g).n > 0).then(|| st(g).i() as f64 / st(g).n as f64)).collect::<Float64Array>()),
            (Kind::Avg, true) => Arc::new((0..n).map(|g| (st(g).n > 0).then(|| st(g).f() / st(g).n as f64)).collect::<Float64Array>()),
            (Kind::Min | Kind::Max, _) => Arc::new((0..n).map(|g| (st(g).n > 0).then_some(st(g).i())).collect::<Int64Array>()),
        };
        cols.push(cast(&arr, schema.field(nk + j).data_type())?);
    }
    Ok(Some(cols))
}

/// `plan` with `agg` replaced by a scan of its result: the keys under their columns' names, the
/// derived group expressions computed from them, the aggregates under their names.
fn substitute(plan: &LogicalPlan, agg: &Aggregate, sh: &Shape, schema: Arc<Schema>, batches: Vec<RecordBatch>, parts: usize) -> datafusion::error::Result<LogicalPlan> {
    let nk = sh.keys.len();
    // the batches spread over the input's partitions, so what follows runs in parallel too
    let parts = parts.max(1);
    let mut by_part: Vec<Vec<RecordBatch>> = (0..parts).map(|_| Vec::new()).collect();
    for (i, b) in batches.into_iter().enumerate() {
        by_part[i % parts].push(b);
    }
    let mt = MemTable::try_new(schema, by_part)?;
    let scan = LogicalPlanBuilder::scan("__speedy_intgroup", provider_as_source(Arc::new(mt)), None)?.build()?;
    let mcols = scan.schema().columns();
    // 1. keys renamed to the key columns (qualified), aggregates kept as c<i>
    let mut first: Vec<Expr> = Vec::new();
    for (i, k) in sh.keys.iter().enumerate() {
        first.push(match k {
            Expr::Column(k) => Expr::Column(mcols[i].clone()).alias_qualified(k.relation.clone(), k.name.clone()),
            // an expression key: its value, under a name of its own
            _ => Expr::Column(mcols[i].clone()).alias(format!("__kx{i}")),
        });
    }
    for c in &mcols[nk..] {
        first.push(Expr::Column(c.clone()));
    }
    let step1 = LogicalPlanBuilder::from(scan).project(first)?.build()?;
    // 2. the aggregate's output columns: group expressions (evaluated over the keys), aggregates
    let ng = agg.group_expr.len();
    let mut second: Vec<Expr> = Vec::new();
    for ((q, f), i) in agg.schema.iter().zip(0..) {
        // aggregates as the type DataFusion gives them (SUM of an unsigned column is UInt64 ..)
        let e = if i < ng {
            match sh.keys.iter().position(|k| *k == agg.group_expr[i]) {
                Some(ki) if !matches!(agg.group_expr[i], Expr::Column(_)) => Expr::Column(Column::from_name(format!("__kx{ki}"))),
                _ => agg.group_expr[i].clone(),
            }
        } else { datafusion::prelude::cast(Expr::Column(Column::from_name(format!("c{}", nk + i - ng))), f.data_type().clone()) };
        second.push(e.alias_qualified(q.cloned(), f.name()));
    }
    let replacement = LogicalPlanBuilder::from(step1).project(second)?.build()?;
    let target = LogicalPlan::Aggregate(agg.clone());
    let mut done = false;
    let out = plan.clone().transform_down(|n| {
        if !done && n == target {
            done = true;
            return Ok(Transformed::new(replacement.clone(), true, TreeNodeRecursion::Jump));
        }
        Ok(Transformed::no(n))
    })?;
    Ok(out.data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_runs_equal_value_by_value() {
        let big = i64::MAX;
        for v in [vec![], vec![7], vec![3, -9, 4], vec![big, 1], vec![big, 1, -5], vec![i64::MIN, -1], vec![i64::MIN, 5], vec![big / 2, big / 2, 1], (-50_000..70_000).map(|i| i * 1_000_003).collect::<Vec<i64>>()] {
            for ak in [Ak::ISum, Ak::IMin, Ak::IMax] {
                let mut p = P::default();
                v.iter().for_each(|&x| p.merge(&P::int(x), ak));
                let q = whole_run(&v, ak);
                assert_eq!(q.n, p.n, "{} values", v.len());
                assert!(p.n < 0 || q.v == p.v, "{} values", v.len());
            }
        }
    }
}
