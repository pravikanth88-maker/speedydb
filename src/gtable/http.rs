// HTTP endpoints of general tables (`/tables`, `/t/<name>/...`). Times are raw values of the
// table's time column (Timestamp: its unit since the epoch; Date: days), group keys are given
// as text and returned as JSON values.
//
//   GET  /tables                        every table's info
//   POST /t/<name>/create               (admin) body `time=ts;value=a,b;group=g;schema=ts:ts_ns,...`
//   POST /t/<name>/ingest               (admin) CSV in column order (`?header=1`: with a header),
//                                       or line protocol (`?format=ilp[&precision=n|u|ms|s]`),
//                                       or an Arrow IPC stream (Content-Type
//                                       application/vnd.apache.arrow.stream)
//   GET  /t/<name>/info
//   GET  /t/<name>/agg?t0=&t1=&v=<col>&vmin=&g=<col>&keys=k1,k2&b=o:w:m[,o:w:m]
//   GET  /t/<name>/viewport?sort=<time or value col|none>&desc=1&offset=&limit=[&grid=1]
//   GET  /t/<name>/find?g=<col>&key=&t0=&t1=&limit=
//   GET  /t/<name>/ohlc?v=<col>&vol=<col>&g=<col>&key=&t0=&t1=&width=&origin=
//   GET  /t/<name>/latest?g=<col>&keys=k1,k2

use super::index::{self, AggReq, Bucket, Hit};
use super::{GTable, Snapshot, Tables};
use crate::catalog::Role;
use crate::server::json_escape;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

pub struct Resp {
    pub status: &'static str,
    pub ctype: &'static str,
    pub body: String,
}

/// A brush histogram (see `POST /t/<name>/brush`).
pub struct Brush {
    /// Bin layout: `counts[i]` covers times `lo + i*width ..= lo + (i+1)*width - 1`.
    pub lo: i64,
    pub width: i64,
    pub counts: Vec<u64>,
    pub count: u64,
    pub sum: f64,
    /// The time window actually counted: the brush's `t0..=t1` widened to whole cells
    /// (`exact`: the given bounds).
    pub t0_used: i64,
    pub t1_used: i64,
    pub st: index::AggStats,
    /// Every part came from `GTable::brush_cache`.
    pub cached: bool,
    /// Time spent (ms): time range, parts (cache and scans), tail scan.
    pub stages: [f64; 3],
}

/// Cells per chart (at most): a brush window is counted in whole cells, finer than any screen.
pub const BRUSH_CELLS: i64 = 4096;

/// Bin layout for `bins` bins over `lo..=hi`: the smallest power-of-two width whose aligned bins
/// cover the range, and the power-of-two cells per bin (`cells * bins <= BRUSH_CELLS`). Widths
/// only double as the table grows, so cached part histograms stay valid during ingest.
pub fn brush_layout(lo: i64, hi: i64, bins: i64) -> (i64, i64, i64) {
    let mut w = 1i64;
    loop {
        let o = lo.div_euclid(w) * w;
        if (hi - o) / w < bins || w > (1 << 61) {
            let mut c = 1i64;
            while c * 2 * bins <= BRUSH_CELLS && w % (c * 2) == 0 {
                c *= 2;
            }
            return (o, w, c);
        }
        w *= 2;
    }
}

/// Count, sum and `bins` time bins (over the table's whole time range) of rows with
/// `t_lo <= time <= t_hi` and `value >= vmin`.
///
/// Fast path: each part's histogram over fine cells (filtered by `vmin` only) is cached by part,
/// so dragging the window over the time axis or ingesting new rows scans only the tail and new
/// parts; the window is widened to whole cells (`t0_used..=t1_used`). `exact` counts the given
/// bounds instead, scanning every part.
pub fn brush(t: &GTable, snap: &Snapshot, t_lo: Option<i64>, t_hi: Option<i64>, vmin: Option<f64>, bins: i64, v: usize, exact: bool) -> Result<Brush, String> {
    let view = snap.view();
    let clock = Instant::now();
    let lap = |c: &mut Instant| {
        let ms = c.elapsed().as_secs_f64() * 1e3;
        *c = Instant::now();
        ms
    };
    let mut c = clock;
    let (lo, hi) = index::time_range(&view).unwrap_or((0, 1));
    let (o, width, cpb) = brush_layout(lo, hi, bins);
    let t_range = lap(&mut c);
    let mut st = index::AggStats::default();
    let fold = |cells: index::Cells, n: usize| {
        let mut h = vec![(0u64, 0f64); n];
        for (_, b, a) in cells.into_vec() {
            if let Some(c) = h.get_mut(b as usize) {
                c.0 += a.count;
                c.1 += a.sum;
            }
        }
        h
    };
    if exact {
        let req = AggReq { t0: t_lo, t1: t_hi, v, vmin, g: None, keys: None, buckets: vec![Bucket { o, w: width, m: bins - 1 }], m2: false, count_only: false };
        let (cells, s) = index::agg(&view, &req, 1)?;
        let h = fold(cells, bins as usize);
        let counts: Vec<u64> = h.iter().map(|x| x.0).collect();
        return Ok(Brush {
            lo: o,
            width,
            count: counts.iter().sum(),
            sum: h.iter().map(|x| x.1).sum(),
            counts,
            t0_used: t_lo.unwrap_or(i64::MIN),
            t1_used: t_hi.unwrap_or(i64::MAX),
            st: s,
            cached: false,
            stages: [t_range, lap(&mut c), 0.0],
        });
    }
    let (cw, ncells) = (width / cpb, bins * cpb);
    let req = AggReq { t0: None, t1: None, v, vmin, g: None, keys: None, buckets: vec![Bucket { o, w: cw, m: ncells - 1 }], m2: false, count_only: false };
    let hist = |view: &index::View| -> Result<(Vec<(u64, f64)>, index::AggStats), String> {
        let (cells, st) = index::agg(view, &req, 1)?;
        Ok((fold(cells, ncells as usize), st))
    };
    let fkey = [vmin.map_or(u64::MAX, f64::to_bits), v as u64, o as u64, cw as u64, ncells as u64, 0];
    let mut parts_h: Vec<Option<Arc<Vec<(u64, f64)>>>> = {
        let mut c = t.brush_cache.lock().unwrap();
        snap.parts
            .iter()
            .map(|p| {
                if let Some(h) = c.get(&(p.seq, fkey)) {
                    return Some(h.clone());
                }
                // A merged part holds exactly the rows of its inputs: add their histograms.
                let from: Option<Vec<Arc<Vec<(u64, f64)>>>> = (!p.merged_from.is_empty()).then(|| p.merged_from.iter().map(|s| c.get(&(*s, fkey)).cloned()).collect()).flatten();
                let from = from?;
                let mut h = vec![(0u64, 0f64); ncells as usize];
                for f in &from {
                    for (a, b) in h.iter_mut().zip(f.iter()) {
                        a.0 += b.0;
                        a.1 += b.1;
                    }
                }
                let h = Arc::new(h);
                c.insert((p.seq, fkey), h.clone());
                Some(h)
            })
            .collect()
    };
    let cached = parts_h.iter().all(Option::is_some);
    let missing: Vec<usize> = (0..parts_h.len()).filter(|&i| parts_h[i].is_none()).collect();
    let built: Vec<Result<(Vec<(u64, f64)>, index::AggStats), String>> = {
        use rayon::prelude::*;
        missing.par_iter().map(|&i| hist(&index::View { parts: vec![snap.parts[i].dash.as_ref()], tail: vec![] })).collect()
    };
    {
        let mut c = t.brush_cache.lock().unwrap();
        // About 64 KB per entry: at most ~256 MB.
        if c.len() + missing.len() > 4096 {
            c.clear();
        }
        for (&i, r) in missing.iter().zip(built) {
            let (h, s) = r?;
            st.granules_scanned += s.granules_scanned;
            st.granules_from_totals += s.granules_from_totals;
            let h = Arc::new(h);
            c.insert((snap.parts[i].seq, fkey), h.clone());
            parts_h[i] = Some(h);
        }
    }
    let t_parts = lap(&mut c);
    // Tail: full chunks from `GTable::brush_tail` (scanned once each), the last chunk every time.
    let mut tail_h = vec![(0u64, 0f64); ncells as usize];
    let mut ts = index::AggStats::default();
    {
        let full: Vec<&Arc<index::IndexCols>> = snap.tail_idx.iter().filter(|c| c.len() == index::GRANULE).collect();
        let (mut have, mut need) = (Vec::new(), Vec::new());
        {
            let bt = t.brush_tail.lock().unwrap();
            for c in &full {
                match (bt.key == fkey).then(|| bt.chunks.get(&(Arc::as_ptr(c) as usize))).flatten() {
                    Some((_, h)) => have.push(((*c).clone(), h.clone())),
                    None => need.push(*c),
                }
            }
        }
        let built: Vec<Result<(Arc<index::IndexCols>, Arc<Vec<(u32, u64, f64)>>, index::AggStats), String>> = {
            use rayon::prelude::*;
            need.par_iter()
                .map(|c| {
                    let (h, s) = hist(&index::View { parts: vec![], tail: vec![c.as_ref()] })?;
                    let sparse: Vec<(u32, u64, f64)> = h.iter().enumerate().filter(|(_, x)| x.0 > 0).map(|(i, x)| (i as u32, x.0, x.1)).collect();
                    Ok(((*c).clone(), Arc::new(sparse), s))
                })
                .collect()
        };
        for r in built {
            let (c, h, s) = r?;
            ts.granules_scanned += s.granules_scanned;
            ts.granules_from_totals += s.granules_from_totals;
            have.push((c, h));
        }
        for (_, h) in &have {
            for &(i, n, s) in h.iter() {
                tail_h[i as usize].0 += n;
                tail_h[i as usize].1 += s;
            }
        }
        let partial: Vec<&index::IndexCols> = snap.tail_idx.iter().filter(|c| c.len() != index::GRANULE).map(|c| c.as_ref()).collect();
        if !partial.is_empty() {
            let (h, s) = hist(&index::View { parts: vec![], tail: partial })?;
            ts.granules_scanned += s.granules_scanned;
            for (a, b) in tail_h.iter_mut().zip(h) {
                a.0 += b.0;
                a.1 += b.1;
            }
        }
        let mut bt = t.brush_tail.lock().unwrap();
        bt.key = fkey;
        bt.chunks = have.into_iter().map(|(c, h)| (Arc::as_ptr(&c) as usize, (c, h))).collect();
    }
    let t_tail = lap(&mut c);
    st.granules_scanned += ts.granules_scanned;
    st.granules_from_totals += ts.granules_from_totals;
    // The window in whole cells.
    let cell = |x: i64| (x.saturating_sub(o)).div_euclid(cw).clamp(-1, ncells);
    let c0 = t_lo.map_or(0, |x| cell(x).max(0));
    let c1 = t_hi.map_or(ncells - 1, |x| cell(x).min(ncells - 1));
    let mut counts = vec![0u64; bins as usize];
    let (mut count, mut sum) = (0u64, 0f64);
    if c0 <= c1 {
        for h in parts_h.iter().flatten().map(|h| h.as_slice()).chain(std::iter::once(tail_h.as_slice())) {
            for c in c0..=c1 {
                let (n, s) = h[c as usize];
                counts[(c / cpb) as usize] += n;
                count += n;
                sum += s;
            }
        }
    }
    let t0_used = if t_lo.is_some() { o + c0 * cw } else { i64::MIN };
    let t1_used = if t_hi.is_some() { o + (c1 + 1) * cw - 1 } else { i64::MAX };
    Ok(Brush { lo: o, width, counts, count, sum, t0_used, t1_used, st, cached, stages: [t_range, t_parts, t_tail] })
}

fn ok(body: String) -> Resp {
    Resp { status: "200 OK", ctype: "application/json", body }
}

fn err(status: &'static str, msg: &str) -> Resp {
    Resp { status, ctype: "application/json", body: format!("{{\"error\":\"{}\"}}", json_escape(msg)) }
}

pub fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < b.len() => {
                match u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz"), 16) {
                    Ok(x) => {
                        out.push(x);
                        i += 2;
                    }
                    Err(_) => out.push(b'%'),
                }
            }
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

struct Q<'a>(&'a HashMap<String, String>);
impl Q<'_> {
    fn s(&self, k: &str) -> Option<String> {
        self.0.get(k).map(|v| percent_decode(v))
    }
    fn i64(&self, k: &str) -> Result<Option<i64>, String> {
        self.s(k).map(|v| v.parse::<i64>().map_err(|_| format!("{k} must be an integer"))).transpose()
    }
    fn f64(&self, k: &str) -> Result<Option<f64>, String> {
        self.s(k).map(|v| v.parse::<f64>().map_err(|_| format!("{k} must be a number"))).transpose()
    }
    fn usize(&self, k: &str, d: usize) -> Result<usize, String> {
        Ok(self.s(k).map(|v| v.parse::<usize>().map_err(|_| format!("{k} must be a count"))).transpose()?.unwrap_or(d))
    }
}

fn value_col(t: &GTable, name: Option<String>) -> Result<usize, String> {
    match name {
        None => Ok(0),
        Some(n) => t.spec.values.iter().position(|v| *v == n).ok_or_else(|| format!("{n:?} is not a value column of {}", t.name)),
    }
}

fn group_col(t: &GTable, name: Option<String>) -> Result<Option<usize>, String> {
    match name {
        None => Ok(None),
        Some(n) => t.spec.groups.iter().position(|v| *v == n).map(Some).ok_or_else(|| format!("{n:?} is not a group column of {}", t.name)),
    }
}

fn f(x: f64) -> String {
    if x.is_finite() { format!("{x}") } else { "null".into() }
}

fn hits_json(t: &GTable, hits: &[Hit]) -> String {
    let keys: Vec<Vec<String>> = (0..t.group_cols.len()).map(|j| t.keys_json(j, hits.iter().map(|h| h.g[j]))).collect();
    let rows: Vec<String> = hits
        .iter()
        .enumerate()
        .map(|(i, h)| {
            let mut c = vec![h.t.to_string()];
            c.extend(h.v.iter().map(|x| f(*x)));
            c.extend(keys.iter().map(|k| k[i].clone()));
            format!("[{}]", c.join(","))
        })
        .collect();
    format!("[{}]", rows.join(","))
}

fn columns_json(t: &GTable) -> String {
    let mut c = vec![t.spec.time.clone()];
    c.extend(t.spec.values.iter().cloned());
    c.extend(t.spec.groups.iter().cloned());
    format!("[{}]", c.iter().map(|x| format!("\"{}\"", json_escape(x))).collect::<Vec<_>>().join(","))
}

fn keys_param(t: &GTable, g: usize, text: &str) -> Vec<u32> {
    text.split(',').filter(|s| !s.is_empty()).filter_map(|k| t.lookup_key(g, k)).collect()
}

/// Registers a new or opened table with SQL and starts its background fold/merge.
pub fn install(tables: &Tables, sql: &crate::sql::SqlEngine, t: Arc<GTable>) -> Result<(), String> {
    sql.register_provider(&t.name, Arc::new(super::sql::GTableProvider { table: t.clone() }))?;
    t.start_background();
    tables.map.write().unwrap().insert(t.name.clone(), t);
    super::txn::changed();
    Ok(())
}

/// The general tables as SQL's durable catalog: `CREATE TABLE` makes a general table under
/// `--data-dir` (roles from `WITH (time = .., value = .., group = .., bloom = .., ngram = ..,
/// pin = ..)`, or by default the first timestamp/date column as time, the first numeric column
/// as value and the first string column as group), `DROP TABLE` removes one.
pub struct SqlCatalog {
    pub tables: Arc<Tables>,
}

/// Roles of a new table from `WITH` options, the rest inferred from `schema`.
pub fn spec_from_options(schema: &datafusion::arrow::datatypes::Schema, options: &[(String, String)]) -> Result<super::Spec, String> {
    use datafusion::arrow::datatypes::DataType as T;
    let mut spec = super::Spec::default();
    let list = |v: &str| v.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect::<Vec<_>>();
    for (k, v) in options {
        match k.as_str() {
            "time" => spec.time = v.trim().to_string(),
            "value" | "values" => spec.values = list(v),
            "group" | "groups" => spec.groups = list(v),
            "bloom" => spec.bloom = list(v),
            "ngram" => spec.ngram = list(v),
            "pin" => spec.pin = matches!(v.trim(), "1" | "true"),
            "ttl" => spec.ttl_secs = super::parse_duration_secs(v)?,
            "dedup" => spec.dedup = Some(super::parse_dedup(v)),
            "primary_key" => {
                spec.dedup = Some(super::parse_dedup(v));
                spec.unique = true;
            }
            "partition" => spec.partition = super::Period::parse(v)?,
            "replace_key" => {
                let ks = list(v);
                if ks.is_empty() {
                    return Err("replace_key needs at least one column".into());
                }
                spec.replace_key = Some(ks);
            }
            "version" => {
                let ver = v.trim();
                if !ver.is_empty() {
                    spec.version = Some(ver.to_string());
                }
            }
            _ => return Err(format!("unknown table option {k:?} (time, value, group, bloom, ngram, pin, ttl, dedup, primary_key, partition, replace_key, version)")),
        }
    }
    let fields = schema.fields();
    if spec.time.is_empty() {
        spec.time = fields
            .iter()
            .find(|f| matches!(f.data_type(), T::Timestamp(..) | T::Date32 | T::Date64))
            .map(|f| f.name().clone())
            .ok_or("a durable table needs a time column: add a TIMESTAMP or DATE column, or name one with WITH (time = 'col'); CREATE TEMPORARY TABLE makes an in-memory table without one")?;
    }
    if spec.values.is_empty() {
        let v = fields
            .iter()
            .find(|f| *f.name() != spec.time && f.data_type().is_numeric())
            .map(|f| f.name().clone())
            .ok_or("a durable table needs a numeric value column, or name one with WITH (value = 'col')")?;
        spec.values.push(v);
    }
    if spec.groups.is_empty() && !options.iter().any(|(k, _)| k.starts_with("group")) {
        if let Some(g) = fields.iter().find(|f| matches!(f.data_type(), T::Utf8 | T::LargeUtf8 | T::Utf8View)) {
            spec.groups.push(g.name().clone());
        }
    }
    Ok(spec)
}

impl crate::sql::DurableCatalog for SqlCatalog {
    fn create(&self, engine: &crate::sql::SqlEngine, name: &str, schema: datafusion::arrow::datatypes::SchemaRef, options: &[(String, String)]) -> Result<(), String> {
        if name.is_empty() || name.starts_with('.') || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err("table names are letters, digits and _".into());
        }
        let root = self.tables.data_dir.as_ref().ok_or("durable tables need --data-dir")?;
        super::txn::may_write()?;
        let spec = spec_from_options(&schema, options)?;
        let dir = root.join(name);
        if dir.exists() {
            if dir.join("table.spec").exists() {
                return Err(format!("{} exists", dir.display()));
            }
            // left by a create that crashed before its spec was written (the spec is the
            // commit point: without it the directory is never opened)
            std::fs::remove_dir_all(&dir).map_err(|e| e.to_string())?;
        }
        let t = match GTable::open(name, &dir, Some(spec), Some(schema), self.tables.durable) {
            Ok(t) => t,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&dir); // a half-made table must not reopen
                return Err(e);
            }
        };
        install(&self.tables, engine, t)?;
        super::txn::confirmed()
    }

    fn has(&self, name: &str) -> bool {
        self.tables.get(name).is_some()
    }

    fn tables(&self) -> Option<Arc<super::Tables>> {
        Some(self.tables.clone())
    }

    fn add_columns(&self, engine: &crate::sql::SqlEngine, name: &str, fields: &[datafusion::arrow::datatypes::Field]) -> Result<(), String> {
        let _one = self.tables.altering.lock().unwrap();
        let t = self.tables.get(name).ok_or_else(|| format!("no table {name}"))?;
        if !t.views.read().unwrap().is_empty() || self.tables.map.read().unwrap().values().any(|s| s.views.read().unwrap().iter().any(|v| Arc::ptr_eq(&v.backing, &t))) {
            return Err(format!("table {name} feeds or holds a materialized view: drop the view first, and create it again after"));
        }
        for f in fields {
            if t.schema.index_of(f.name()).is_ok() {
                return Err(format!("table {name} has a column {}", f.name()));
            }
        }
        *self.tables.changing.write().unwrap() = Some(name.to_string());
        self.tables.changes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let done = (|| {
            self.tables.map.write().unwrap().remove(name);
            engine.deregister(name)?;
            // running queries, inserts and merges finish on the table as it is; then its log closes
            let t0 = std::time::Instant::now();
            while Arc::strong_count(&t) > 1 {
                if t0.elapsed() > std::time::Duration::from_secs(30) {
                    engine.register_provider(name, Arc::new(super::sql::GTableProvider { table: t.clone() }))?;
                    self.tables.map.write().unwrap().insert(name.to_string(), t.clone());
                    return Err(format!("table {name} is still in use; try again"));
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            let dir = t.dir.clone();
            drop(t);
            let added = super::add_columns(&dir, fields);
            // (on a thread of its own: opening may run queries, and this is inside one)
            let t = std::thread::scope(|s| s.spawn(|| GTable::open(name, &dir, None, None, self.tables.durable)).join()).map_err(|_| format!("table {name} did not open again; restart the server"))??;
            install(&self.tables, engine, t)?;
            added
        })();
        self.tables.changes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        *self.tables.changing.write().unwrap() = None;
        done?;
        super::txn::confirmed()
    }

    fn changes(&self) -> u64 {
        self.tables.changes.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn drop_table(&self, engine: &crate::sql::SqlEngine, name: &str) -> Result<(), String> {
        let root = self.tables.data_dir.as_ref().ok_or("dropping tables needs --data-dir")?;
        let t = self.tables.get(name).ok_or_else(|| format!("no table {name}"))?;
        if !t.views.read().unwrap().is_empty() {
            return Err(format!("table {name} feeds materialized views: drop them first (DROP MATERIALIZED VIEW)"));
        }
        if self.tables.map.read().unwrap().values().any(|s| s.views.read().unwrap().iter().any(|v| Arc::ptr_eq(&v.backing, &t))) {
            return Err(format!("{name} holds a materialized view: use DROP MATERIALIZED VIEW"));
        }
        if t.dir.parent() != Some(root.as_path()) {
            return Err(format!("table {name} was given on the command line ({}); stop the server and remove it there", t.dir.display()));
        }
        super::txn::may_write()?;
        self.tables.map.write().unwrap().remove(name);
        super::txn::changed();
        engine.deregister(name)?;
        // wait for queries and background work to let go (they hold the table), so its WAL is
        // closed before the directory moves (Windows cannot move open files)
        let t0 = std::time::Instant::now();
        while Arc::strong_count(&t) > 1 {
            if t0.elapsed() > std::time::Duration::from_secs(30) {
                self.tables.map.write().unwrap().insert(name.to_string(), t.clone());
                engine.register_provider(name, Arc::new(super::sql::GTableProvider { table: t.clone() }))?;
                return Err(format!("table {name} is still in use; try again"));
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let dir = t.dir.clone();
        drop(t);
        // moving it out is the commit point: a crash after it leaves no table, before it the table
        let trash = root.join(".dropped");
        std::fs::create_dir_all(&trash).map_err(|e| e.to_string())?;
        let to = trash.join(format!("{name}.{}", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos())));
        // (retried: the index builder may still hold one of its part files for a moment)
        crate::format::rename_retry(&dir, &to).map_err(|e| format!("drop {name}: {e}"))?;
        let _ = crate::format::fsync_dir(root);
        crate::fault::crash("drop_renamed");
        let _ = std::fs::remove_dir_all(&to);
        super::txn::confirmed()
    }
}

#[allow(clippy::too_many_arguments)]
pub fn handle(method: &str, path: &str, params: &HashMap<String, String>, headers: &HashMap<String, String>, body: &[u8], role: Role, tables: &Tables, sql: &crate::sql::SqlEngine) -> Resp {
    match route(method, path, params, headers, body, role, tables, sql) {
        Ok(r) => r,
        Err(e) if e.starts_with("busy:") => err("503 Service Unavailable", &e),
        Err(e) => err("400 Bad Request", &e),
    }
}

#[allow(clippy::too_many_arguments)]
fn route(method: &str, path: &str, params: &HashMap<String, String>, headers: &HashMap<String, String>, body: &[u8], role: Role, tables: &Tables, sql: &crate::sql::SqlEngine) -> Result<Resp, String> {
    if path == "/backup" && method == "POST" {
        if role != Role::Admin {
            return Ok(err("403 Forbidden", "backup needs the admin token"));
        }
        let to = params.get("to").ok_or("POST /backup?to=<new directory>")?;
        return super::backup::backup(tables, std::path::Path::new(to)).map(ok);
    }
    if path == "/tables" {
        let all: Vec<String> = tables.map.read().unwrap().values().map(|t| t.info_json()).collect();
        return Ok(ok(format!("{{\"tables\":[{}]}}", all.join(","))));
    }
    let rest = path.strip_prefix("/t/").ok_or("not found")?;
    let (name, op) = rest.split_once('/').ok_or("expected /t/<name>/<op>")?;
    let q = Q(params);
    if (method, op) == ("POST", "create") {
        if role != Role::Admin {
            return Ok(err("403 Forbidden", "creating a table needs the admin token"));
        }
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err("table names are letters, digits and _".into());
        }
        let Some(root) = &tables.data_dir else { return Err("creating tables is off (start the server with --data-dir)".into()) };
        if tables.get(name).is_some() {
            return Err(format!("table {name} exists"));
        }
        let text = std::str::from_utf8(body).map_err(|e| e.to_string())?.trim();
        let (_, _, spec, schema) = super::parse_table_arg(&format!("{name}={};{text}", root.join(name).display()))?;
        let schema = schema.ok_or("give the columns: schema=col:type,...")?;
        let t = GTable::open(name, &root.join(name), Some(spec), Some(schema), tables.durable)?;
        let info = t.info_json();
        install(tables, sql, t)?;
        return Ok(ok(info));
    }
    let t = tables.get(name).ok_or_else(|| format!("no table {name}"))?;
    let t0 = Instant::now();
    let ms = |t0: Instant| t0.elapsed().as_secs_f64() * 1e3;
    match (method, op) {
        ("GET", "info") => Ok(ok(t.info_json())),
        ("POST", "ingest") => {
            if role != Role::Admin {
                return Ok(err("403 Forbidden", "ingest needs the admin token"));
            }
            let arrow = headers.get("content-type").is_some_and(|c| c.starts_with("application/vnd.apache.arrow.stream"));
            let ilp = q.s("format").is_some_and(|f| f == "ilp" || f == "line");
            let b = if arrow {
                t.parse_arrow(body)?
            } else if ilp {
                t.parse_ilp(body, q.s("precision").as_deref().unwrap_or("n"))?
            } else {
                t.parse_csv(body, q.s("header").is_some_and(|h| h == "1" || h == "true"))?
            };
            let parse_ms = ms(t0);
            let n = t.commit(b)?;
            Ok(ok(format!(
                "{{\"accepted\":{n},\"rows\":{},\"tail_rows\":{},\"durable\":{},\"parse_ms\":{parse_ms:.3},\"ms\":{:.3}}}",
                t.rows(),
                t.tail_rows(),
                tables.durable,
                ms(t0)
            )))
        }
        ("GET", "agg") | ("POST", "agg") => {
            let g = group_col(&t, q.s("g"))?;
            let mut req = AggReq { t0: q.i64("t0")?, t1: q.i64("t1")?, v: value_col(&t, q.s("v"))?, vmin: q.f64("vmin")?, g, keys: None, buckets: Vec::new(), m2: false, count_only: false };
            if let Some(k) = q.s("keys") {
                let g = g.ok_or("keys= needs g=<group column>")?;
                req.keys = Some(keys_param(&t, g, &k));
            }
            if let Some(b) = q.s("b") {
                for spec in b.split(',') {
                    let p: Vec<i64> = spec.split(':').map(|x| x.parse::<i64>()).collect::<Result<_, _>>().map_err(|_| "b= is o:w:m[,o:w:m]")?;
                    let [o, w, m] = p[..] else { return Err("b= is o:w:m[,o:w:m]".into()) };
                    if w <= 0 || !(0..=100_000).contains(&m) {
                        return Err("bucket width must be > 0 and m in 0..=100000".into());
                    }
                    req.buckets.push(Bucket { o, w, m });
                }
                if req.buckets.len() > 2 {
                    return Err("at most two bucketings".into());
                }
            }
            let snap = t.snapshot();
            let groups = g.map_or(1, |g| t.group_count(g));
            let (cells, st) = index::agg(&snap.view(), &req, groups)?;
            let d = g.map(|g| t.dict(g));
            let rows: Vec<String> = cells
                .into_vec()
                .into_iter()
                .map(|(gid, b, a)| {
                    let key = d.as_ref().map_or("null".into(), |d| d.keys[gid as usize].to_json());
                    format!("[{key},{b},{},{},{},{}]", a.count, f(a.sum), f(a.min), f(a.max))
                })
                .collect();
            Ok(ok(format!(
                "{{\"cells\":[{}],\"columns\":[\"key\",\"bucket\",\"count\",\"sum\",\"min\",\"max\"],\"rows_total\":{},\"granules_from_totals\":{},\"granules_scanned\":{},\"ms\":{:.3}}}",
                rows.join(","),
                snap.rows(),
                st.granules_from_totals,
                st.granules_scanned,
                ms(t0)
            )))
        }
        ("POST", "brush") => {
            // The dashboard's brush over any table: body `t0,t1,vmin,bins[,value column]` (any
            // may be empty) -> count, sum and a time histogram of rows with t0 <= time <= t1
            // and value >= vmin. Bins (power-of-two widths) span the table's whole time range, so
            // new rows extend the chart. The window is counted in whole cells (reply: t0_used,
            // t1_used) from per-part histograms cached across calls; `?exact=1` counts the given
            // bounds by scanning. Same reply as `/brush` (also sent to the WebSocket clients).
            let text = std::str::from_utf8(body).map_err(|_| "brush body is not text")?;
            let tok: Vec<&str> = text.trim().split(',').map(str::trim).collect();
            let num = |i: usize| tok.get(i).filter(|s| !s.is_empty());
            let t_lo = num(0).map(|s| s.parse::<i64>()).transpose().map_err(|_| "brush: bad t0")?;
            let t_hi = num(1).map(|s| s.parse::<i64>()).transpose().map_err(|_| "brush: bad t1")?;
            let vmin = num(2).map(|s| s.parse::<f64>()).transpose().map_err(|_| "brush: bad vmin")?;
            let bins = num(3).map(|s| s.parse::<i64>()).transpose().map_err(|_| "brush: bad bins")?.unwrap_or(64).clamp(1, 1024);
            let v = value_col(&t, num(4).map(|s| s.to_string()))?;
            let t_snap = ms(t0);
            let snap = t.snapshot();
            let t_snap = ms(t0) - t_snap;
            let exact = q.s("exact").is_some_and(|x| x == "1" || x == "true");
            let Brush { lo, width, counts, count, sum, t0_used, t1_used, st, cached, stages } = brush(&t, &snap, t_lo, t_hi, vmin, bins, v, exact)?;
            let granules: usize = snap.parts.iter().map(|p| p.dash.granules.len()).sum::<usize>() + snap.tail_idx.len();
            Ok(ok(format!(
                "{{\"type\":\"brush\",\"table\":\"{}\",\"cached\":{cached},\"count\":{count},\"sum\":{},\"granules_scanned\":{},\"granules_from_totals\":{},\"granules_total\":{granules},\"live_rows\":{},\"bin_origin\":{lo},\"bin_width\":{width},\"t0_used\":{t0_used},\"t1_used\":{t1_used},\"exact\":{exact},\"stages_ms\":{{\"snapshot\":{t_snap:.3},\"range\":{:.3},\"parts\":{:.3},\"tail\":{:.3}}},\"bins\":[{}],\"ms\":{:.3}}}",
                json_escape(&t.name),
                f(sum),
                st.granules_scanned,
                st.granules_from_totals,
                t.tail_rows(),
                stages[0],
                stages[1],
                stages[2],
                counts.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(","),
                ms(t0)
            )))
        }
        ("GET", "viewport") => {
            // `sort=` a time or value column (default time), or `none` (storage order). The first
            // 100,000 rows come from a top-k over the index; deeper pages (or `grid=1`) from the
            // table's cached sort permutation (`grid.rs`), at any offset.
            let sort = q.s("sort").unwrap_or_else(|| t.spec.time.clone());
            let (offset, limit) = (q.usize("offset", 0)?, q.usize("limit", 100)?);
            if limit > 10_000 {
                return Err("limit must be at most 10000".into());
            }
            let desc = q.s("desc").is_some_and(|d| d == "1" || d == "true");
            let snap = t.snapshot();
            if sort == "none" {
                let (total, hits) = super::grid::page_storage(&t, &snap, offset as u64, limit)?;
                return Ok(ok(format!("{{\"columns\":{},\"rows\":{},\"total_rows\":{total},\"order\":\"storage\",\"ms\":{:.3}}}", columns_json(&t), hits_json(&t, &hits), ms(t0))));
            }
            let key = if sort == t.spec.time { None } else { Some(value_col(&t, Some(sort))?) };
            if offset + limit <= 100_000 && !q.s("grid").is_some_and(|g| g == "1") {
                let (hits, read) = index::topk(&snap.view(), key, desc, offset, limit, t.value_cols.len(), t.group_cols.len())?;
                return Ok(ok(format!("{{\"columns\":{},\"rows\":{},\"total_rows\":{},\"order\":\"topk\",\"granules_read\":{read},\"ms\":{:.3}}}", columns_json(&t), hits_json(&t, &hits), snap.rows(), ms(t0))));
            }
            let (hits, pi) = super::grid::page_sorted(&t, &snap, key, desc, offset as u64, limit)?;
            Ok(ok(format!(
                "{{\"columns\":{},\"rows\":{},\"total_rows\":{},\"order\":\"grid\",\"sort_backend\":\"{}\",\"main_rows\":{},\"small_rows\":{},\"sort_build_ms\":{:.1},\"ms\":{:.3}}}",
                columns_json(&t),
                hits_json(&t, &hits),
                pi.total,
                pi.backend,
                pi.main_rows,
                pi.small_rows,
                pi.build_ms,
                ms(t0)
            )))
        }
        ("GET", "find") => {
            let g = group_col(&t, q.s("g"))?.ok_or("find needs g=<group column>")?;
            let key = q.s("key").ok_or("find needs key=")?;
            let snap = t.snapshot();
            let (count, hits, read) = match t.lookup_key(g, &key) {
                Some(gid) => index::find(&snap.view(), g, gid, q.i64("t0")?.unwrap_or(i64::MIN), q.i64("t1")?.unwrap_or(i64::MAX), q.usize("limit", 100)?.min(100_000), t.value_cols.len(), t.group_cols.len())?,
                None => (0, Vec::new(), 0),
            };
            Ok(ok(format!("{{\"count\":{count},\"columns\":{},\"rows\":{},\"granules_read\":{read},\"ms\":{:.3}}}", columns_json(&t), hits_json(&t, &hits), ms(t0))))
        }
        ("GET", "ohlc") => {
            let v = value_col(&t, q.s("v"))?;
            let vol = match q.s("vol") {
                Some(c) => Some(value_col(&t, Some(c))?),
                None => None,
            };
            let snap = t.snapshot();
            let filter = match (group_col(&t, q.s("g"))?, q.s("key")) {
                (Some(g), Some(k)) => match t.lookup_key(g, &k) {
                    Some(gid) => Some((g, gid)),
                    None => return Ok(ok(format!("{{\"bars\":[],\"ms\":{:.3}}}", ms(t0)))),
                },
                (None, None) => None,
                _ => return Err("give both g= and key=, or neither".into()),
            };
            let width = q.i64("width")?.ok_or("ohlc needs width=")?;
            if width <= 0 {
                return Err("width must be > 0".into());
            }
            let (lo, hi) = (q.i64("t0")?.unwrap_or(i64::MIN), q.i64("t1")?.unwrap_or(i64::MAX));
            let bars = index::ohlc(&snap.view(), v, vol, filter, lo, hi, q.i64("origin")?.unwrap_or(0), width)?;
            if bars.len() > 1_000_000 {
                return Err("more than 1,000,000 bars: use a wider width or a shorter range".into());
            }
            let rows: Vec<String> = bars.iter().map(|b| format!("[{},{},{},{},{},{},{}]", b.bucket, f(b.open), f(b.high), f(b.low), f(b.close), b.count, f(b.volume))).collect();
            Ok(ok(format!("{{\"columns\":[\"bucket\",\"open\",\"high\",\"low\",\"close\",\"count\",\"volume\"],\"bars\":[{}],\"ms\":{:.3}}}", rows.join(","), ms(t0))))
        }
        ("GET", "latest") => {
            let g = group_col(&t, q.s("g"))?.or(if t.group_cols.is_empty() { None } else { Some(0) }).ok_or("latest needs a group column")?;
            let snap: Snapshot = t.snapshot();
            let keys = q.s("keys").map(|k| keys_param(&t, g, &k));
            let (hits, read) = index::latest(&snap.view(), g, keys.as_deref(), t.group_count(g), t.value_cols.len(), t.group_cols.len())?;
            Ok(ok(format!("{{\"columns\":{},\"rows\":{},\"granules_read\":{read},\"ms\":{:.3}}}", columns_json(&t), hits_json(&t, &hits), ms(t0))))
        }
        _ => Ok(err("404 Not Found", "not found")),
    }
}
