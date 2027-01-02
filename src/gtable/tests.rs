use super::index::{self, AggReq, Bucket};
use super::sql::{AsofJoin, GTableProvider};
use super::*;
use datafusion::arrow::array::{Float64Array, Int64Array, StringArray, TimestampNanosecondArray};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::datasource::MemTable;

fn tmpdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("spdb_gt_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn spec() -> Spec {
    Spec { time: "ts".into(), values: vec!["price".into(), "size".into()], groups: vec!["sym".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None }
}

fn schema() -> SchemaRef {
    parse_schema("ts:ts_ns,sym:str,price:f64,size:i64,note:str").unwrap()
}

/// Deterministic trades: `n` rows from row `start`, 7 symbols, prices with repeats and ties.
fn trades(start: i64, n: i64) -> RecordBatch {
    let ts: Vec<i64> = (start..start + n).map(|i| 1_000_000_000 + i * 1000 + (i * 7919 % 13) * 10).collect();
    let sym: Vec<Option<String>> = (start..start + n).map(|i| if i % 101 == 0 { None } else { Some(format!("S{}", (i * 31) % 7)) }).collect();
    let price: Vec<f64> = (start..start + n).map(|i| 100.0 + ((i * 37) % 1000) as f64 * 0.25).collect();
    let size: Vec<i64> = (start..start + n).map(|i| (i * 13) % 500 + 1).collect();
    let note: Vec<String> = (start..start + n).map(|i| format!("n{}", i % 3)).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(TimestampNanosecondArray::from(ts)),
            Arc::new(StringArray::from(sym)),
            Arc::new(Float64Array::from(price)),
            Arc::new(Int64Array::from(size)),
            Arc::new(StringArray::from(note)),
        ],
    )
    .unwrap()
}

fn rows_of(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for b in batches {
        let f: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap()).collect();
        for r in 0..b.num_rows() {
            out.push(f.iter().map(|x| x.value(r).to_string()).collect());
        }
    }
    out
}

fn ctx_with(t: &Arc<GTable>, all: &[RecordBatch]) -> SessionContext {
    let state = crate::sql::files::session_state(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
    let ctx = SessionContext::new_with_state(state);
    ctx.register_table("t", Arc::new(GTableProvider { table: t.clone() })).unwrap();
    ctx.register_table("r", Arc::new(MemTable::try_new(all.first().map_or_else(schema, |b| b.schema()), vec![all.to_vec()]).unwrap())).unwrap();
    ctx
}

const QUERIES: &[&str] = &[
    "SELECT COUNT(*), SUM(price), MIN(price), MAX(price), AVG(price) FROM {}",
    "SELECT sym, COUNT(*), SUM(size), MIN(size), MAX(size) FROM {} GROUP BY sym ORDER BY sym NULLS FIRST",
    "SELECT sym, COUNT(*), SUM(price) FROM {} WHERE ts >= TIMESTAMP '2001-09-09 01:46:41' AND ts < TIMESTAMP '2001-09-09 01:46:43' GROUP BY sym ORDER BY sym NULLS FIRST",
    "SELECT COUNT(*), SUM(price) FROM {} WHERE price >= 300 AND sym = 'S3'",
    "SELECT sym, MAX(price) FROM {} WHERE sym IN ('S1', 'S5', 'nope') GROUP BY sym ORDER BY sym",
    "SELECT COUNT(*), SUM(price) FROM {} WHERE sym = 'nope'",
    "SELECT sym, COUNT(*) FROM {} WHERE price > 349.75 GROUP BY sym ORDER BY sym NULLS FIRST",
    "SELECT note, COUNT(*), SUM(size) FROM {} GROUP BY note ORDER BY note",
    "SELECT * FROM {} WHERE size = 77 ORDER BY ts, price LIMIT 20",
    "SELECT sym, ts, price FROM {} ORDER BY price DESC, ts LIMIT 5",
    // several value columns, and linear expressions of one (C2)
    "SELECT COUNT(*), SUM(price), SUM(size), MIN(size), MAX(price), AVG(size) FROM {}",
    "SELECT sym, SUM(size + 1), SUM(size * 2), MIN(size - 3), MAX(10 - size), AVG(size + 1) FROM {} GROUP BY sym ORDER BY sym NULLS FIRST",
    "SELECT SUM(price * 0.5), MIN(price * -2), AVG(price + 0.25), SUM(size) FROM {} WHERE sym = 'S2' AND ts >= TIMESTAMP '2001-09-09 01:46:41'",
    // a value filter on one column with an aggregate of another: not from the index
    "SELECT SUM(size), COUNT(*) FROM {} WHERE price >= 300",
];

/// Aggregates over several value columns and over `a * column + b` come from the index.
#[test]
fn several_value_columns_and_linear_expressions_from_the_index() {
    let dir = tmpdir("affine");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    let all = vec![trades(0, 150_000), trades(150_000, 20_000)];
    t.commit(all[0].clone()).unwrap();
    t.fold(1).unwrap();
    t.commit(all[1].clone()).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let ctx = ctx_with(&t, &all);
    check_sql(&t, &all);
    let n = QUERIES.len();
    for (q, want) in QUERIES[n - 4..].iter().zip([1, 1, 1, 0]) {
        let used = rt.block_on(async { sql::rewrite_plan(ctx.sql(&q.replace("{}", "t")).await.unwrap().into_optimized_plan().unwrap()).unwrap().1 });
        assert_eq!(used, want, "{q}");
    }
}

/// Every query: the general table and the reference MemTable agree; returns how many of them
/// the index answered (fast path).
fn check_sql(t: &Arc<GTable>, all: &[RecordBatch]) -> usize {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let ctx = ctx_with(t, all);
    let mut fast = 0;
    for q in QUERIES {
        let (a, b) = (q.replace("{}", "t"), q.replace("{}", "r"));
        let (got, used) = rt.block_on(async {
            let plan = ctx.sql(&a).await.unwrap().into_optimized_plan().unwrap();
            let (plan, used) = sql::rewrite_plan(plan).unwrap();
            let got = datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap();
            (rows_of(&got), used)
        });
        let want = rt.block_on(async { rows_of(&ctx.sql(&b).await.unwrap().collect().await.unwrap()) });
        assert_eq!(got, want, "{a}");
        if used == 0 {
            let plan = rt.block_on(async { ctx.sql(&a).await.unwrap().into_optimized_plan().unwrap() });
            eprintln!("not from the index: {a}\n{}", plan.display_indent());
        }
        fast += used;
    }
    fast
}

/// Every part is ordered by (group, time): its index by dictionary id, its Vortex rows by the
/// group string (nulls first).
fn assert_parts_sorted(t: &Arc<GTable>) {
    let parts = t.state.read().unwrap().parts.clone();
    for p in &parts {
        let idx = p.dash.read_all().unwrap();
        let rank = key_ranks(&t.dict(0).keys);
        for i in 1..idx.len() {
            assert!((rank[idx.g[0][i - 1] as usize], idx.t[i - 1]) <= (rank[idx.g[0][i] as usize], idx.t[i]), "index of part {} unsorted at {i}", p.seq);
        }
        let (rt, _) = io();
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        // A declared ordering makes the Vortex scan return its splits in file order (it is
        // unordered otherwise); nothing here sorts.
        // (each file on its own, in file order; Vortex or SPB)
        let batches = rt.block_on(async {
            let state = ctx.state();
            let mut out = Vec::new();
            for f in &p.files {
                let lt = sorted_listing_table(&state, std::slice::from_ref(f), t.schema.clone(), vec![datafusion::prelude::col("ts").sort(true, true)]).unwrap();
                out.extend(ctx.read_table(lt).unwrap().collect().await.unwrap());
            }
            out
        });
        // Each group one contiguous run, time ascending inside it, runs in key order.
        let mut prev: Option<(Option<String>, i64)> = None;
        let mut done: std::collections::HashSet<Option<String>> = Default::default();
        let mut n = 0;
        let dict = t.dict(0);
        for b in &batches {
            // Adopted files may hold other physical types (e.g. string views): compare as these.
            let (tsc, symc, pc) = (
                cast(b.column(0), &DataType::Timestamp(TimeUnit::Nanosecond, None)).unwrap(),
                cast(b.column(1), &DataType::Utf8).unwrap(),
                cast(b.column(2), &DataType::Float64).unwrap(),
            );
            let ts = tsc.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
            let sym = symc.as_any().downcast_ref::<StringArray>().unwrap();
            let price = pc.as_any().downcast_ref::<Float64Array>().unwrap();
            for r in 0..b.num_rows() {
                let k = (sym.is_valid(r).then(|| sym.value(r).to_string()), ts.value(r));
                // Row n of the index is row n of the Vortex file.
                let key = match &k.0 {
                    None => Key::Null,
                    Some(s) => Key::S(s.clone()),
                };
                assert_eq!((idx.t[n], dict.ids[&key], idx.v[0][n]), (k.1, idx.g[0][n], price.value(r)), "part {}: index row {n} is not Vortex row {n}", p.seq);
                if let Some(pk) = &prev {
                    if pk.0 == k.0 {
                        assert!(pk.1 <= k.1, "Vortex rows of part {}: time goes back in {:?}", p.seq, k.0);
                    } else {
                        assert!(done.insert(pk.0.clone()), "Vortex rows of part {} ({} files, batches {:?}): {:?} in two runs at row {n}", p.seq, p.files.len(), batches.iter().map(|b| b.num_rows()).collect::<Vec<_>>(), pk.0);
                        assert!(!done.contains(&k.0), "Vortex rows of part {} ({} files, batches {:?}): {:?} in two runs at row {n}", p.seq, p.files.len(), batches.iter().map(|b| b.num_rows()).collect::<Vec<_>>(), k.0);
                    }
                }
                prev = Some(k);
                n += 1;
            }
        }
        assert_eq!(n as u64, p.rows);
    }
}

/// The streaming index merge writes the same file as sorting the whole merged index, with ties
/// (same group and time in several parts) kept in part order, and its rows line up with the
/// merged Vortex file.
#[test]
fn streaming_index_merge_equals_whole_merge() {
    let dir = tmpdir("smerge");
    let mut t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    Arc::get_mut(&mut t).unwrap().fold_order = SortParts::Group;
    let mut all = Vec::new();
    // Parts whose rows repeat the same timestamps: every part has ties with the others.
    for k in 0..6i64 {
        let mut b = trades(0, 70_000 + k * 3_000);
        let ts: Vec<i64> = (0..b.num_rows() as i64).map(|i| 1_000_000_000 + (i / 3) * 1000).collect();
        let mut cols = b.columns().to_vec();
        cols[0] = Arc::new(TimestampNanosecondArray::from(ts));
        let price: Vec<f64> = (0..b.num_rows() as i64).map(|i| (k * 1_000_000 + i) as f64).collect();
        cols[2] = Arc::new(Float64Array::from(price));
        b = RecordBatch::try_new(schema(), cols).unwrap();
        t.commit(b.clone()).unwrap();
        all.push(b);
        t.fold(1).unwrap();
    }
    assert_eq!(t.part_count(), 6);
    let parts = t.state.read().unwrap().parts.clone();
    let rank = t.ranks(&mut t.fold.lock().unwrap());
    let whole = dir.join("whole.dash");
    let streamed = dir.join("streamed.dash");
    let mut idx = IndexCols::new(2, 1);
    for p in &parts {
        idx.extend(&p.dash.read_all().unwrap());
    }
    if let Some(perm) = sort_perm(&idx, SortParts::Group, &rank) {
        idx = permute_idx(&idx, &perm);
    }
    index::write_dash(&whole, &idx, &index::build_granules(&idx)).unwrap();
    let mut w = index::DashWriter::create(&streamed, 2, 1).unwrap();
    let inputs: Vec<&DashPart> = parts.iter().map(|p| p.dash.as_ref()).collect();
    index::merge_sorted(&inputs, &rank, true, &mut w).unwrap();
    w.finish().unwrap();
    assert_eq!(std::fs::read(&whole).unwrap(), std::fs::read(&streamed).unwrap(), "streamed .dash differs from the whole-index merge");
    // And the table's own merge lines its index up with the merged Vortex file.
    assert_eq!(t.merge().unwrap(), 6);
    assert_parts_sorted(&t);
    check_sql(&t, &all);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A fold of over 2M rows is written as several Vortex files at once; the part stays in order
/// (each file sorted, file k before file k+1, rows lined up with the index) and answers right.
#[test]
fn large_fold_writes_files_in_parallel() {
    let dir = tmpdir("pfold");
    let mut t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    Arc::get_mut(&mut t).unwrap().fold_files = 4;
    Arc::get_mut(&mut t).unwrap().fold_order = SortParts::Group;
    let mut all = Vec::new();
    let mut start = 0;
    while start < 2_300_000 {
        let b = trades(start, 100_000);
        t.commit(b.clone()).unwrap();
        all.push(b);
        start += 100_000;
    }
    t.fold(1).unwrap();
    let parts = t.state.read().unwrap().parts.clone();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].files.len(), fold_split(2_300_000, 4));
    assert!(parts[0].files.len() > 1, "a 2.3M-row fold is split");
    assert_parts_sorted(&t);
    check_sql(&t, &all);
    drop(t);
    let t = GTable::open("t", &dir, None, None, true).unwrap();
    check_sql(&t, &all);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn general_table_ingest_fold_reopen_merge_and_sql() {
    let dir = tmpdir("main");
    let mut all = Vec::new();
    {
        let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
        let mut start = 0;
        for k in 0..6 {
            let n = 20_000 + k * 7_000;
            let b = trades(start, n);
            assert_eq!(t.commit(b.clone()).unwrap(), n as usize);
            all.push(b);
            start += n;
            if k == 2 {
                assert!(t.fold(1).unwrap() > 0);
                assert_eq!(t.part_count(), 1);
            }
        }
        assert!(t.tail_rows() > 0, "rows after the fold stay in the tail");
        // folds write time order; a merge sorts the part into (group, time) order
        assert!(!t.state.read().unwrap().parts[0].sorted);
        assert!(check_sql(&t, &all) >= 6, "aggregates answered from a time-ordered part");
        assert_eq!(t.sort_fresh().unwrap(), 1);
        assert_eq!(t.part_count(), 1);
        assert_parts_sorted(&t);
        assert!(check_sql(&t, &all) >= 6, "aggregates answered from the index");
    }
    // Reopen: the part from the manifest, the rest from the WAL.
    let t = GTable::open("t", &dir, None, None, true).unwrap();
    assert_eq!(t.part_count(), 1);
    assert_eq!(t.snapshot().rows(), all.iter().map(|b| b.num_rows() as u64).sum::<u64>());
    check_sql(&t, &all);
    // More parts, then a merge of the small ones.
    let mut start: i64 = all.iter().map(|b| b.num_rows() as i64).sum();
    for _ in 0..4 {
        let b = trades(start, 9_000);
        start += 9_000;
        t.commit(b.clone()).unwrap();
        all.push(b);
        t.fold(1).unwrap();
    }
    assert_eq!(t.part_count(), 5);
    assert_eq!(t.state.read().unwrap().parts.iter().filter(|p| !p.sorted).count(), 4);
    check_sql(&t, &all);
    // the unsorted parts persist as such (once a save point has written them to the MANIFEST;
    // before it they come back from the WAL)
    assert!(t.save_point(true).unwrap());
    drop(t);
    let t = GTable::open("t", &dir, None, None, true).unwrap();
    assert_eq!(t.state.read().unwrap().parts.iter().filter(|p| !p.sorted).count(), 4);
    assert_eq!(t.merge_with(Duration::ZERO).unwrap(), 5);
    {
        // a streaming k-way merge: the sorted part as it is, each time-ordered one sorted before it
        let plan = LAST_MERGE_PLAN.lock().unwrap().as_ref().and_then(|m| m.get(&t.dir).cloned()).unwrap_or_default();
        assert!(plan.contains("SortPreservingMergeExec") && !plan.contains("SortExec:"), "merge plan:\n{plan}");
    }
    assert_eq!(t.part_count(), 1);
    assert_parts_sorted(&t);
    check_sql(&t, &all);
    drop(t);
    let t = GTable::open("t", &dir, None, None, true).unwrap();
    assert_eq!(t.part_count(), 1);
    assert_eq!(t.tail_rows(), 0);
    check_sql(&t, &all);
    // The WAL was pruned down to at most the segments after the last folds.
    let segs = crate::storage::wal::list_wal_segments(&dir.join("wal")).unwrap();
    // (one more open than before R3, each starting a segment)
    assert!(segs.len() <= 4, "{} WAL segments left", segs.len());
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn index_operations_match_brute_force() {
    let dir = tmpdir("idx");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), false).unwrap();
    let mut all = Vec::new();
    let mut start = 0;
    for k in 0..5 {
        let n = 50_000 + 10_000 * k;
        let b = trades(start, n);
        start += n;
        t.commit(b.clone()).unwrap();
        all.push(b);
        if k % 2 == 1 {
            t.fold(1).unwrap();
        }
    }
    // brute-force rows: (t, price, size, sym key)
    let mut rows = Vec::new();
    for b in &all {
        let ts = b.column(0).as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
        let sym = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        let p = b.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        let s = b.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..b.num_rows() {
            rows.push((ts.value(i), p.value(i), s.value(i) as f64, if sym.is_null(i) { "null".to_string() } else { sym.value(i).to_string() }));
        }
    }
    let snap = t.snapshot();
    let view = snap.view();
    let (t_lo, t_hi) = (rows[1000].0, rows[200_000].0);
    // agg with buckets and vmin
    let req = AggReq { t0: Some(t_lo), t1: Some(t_hi), v: 0, vmin: Some(200.0), g: Some(0), keys: None, buckets: vec![Bucket { o: t_lo, w: (t_hi - t_lo) / 5, m: 4 }], m2: false, count_only: false };
    let (cells, stats) = index::agg(&view, &req, t.group_count(0)).unwrap();
    assert!(stats.granules_from_totals + stats.granules_scanned > 0);
    let d = t.dict(0);
    let mut got: Vec<(String, usize, u64, i64)> = cells.into_vec().into_iter().map(|(g, b, a)| (d.keys[g as usize].to_json().trim_matches('"').to_string(), b, a.count, (a.sum * 4.0).round() as i64)).collect();
    got.sort();
    let mut want: HashMap<(String, usize), (u64, i64)> = HashMap::new();
    let w = (t_hi - t_lo) / 5;
    for r in &rows {
        if r.0 >= t_lo && r.0 <= t_hi && r.1 >= 200.0 {
            let b = (((r.0 - t_lo) / w).min(4)) as usize;
            let e = want.entry((r.3.clone(), b)).or_default();
            e.0 += 1;
            e.1 += (r.1 * 4.0).round() as i64;
        }
    }
    let mut want: Vec<(String, usize, u64, i64)> = want.into_iter().map(|((g, b), (c, s))| (g, b, c, s)).collect();
    want.sort();
    assert_eq!(got, want);
    // full-range agg: all granules from totals
    let (cells, stats) = index::agg(&view, &AggReq { v: 1, g: Some(0), ..Default::default() }, t.group_count(0)).unwrap();
    assert_eq!(stats.granules_scanned, 1, "only the partial tail chunk is scanned (a full one has totals)");
    assert_eq!(cells.into_vec().iter().map(|c| c.2.count).sum::<u64>(), rows.len() as u64);

    // topk by price desc, offset 3
    let (hits, _) = index::topk(&view, Some(0), true, 3, 10, 2, 1).unwrap();
    let mut order: Vec<usize> = (0..rows.len()).collect();
    order.sort_by(|&a, &b| rows[b].1.total_cmp(&rows[a].1).then(rows[a].0.cmp(&rows[b].0)).then(a.cmp(&b)));
    let want: Vec<(i64, f64)> = order[3..13].iter().map(|&i| (rows[i].0, rows[i].1)).collect();
    assert_eq!(hits.iter().map(|h| (h.t, h.v[0])).collect::<Vec<_>>(), want);
    // topk by time ascending
    let (hits, _) = index::topk(&view, None, false, 0, 5, 2, 1).unwrap();
    let mut order: Vec<usize> = (0..rows.len()).collect();
    order.sort_by_key(|&i| (rows[i].0, i));
    assert_eq!(hits.iter().map(|h| h.t).collect::<Vec<_>>(), order[..5].iter().map(|&i| rows[i].0).collect::<Vec<_>>());

    // find
    let gid = t.lookup_key(0, "S4").unwrap();
    let (count, hits, _) = index::find(&view, 0, gid, i64::MIN, i64::MAX, 7, 2, 1).unwrap();
    let want: Vec<&(i64, f64, f64, String)> = rows.iter().filter(|r| r.3 == "S4").collect();
    assert_eq!(count, want.len() as u64);
    assert_eq!(hits.iter().map(|h| h.t).collect::<Vec<_>>(), want[..7].iter().map(|r| r.0).collect::<Vec<_>>());

    // ohlc for S2 in 1 ms bars
    let gid = t.lookup_key(0, "S2").unwrap();
    let bars = index::ohlc(&view, 0, Some(1), Some((0, gid)), i64::MIN, i64::MAX, 0, 1_000_000).unwrap();
    let mut want: BTreeMap<i64, (f64, f64, f64, f64, u64, f64, (i64, usize), (i64, usize))> = BTreeMap::new();
    for (i, r) in rows.iter().enumerate().filter(|(_, r)| r.3 == "S2") {
        let b = r.0.div_euclid(1_000_000) * 1_000_000;
        let e = want.entry(b).or_insert((r.1, r.1, r.1, r.1, 0, 0.0, (r.0, i), (r.0, i)));
        e.1 = e.1.max(r.1);
        e.2 = e.2.min(r.1);
        e.4 += 1;
        e.5 += r.2;
        if (r.0, i) < e.6 {
            e.6 = (r.0, i);
            e.0 = r.1;
        }
        if (r.0, i) >= e.7 {
            e.7 = (r.0, i);
            e.3 = r.1;
        }
    }
    assert_eq!(bars.len(), want.len());
    for (b, (k, w)) in bars.iter().zip(&want) {
        assert_eq!((b.bucket, b.open, b.high, b.low, b.close, b.count, b.volume), (*k, w.0, w.1, w.2, w.3, w.4, w.5));
    }

    // latest by sym
    let (hits, _) = index::latest(&view, 0, None, t.group_count(0), 2, 1).unwrap();
    let mut want: HashMap<String, (i64, usize)> = HashMap::new();
    for (i, r) in rows.iter().enumerate() {
        let e = want.entry(r.3.clone()).or_insert((r.0, i));
        if (r.0, i) > *e {
            *e = (r.0, i);
        }
    }
    assert_eq!(hits.len(), want.len());
    for h in &hits {
        let k = d.keys[h.g[0] as usize].to_json().trim_matches('"').to_string();
        assert_eq!((h.t, h.v[0]), (want[&k].0, rows[want[&k].1].1), "{k}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn asof_join_matches_brute_force() {
    asof_brute_force(false);
}

/// The same answers from the sorted-stream merge (asof_stream.rs), batches of 1000 rows so a
/// key's run and the matched rows cross batches.
#[test]
fn asof_join_streamed_matches_brute_force() {
    let before = super::sql::ASOF_STREAMED.load(std::sync::atomic::Ordering::Relaxed);
    asof_brute_force(true);
    assert!(super::sql::ASOF_STREAMED.load(std::sync::atomic::Ordering::Relaxed) >= before + 2);
}

fn asof_brute_force(stream: bool) {
    let (trades, ntn) = if stream { ("trades_s", "nt_s") } else { ("trades", "nt") };
    if stream {
        let mut f = super::sql::FORCE_STREAM.lock().unwrap();
        f.insert(trades.into());
        f.insert(ntn.into());
    }
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let ctx = SessionContext::new();
    // quotes: bid per (sym, time); trades: price per (sym, time)
    let qs = parse_schema("ts:i64,sym:str,bid:f64").unwrap();
    let ts_ = parse_schema("ts:i64,sym:str,price:f64").unwrap();
    let qn = 20_000;
    let qb = RecordBatch::try_new(
        qs.clone(),
        vec![
            Arc::new(Int64Array::from((0..qn).map(|i| (i * 37) % 50_000).collect::<Vec<_>>())),
            Arc::new(StringArray::from((0..qn).map(|i| format!("S{}", i % 5)).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..qn).map(|i| i as f64).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    let tn = 5_000;
    let tb = RecordBatch::try_new(
        ts_.clone(),
        vec![
            Arc::new(Int64Array::from((0..tn).map(|i| (i * 101) % 50_000 - 5).collect::<Vec<_>>())),
            Arc::new(StringArray::from((0..tn).map(|i| format!("S{}", i % 6)).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..tn).map(|i| i as f64 * 0.5).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    let qparts: Vec<RecordBatch> = (0..qb.num_rows()).step_by(1000).map(|o| qb.slice(o, 1000.min(qb.num_rows() - o))).collect();
    ctx.register_table("quotes", Arc::new(MemTable::try_new(qs, vec![qparts]).unwrap())).unwrap();
    let tparts: Vec<RecordBatch> = (0..tb.num_rows()).step_by(1000).map(|o| tb.slice(o, 1000.min(tb.num_rows() - o))).collect();
    ctx.register_table(trades, Arc::new(MemTable::try_new(ts_, vec![tparts]).unwrap())).unwrap();
    ctx.register_udtf("asof_join", Arc::new(AsofJoin::new(&ctx)));
    let got = rt.block_on(async {
        rows_of(&ctx.sql(&format!("SELECT ts, sym, price, right_ts, bid FROM asof_join('{trades}', 'quotes', 'ts', 'sym') ORDER BY ts, sym, price")).await.unwrap().collect().await.unwrap())
    });
    // brute force: per trade, the quote with the same sym and the greatest ts <= trade ts
    // (ties: the later quote row)
    let qt = qb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let qsym = qb.column(1).as_any().downcast_ref::<StringArray>().unwrap();
    let mut want = Vec::new();
    for i in 0..tn as usize {
        let t = (i as i64 * 101) % 50_000 - 5;
        let s = format!("S{}", i % 6);
        let mut best: Option<(i64, usize)> = None;
        for j in 0..qn as usize {
            if qsym.value(j) == s && qt.value(j) <= t && best.is_none_or(|b| (qt.value(j), j) > b) {
                best = Some((qt.value(j), j));
            }
        }
        let (rts, bid) = match best {
            Some((x, j)) => (x.to_string(), format!("{:?}", j as f64)),
            None => (String::new(), String::new()),
        };
        want.push(vec![t.to_string(), s, format!("{:?}", i as f64 * 0.5), rts, bid]);
    }
    let fmt = |v: &mut Vec<Vec<String>>| {
        for r in v.iter_mut() {
            for c in r.iter_mut() {
                if let Ok(x) = c.parse::<f64>() {
                    *c = format!("{x}");
                }
            }
        }
        v.sort();
    };
    let (mut got, mut want) = (got, want);
    fmt(&mut got);
    fmt(&mut want);
    assert_eq!(got, want);

    // NULL keys and times match nothing (not even each other); a projection of one column works.
    let nq = RecordBatch::try_new(
        parse_schema("ts:i64,sym:str,bid:f64").unwrap(),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, Some(1), Some(2)])),
            Arc::new(StringArray::from(vec![None, Some("A"), Some("A"), Some("B")])),
            Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0, 40.0])),
        ],
    )
    .unwrap();
    let nt = RecordBatch::try_new(
        parse_schema("ts:i64,sym:str,price:f64").unwrap(),
        vec![
            Arc::new(Int64Array::from(vec![Some(5), Some(5), None, Some(1)])),
            Arc::new(StringArray::from(vec![None, Some("A"), Some("A"), Some("B")])),
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])),
        ],
    )
    .unwrap();
    ctx.register_table("nq", Arc::new(MemTable::try_new(nq.schema(), vec![vec![nq]]).unwrap())).unwrap();
    ctx.register_table(ntn, Arc::new(MemTable::try_new(nt.schema(), vec![vec![nt]]).unwrap())).unwrap();
    let got = rt.block_on(async {
        rows_of(&ctx.sql(&format!("SELECT price, bid FROM asof_join('{ntn}', 'nq', 'ts', 'sym') ORDER BY price")).await.unwrap().collect().await.unwrap())
    });
    let want: Vec<Vec<String>> = [["1", ""], ["2", "30"], ["3", ""], ["4", ""]].iter().map(|r| r.iter().map(|x| x.to_string()).collect()).collect();
    let norm = |v: Vec<Vec<String>>| -> Vec<Vec<String>> {
        v.into_iter().map(|r| r.into_iter().map(|c| c.parse::<f64>().map(|x| format!("{x}")).unwrap_or(c)).collect()).collect()
    };
    assert_eq!(norm(got), want);
}

/// ASOF between two general tables (parts sorted at fold, plus a live tail) is answered from
/// their indexes and equals the same join over in-memory tables; NULL keys never match; a NaN
/// value sends it back to the column path, with the same answer.
#[test]
fn asof_join_from_the_index_equals_the_column_path() {
    use std::sync::atomic::Ordering::Relaxed;
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let qs = parse_schema("ts:ts_ns,sym:str,bid:f64,ask:f64").unwrap();
    let ts_ = parse_schema("ts:ts_ns,sym:str,price:f64").unwrap();
    let quotes = |a: i64, n: i64, nan: bool| {
        RecordBatch::try_new(
            qs.clone(),
            vec![
                Arc::new(TimestampNanosecondArray::from((a..a + n).map(|i| (i * 37) % 90_000 * 1000).collect::<Vec<_>>())),
                Arc::new(StringArray::from((a..a + n).map(|i| if i % 97 == 0 { None } else { Some(format!("S{}", i % 7)) }).collect::<Vec<_>>())),
                Arc::new(Float64Array::from((a..a + n).map(|i| if nan && i == a { f64::NAN } else { 100.0 + (i % 400) as f64 * 0.25 }).collect::<Vec<_>>())),
                Arc::new(Float64Array::from((a..a + n).map(|i| 100.5 + (i % 400) as f64 * 0.25).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    };
    let trades = |a: i64, n: i64| {
        RecordBatch::try_new(
            ts_.clone(),
            vec![
                Arc::new(TimestampNanosecondArray::from((a..a + n).map(|i| ((i * 101) % 90_000 - 3) * 1000).collect::<Vec<_>>())),
                Arc::new(StringArray::from((a..a + n).map(|i| if i % 89 == 0 { None } else { Some(format!("S{}", i % 8)) }).collect::<Vec<_>>())),
                Arc::new(Float64Array::from((a..a + n).map(|i| i as f64 * 0.5).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    };
    for nan in [false, true] {
        let dir = tmpdir(if nan { "asofnan" } else { "asofidx" });
        let qspec = Spec { time: "ts".into(), values: vec!["bid".into(), "ask".into()], groups: vec!["sym".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
        let tspec = Spec { time: "ts".into(), values: vec!["price".into()], groups: vec!["sym".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
        let q = GTable::open("q", &dir.join("q"), Some(qspec), Some(qs.clone()), false).unwrap();
        let t = GTable::open("t", &dir.join("t"), Some(tspec), Some(ts_.clone()), false).unwrap();
        let (qa, qb, ta, tb) = (quotes(0, 60_000, nan), quotes(60_000, 30_000, false), trades(0, 15_000), trades(15_000, 5_000));
        q.commit(qa.clone()).unwrap();
        t.commit(ta.clone()).unwrap();
        q.fold(1).unwrap();
        t.fold(1).unwrap();
        q.commit(qb.clone()).unwrap();
        t.commit(tb.clone()).unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("q", Arc::new(GTableProvider { table: q.clone() })).unwrap();
        ctx.register_table("t", Arc::new(GTableProvider { table: t.clone() })).unwrap();
        ctx.register_table("mq", Arc::new(MemTable::try_new(qs.clone(), vec![vec![qa, qb]]).unwrap())).unwrap();
        ctx.register_table("mt", Arc::new(MemTable::try_new(ts_.clone(), vec![vec![ta, tb]]).unwrap())).unwrap();
        ctx.register_udtf("asof_join", Arc::new(AsofJoin::new(&ctx)));
        let q1 = "SELECT ts, price, right_ts, bid, ask FROM asof_join('{t}', '{q}', 'ts', 'sym') ORDER BY ts, price";
        let before = sql::ASOF_FROM_INDEX.load(Relaxed);
        let got = rt.block_on(async { rows_of(&ctx.sql(&q1.replace("{t}", "t").replace("{q}", "q")).await.unwrap().collect().await.unwrap()) });
        let used = sql::ASOF_FROM_INDEX.load(Relaxed) - before;
        let want = rt.block_on(async { rows_of(&ctx.sql(&q1.replace("{t}", "mt").replace("{q}", "mq")).await.unwrap().collect().await.unwrap()) });
        assert_eq!(got.len(), 20_000);
        assert_eq!(got, want, "nan = {nan}");
        assert_eq!(used, if nan { 0 } else { 1 }, "index path used (nan = {nan})");
        // NULL-key trades and trades of a symbol quotes lack (S7) have no match
        assert!(got.iter().filter(|r| r[3].is_empty()).count() > 2_000);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Granule k of each part's index describes the rows at granule k's place in the part's files.
/// Scans leave out rows by that, so a difference is rows missing from answers. `ties`: rows of
/// one time and group may lie on either side of a border that `DashPart::tied` names.
fn index_differs_from_files(t: &Arc<GTable>, ties: bool) -> Option<String> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let cols: Vec<String> = std::iter::once(t.time_col).chain(t.value_cols.iter().copied()).chain(t.group_cols.iter().copied()).map(|c| t.schema.field(c).name().clone()).collect();
    let cols: Vec<&str> = cols.iter().map(String::as_str).collect();
    for p in &t.state.read().unwrap().parts.clone() {
        let mut want = IndexCols::new(t.value_cols.len(), t.group_cols.len());
        for f in &p.files {
            // one partition with a declared order: file order (nothing here sorts)
            let read = io().0.block_on(async {
                let lt = sorted_listing_table(&ctx.state(), std::slice::from_ref(f), t.schema.clone(), vec![datafusion::prelude::col(cols[0]).sort(true, true)]).unwrap();
                ctx.read_table(lt).unwrap().select_columns(&cols).unwrap().collect().await.unwrap()
            });
            for b in read {
                want.extend(&t.encode_index_cols(&b, 0, 1, 1 + t.value_cols.len()).unwrap());
            }
        }
        let got = p.dash.read_all().unwrap();
        if got.len() != want.len() {
            return Some(format!("part {}: {} rows in the index, {} in the files", p.seq, got.len(), want.len()));
        }
        for from in (0..got.len()).step_by(index::GRANULE) {
            let rows = |x: &IndexCols| {
                let mut r: Vec<_> = (from..(from + index::GRANULE).min(x.len())).map(|i| (x.t[i], x.g.iter().map(|c| c[i]).collect::<Vec<_>>(), x.v.iter().map(|c| c[i].to_bits()).collect::<Vec<_>>())).collect();
                r.sort_unstable();
                r
            };
            let (mut a, mut b) = (rows(&got), rows(&want));
            if a != b && ties {
                let k = from / index::GRANULE;
                let edges: Vec<(i64, u32)> = [(k > 0 && p.dash.tied(k - 1, true)).then_some(from), p.dash.tied(k, true).then(|| from + index::GRANULE - 1)].into_iter().flatten().map(|i| (got.t[i], got.g[0][i])).collect();
                a.retain(|r| !edges.contains(&(r.0, r.1[0])));
                b.retain(|r| !edges.contains(&(r.0, r.1[0])));
            }
            if a != b {
                let n = a.iter().zip(&b).filter(|(x, y)| x != y).count();
                return Some(format!("part {}, granule {}: {n} rows differ", p.seq, from / index::GRANULE));
            }
        }
    }
    None
}

/// A fold of many batches in nearly time order keeps them as they came: the file must hold them
/// in that order too (written through a plan of several partitions they were shuffled, and
/// filters on time or group left out rows). Also after rows are dropped by time, and in a table
/// an older build left so.
#[test]
fn folds_of_many_batches_write_the_order_their_index_has() {
    use datafusion::prelude::{col, lit};
    let dir = tmpdir("fold_order");
    let open = |new: bool| GTable::open("t", &dir, new.then(spec), new.then(schema), false).unwrap();
    let t = open(true);
    // time steps of 2,000 rows, one symbol per batch, so a shuffle shows
    let batch = |k: i64| {
        let r = k * 5_000..(k + 1) * 5_000;
        RecordBatch::try_new(schema(), vec![
            Arc::new(TimestampNanosecondArray::from_iter_values(r.clone().map(|i| i ^ 1))),
            Arc::new(StringArray::from_iter_values(r.clone().map(|_| format!("S{}", k / 8)))),
            Arc::new(Float64Array::from_iter_values(r.clone().map(|i| i as f64))),
            Arc::new(Int64Array::from_iter_values(r.clone())),
            Arc::new(StringArray::from_iter_values(r.map(|i| format!("n{}", i % 1000)))),
        ]).unwrap()
    };
    let batches: Vec<RecordBatch> = (0..120).map(batch).collect();
    for b in &batches {
        t.commit(b.clone()).unwrap();
    }
    t.fold(1).unwrap();
    assert!(!t.state.read().unwrap().parts[0].sorted, "kept in arrival order");
    assert_eq!(index_differs_from_files(&t, false), None, "folded");
    t.drop_before(123_457).unwrap();
    assert_eq!(index_differs_from_files(&t, false), None, "rows dropped by time");
    // what the older build did: an index in another order than the file, and no mark
    let dash = t.state.read().unwrap().parts[0].dash_file.clone();
    let mut idx = DashPart::open(&dash).unwrap().read_all().unwrap();
    drop(t);
    idx.t.reverse();
    idx.v.iter_mut().for_each(|c| c.reverse());
    idx.g.iter_mut().for_each(|c| c.reverse());
    index::write_dash(&dash, &idx, &index::build_granules(&idx)).unwrap();
    std::fs::remove_file(dir.join(super::IN_ORDER)).unwrap();
    let t = open(false);
    assert_eq!(index_differs_from_files(&t, false), None, "index made again");
    assert!(dir.join(super::IN_ORDER).exists());
    let ctx = ctx_with(&t, &[]);
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let n = rt.block_on(async { ctx.table("t").await.unwrap().filter(col("sym").eq(lit("S9"))).unwrap().count().await.unwrap() });
    assert_eq!(n, 40_000);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Through every way a part is made, with many rows of equal time and group (their order is
/// free, so an index and a file sorted apart could disagree).
#[test]
fn part_indexes_describe_the_rows_at_their_place() {
    use datafusion::prelude::{col, lit};
    let mut bad: std::collections::BTreeMap<String, usize> = Default::default();
    // rows of `from..`: 20,000 to a time, two groups
    let rows = |from: i64, n: i64| {
        let r = from..from + n;
        RecordBatch::try_new(schema(), vec![
            Arc::new(TimestampNanosecondArray::from_iter_values(r.clone().map(|i| i / 20_000))),
            Arc::new(StringArray::from_iter_values(r.clone().map(|i| if i % 3 == 0 { "A" } else { "B" }))),
            Arc::new(Float64Array::from_iter_values(r.clone().map(|i| i as f64))),
            Arc::new(Int64Array::from_iter_values(r.clone().map(|i| i * 7919 % 100_003))),
            Arc::new(StringArray::from_iter_values(r.map(|i| format!("n{}", i % 1000)))),
        ]).unwrap()
    };
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let src = tmpdir("place_src");
    std::fs::create_dir_all(&src).unwrap();
    let pq = src.join("in.parquet");
    rt.block_on(async {
        SessionContext::new().read_batches((0..8).map(|k| rows(k * 60_000, 60_000)).collect::<Vec<_>>()).unwrap().write_parquet(pq.to_str().unwrap(), Default::default(), None).await.unwrap();
    });
    for round in 0..4 {
        for kind in [crate::sql::files::FileKind::Spb, crate::sql::files::FileKind::Vortex] {
            let dir = tmpdir("place");
            rt.block_on(crate::sql::files::import_as(&pq, &dir, None, 256, true, Some(kind))).unwrap();
            let t = GTable::open("t", &dir, Some(spec()), None, false).unwrap();
            let mut check = |what: &str| {
                if let Some(e) = index_differs_from_files(&t, matches!(what, "sorted" | "merged")) {
                    *bad.entry(format!("{kind:?} {what}: {e}")).or_default() += 1;
                }
            };
            check("adopted");
            if round % 2 == 0 {
                t.update_where(col("price").lt(lit(1000.0)), vec![(3, lit(5i64))]).unwrap();
                check("updated");
            }
            t.delete_where(col("size").eq(lit(77i64))).unwrap();
            check("deleted");
            while t.resort().unwrap() {}
            check("sorted");
            t.delete_where(col("size").eq(lit(78i64))).unwrap();
            check("deleted from sorted");
            for k in 0..4 {
                t.commit(rows(480_000 + k * 50_000, 50_000)).unwrap();
                t.fold(1).unwrap();
            }
            check("folded");
            while t.merge().unwrap() > 0 {}
            check("merged");
            // single rows by a value: one granule holds each
            let ctx = ctx_with(&t, &[]);
            let n: i64 = (0..680_000i64).step_by(1733).filter(|&i| i >= 1000).map(|i| {
                let b = rt.block_on(async { ctx.sql(&format!("SELECT COUNT(note) FROM t WHERE price = {i}")).await.unwrap().collect().await.unwrap() });
                (b[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0) != (i * 7919 % 100_003 != 77 && (i >= 480_000 || i * 7919 % 100_003 != 78)) as i64) as i64
            }).sum();
            if n > 0 {
                *bad.entry(format!("{kind:?}: {n} rows not found")).or_default() += 1;
            }
            drop(t);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
    // an index left by an earlier build, in another order than the file: made again at open
    let dir = tmpdir("place_old");
    rt.block_on(crate::sql::files::import_as(&pq, &dir, None, 256, true, None)).unwrap();
    drop(GTable::open("t", &dir, Some(spec()), None, false).unwrap());
    let (new, old) = (dir.join("parts/adopted-000001.dash"), dir.join("parts/adopt-000001.dash"));
    let mut idx = DashPart::open(&new).unwrap().read_all().unwrap();
    idx.t.reverse();
    idx.v.iter_mut().for_each(|c| c.reverse());
    idx.g.iter_mut().for_each(|c| c.reverse());
    index::write_dash(&old, &idx, &index::build_granules(&idx)).unwrap();
    std::fs::remove_file(&new).unwrap();
    let m = std::fs::read_to_string(dir.join("MANIFEST")).unwrap();
    assert!(m.contains("adopted-000001.dash"), "{m}");
    std::fs::write(dir.join("MANIFEST"), m.replace("adopted-000001.dash", "adopt-000001.dash")).unwrap();
    for again in [false, true] {
        let t = GTable::open("t", &dir, None, None, false).unwrap();
        assert_eq!(index_differs_from_files(&t, false), None);
        // (files no longer named are removed by the next open)
        assert!(new.exists() && (old.exists() != again));
    }
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&src);
    assert!(bad.is_empty(), "{bad:#?}");
}

#[test]
fn adopt_existing_part_files() {
    adopt_existing(crate::sql::files::FileKind::Vortex);
    adopt_existing(crate::sql::files::FileKind::Spb);
}

fn adopt_existing(kind: crate::sql::files::FileKind) {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let src = tmpdir("adopt_src");
    std::fs::create_dir_all(&src).unwrap();
    // A directory of part files written by the importer.
    let all = vec![trades(0, 70_000), trades(70_000, 30_000)];
    let pq = src.join("in.parquet");
    rt.block_on(async {
        let ctx = SessionContext::new();
        ctx.read_batches(all.clone()).unwrap().write_parquet(pq.to_str().unwrap(), Default::default(), None).await.unwrap();
    });
    let dir = tmpdir("adopt");
    rt.block_on(crate::sql::files::import_as(&pq, &dir, None, 16, true, Some(kind))).unwrap();
    let t = GTable::open("t", &dir, Some(spec()), None, false).unwrap();
    assert_eq!(t.snapshot().rows(), 100_000);
    // The import keeps the types, so the reference schema matches.
    check_sql(&t, &all);
    drop(t);
    let t = GTable::open("t", &dir, None, None, false).unwrap();
    assert_eq!(t.snapshot().rows(), 100_000);
    // The importer wrote the rows in time order: not (group, time). Re-sorting replaces each
    // adopted part with a sorted one; the user's files stay.
    let unsorted = |t: &Arc<GTable>| t.state.read().unwrap().parts.iter().filter(|p| !p.sorted).count();
    assert!(unsorted(&t) > 0);
    let adopted: Vec<PathBuf> = t.state.read().unwrap().parts.iter().flat_map(|p| p.files.clone()).collect();
    while t.resort().unwrap() {}
    assert_eq!(unsorted(&t), 0);
    assert_parts_sorted(&t);
    check_sql(&t, &all);
    drop(t);
    let t = GTable::open("t", &dir, None, None, false).unwrap();
    assert_eq!(unsorted(&t), 0, "sorted parts are recorded in the manifest");
    assert_parts_sorted(&t);
    check_sql(&t, &all);
    assert!(adopted.iter().all(|f| f.exists()), "adopted files are not deleted");
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&src);
}

#[test]
fn narrow_integer_value_column_compared_with_float_literal() {
    use datafusion::arrow::array::{Int16Array, Int32Array};
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let dir = tmpdir("narrow");
    let schema = parse_schema("ts:i64,g:i32,w:i16").unwrap();
    let spec = Spec { time: "ts".into(), values: vec!["w".into()], groups: vec!["g".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
    let t = GTable::open("n", &dir, Some(spec), Some(schema.clone()), false).unwrap();
    let n = 50_000i64;
    let b = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from((0..n).collect::<Vec<_>>())),
            Arc::new(Int32Array::from((0..n).map(|i| (i % 9) as i32).collect::<Vec<_>>())),
            Arc::new(Int16Array::from((0..n).map(|i| ((i * 37) % 200 - 100) as i16).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    t.commit(b.clone()).unwrap();
    t.fold(1).unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(GTableProvider { table: t.clone() })).unwrap();
    ctx.register_table("r", Arc::new(MemTable::try_new(schema, vec![vec![b]]).unwrap())).unwrap();
    for q in [
        "SELECT g, COUNT(*), SUM(w) FROM {} WHERE w >= -2.5 GROUP BY g ORDER BY g",
        "SELECT g, COUNT(*), MAX(w) FROM {} WHERE w > 10.0 AND ts >= 100 GROUP BY g ORDER BY g",
        "SELECT COUNT(*), MIN(w) FROM {} WHERE w >= -1000000.0",
    ] {
        let (a, r) = (q.replace("{}", "t"), q.replace("{}", "r"));
        let (got, used) = rt.block_on(async {
            let plan = ctx.sql(&a).await.unwrap().into_optimized_plan().unwrap();
            let (plan, used) = sql::rewrite_plan(plan).unwrap();
            (rows_of(&datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap()), used)
        });
        let want = rt.block_on(async { rows_of(&ctx.sql(&r).await.unwrap().collect().await.unwrap()) });
        assert_eq!(got, want, "{a}");
        assert!(used > 0, "{a} not answered from the index");
    }
}

/// `cargo test --release -- --ignored dash_codec_speed --nocapture`: size and decode speed of the
/// .dash column codecs on hits-like granules (unsorted time, 9k groups, small integer values).
#[test]
#[ignore]
fn dash_codec_speed() {
    index::codec_report();
}

#[test]
fn dash_codec_roundtrip_edge_cases() {
    index::codec_roundtrip_cases();
}

#[test]
fn dash_v1_and_v2_files_read_the_same() {
    let n = 200_000usize;
    let c = IndexCols {
        t: (0..n as i64).map(|i| 1_000 + (i * 7919) % 50_000).collect(),
        v: vec![(0..n).map(|i| 100.0 + (i % 400) as f64 * 0.25).collect(), (0..n).map(|i| if i % 97 == 0 { f64::NAN } else { (i % 13) as f64 }).collect()],
        g: vec![(0..n as u32).map(|i| i % 500).collect()],
        totals: Default::default(),
        t_bounds: Default::default(),
    };
    let gr = index::build_granules(&c);
    let dir = tmpdir("dashv");
    std::fs::create_dir_all(&dir).unwrap();
    let (p1, p2) = (dir.join("a.dash"), dir.join("b.dash"));
    index::write_dash_v1(&p1, &c, &gr).unwrap();
    index::write_dash(&p2, &c, &gr).unwrap();
    let (d1, d2) = (index::DashPart::open(&p1).unwrap(), index::DashPart::open(&p2).unwrap());
    assert!(std::fs::metadata(&p2).unwrap().len() * 2 < std::fs::metadata(&p1).unwrap().len());
    for d in [&d1, &d2] {
        let all = d.read_all().unwrap();
        assert_eq!(all.t, c.t);
        assert_eq!(all.g, c.g);
        for j in 0..2 {
            assert_eq!(all.v[j].iter().map(|x| x.to_bits()).collect::<Vec<_>>(), c.v[j].iter().map(|x| x.to_bits()).collect::<Vec<_>>());
        }
        // partial and cross-granule reads
        for (a, k) in [(5u64, 1usize), (65_530, 20), (131_071, 1), (100, 150_000), (199_999, 1)] {
            assert_eq!(d.read_t(a, k).unwrap(), c.t[a as usize..a as usize + k]);
            assert_eq!(d.read_g(0, a, k).unwrap(), c.g[0][a as usize..a as usize + k]);
        }
        // whole-granule reads (the scan path)
        let g1 = &d.granules[1];
        assert_eq!(d.read_v(0, g1.start, g1.len as usize).unwrap(), c.v[0][g1.start as usize..(g1.start + g1.len as u64) as usize]);
    }
    // M2: unknown in old files, stored (and right) in new ones
    assert!(d1.granules.iter().all(|g| g.v.iter().all(|s| s.m2.is_nan())));
    for g in &d2.granules {
        for j in 0..2 {
            let xs: Vec<f64> = c.v[j][g.start as usize..(g.start + g.len as u64) as usize].iter().copied().filter(|x| !x.is_nan()).collect();
            let mean = xs.iter().sum::<f64>() / xs.len() as f64;
            let m2: f64 = xs.iter().map(|x| (x - mean) * (x - mean)).sum();
            assert!((g.v[j].m2 - m2).abs() <= 1e-9 * m2.max(1.0), "{} vs {m2}", g.v[j].m2);
        }
    }
}

/// VARIANCE / STDDEV (sample and population) from stored M2, grouped, filtered, linear
/// expressions; a column with a large mean and a small spread (where sum-of-squares cancels);
/// within 1e-9 relative of DataFusion.
#[test]
fn variance_and_stddev_from_the_index() {
    let dir = tmpdir("var");
    let sch = parse_schema("ts:ts_ns,sym:str,price:f64,big:f64").unwrap();
    let sp = Spec { time: "ts".into(), values: vec!["price".into(), "big".into()], groups: vec!["sym".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
    let t = GTable::open("t", &dir, Some(sp), Some(sch.clone()), true).unwrap();
    let mk = |a: i64, n: i64| {
        RecordBatch::try_new(
            sch.clone(),
            vec![
                Arc::new(TimestampNanosecondArray::from((a..a + n).map(|i| 1_000_000_000 + i * 1000).collect::<Vec<_>>())),
                Arc::new(StringArray::from((a..a + n).map(|i| format!("S{}", (i * 31) % 7)).collect::<Vec<_>>())),
                Arc::new(Float64Array::from((a..a + n).map(|i| 100.0 + ((i * 37) % 1000) as f64 * 0.25).collect::<Vec<_>>())),
                Arc::new(Float64Array::from((a..a + n).map(|i| 1e9 + ((i * 7919) % 101) as f64 * 0.001).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    };
    let all = vec![mk(0, 150_000), mk(150_000, 20_000)];
    t.commit(all[0].clone()).unwrap();
    t.fold(1).unwrap();
    t.commit(all[1].clone()).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let ctx = ctx_with(&t, &all);
    for q in [
        "SELECT VAR_SAMP(price), VAR_POP(price), STDDEV(price), STDDEV_POP(price), COUNT(*) FROM {}",
        "SELECT sym, VAR(price), STDDEV(price * 2 + 1), AVG(price) FROM {} GROUP BY sym ORDER BY sym",
        "SELECT sym, STDDEV(price) FROM {} WHERE ts >= TIMESTAMP '2001-09-09 01:46:45' AND ts < TIMESTAMP '2001-09-09 01:47:20' GROUP BY sym ORDER BY sym",
        "SELECT VAR_SAMP(price) FROM {} WHERE sym = 'nope'",
    ] {
        let (got, used) = rt.block_on(async {
            let plan = ctx.sql(&q.replace("{}", "t")).await.unwrap().into_optimized_plan().unwrap();
            let (plan, used) = sql::rewrite_plan(plan).unwrap();
            (rows_of(&datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap()), used)
        });
        let want = rt.block_on(async { rows_of(&ctx.sql(&q.replace("{}", "r")).await.unwrap().collect().await.unwrap()) });
        assert_eq!(used, 1, "{q}");
        assert_eq!(got.len(), want.len(), "{q}");
        for (g, w) in got.iter().zip(&want) {
            for (a, b) in g.iter().zip(w) {
                match (a.parse::<f64>(), b.parse::<f64>()) {
                    (Ok(x), Ok(y)) => assert!((x - y).abs() <= 1e-9 * y.abs().max(1e-12), "{q}: {a} vs {b}"),
                    _ => assert_eq!(a, b, "{q}"),
                }
            }
        }
    }
    // Large mean, small spread: f64 variance is ill-conditioned here, so check against the
    // exact variance of these doubles (x - 1e9 is exact) rather than DataFusion's (3.5e-8 off).
    let big: Vec<f64> = all.iter().flat_map(|b| b.column(3).as_any().downcast_ref::<Float64Array>().unwrap().values().to_vec()).map(|x| x - 1e9).collect();
    let mean = big.iter().sum::<f64>() / big.len() as f64;
    let exact = big.iter().map(|d| (d - mean) * (d - mean)).sum::<f64>() / (big.len() - 1) as f64;
    let got = rt.block_on(async {
        let plan = ctx.sql("SELECT VAR_SAMP(big) FROM t").await.unwrap().into_optimized_plan().unwrap();
        let (plan, used) = sql::rewrite_plan(plan).unwrap();
        assert_eq!(used, 1);
        rows_of(&datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap())
    });
    let got: f64 = got[0][0].parse().unwrap();
    assert!((got - exact).abs() <= 2e-8 * exact, "{got} vs exact {exact}");
}

/// `SPEEDYDB_DASH_PROBE=a.dash,b.dash cargo test --release -- --ignored dash_file_probe --nocapture`:
/// per-column whole-granule read time and block codecs of real .dash files.
#[test]
#[ignore]
fn dash_file_probe() {
    let Ok(list) = std::env::var("SPEEDYDB_DASH_PROBE") else { return };
    for path in list.split(',') {
        let d = index::DashPart::open(std::path::Path::new(path)).unwrap();
        eprintln!("{path}: {} rows, {} granules, {}", d.rows, d.granules.len(), d.codec_summary());
        let (old, new, codecs) = d.reencode_sizes().unwrap();
        eprintln!("  column blocks: {old} bytes now, {new} re-encoded ({:+.1}%); blocks by codec {codecs:?}", (new as f64 / old.max(1) as f64 - 1.0) * 100.0);
        for _ in 0..2 {
            let t0 = std::time::Instant::now();
            for g in &d.granules {
                std::hint::black_box(d.read_t(g.start, g.len as usize).unwrap());
            }
            let t1 = std::time::Instant::now();
            for g in &d.granules {
                std::hint::black_box(d.read_v(0, g.start, g.len as usize).unwrap());
            }
            let t2 = std::time::Instant::now();
            for g in &d.granules {
                std::hint::black_box(d.read_g(0, g.start, g.len as usize).unwrap());
            }
            let t3 = std::time::Instant::now();
            let per = |a: std::time::Instant, b: std::time::Instant| (b - a).as_secs_f64() * 1e3 / d.granules.len() as f64;
            eprintln!("  per granule ms: t {:.3}  v {:.3}  g {:.3}", per(t0, t1), per(t1, t2), per(t2, t3));
        }
    }
}

/// Folds running at once (pipelined) while rows commit: every row lands in exactly one part,
/// parts are in commit order (each part's times after the previous part's), every part sorted,
/// and a durable reopen sees the same rows.
#[test]
fn concurrent_folds_keep_commit_order() {
    let dir = tmpdir("pipefold");
    let total: i64;
    {
        let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let workers: Vec<_> = (0..3)
            .map(|_| {
                let (t, stop) = (t.clone(), stop.clone());
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        t.fold(5_000).unwrap();
                    }
                })
            })
            .collect();
        let mut start = 0;
        for k in 0..60 {
            let n = 3_000 + (k % 5) * 1_100;
            t.commit(trades(start, n)).unwrap();
            start += n;
        }
        stop.store(true, Ordering::Relaxed);
        for w in workers {
            w.join().unwrap();
        }
        while t.fold(1).unwrap() > 0 {}
        total = start;
        assert_eq!(t.tail_rows(), 0);
        let parts = t.state.read().unwrap().parts.clone();
        assert!(parts.len() >= 3, "{} parts", parts.len());
        assert_eq!(parts.iter().map(|p| p.rows as i64).sum::<i64>(), total);
        let mut prev_max = i64::MIN;
        for p in &parts {
            let idx = p.dash.read_all().unwrap();
            let (lo, hi) = (*idx.t.iter().min().unwrap(), *idx.t.iter().max().unwrap());
            assert!(lo > prev_max, "part {} starts at {lo}, before the previous part's end {prev_max}", p.seq);
            prev_max = hi;
        }
        t.sort_fresh().unwrap();
        assert_parts_sorted(&t);
    }
    let t = GTable::open("t", &dir, None, None, true).unwrap();
    assert_eq!(t.rows() as i64, total);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A tail of full chunks answers from their stored totals (built on first use) the same as the
/// same rows folded into a part, for plain, keyed, bucketed and filtered aggregates.
#[test]
fn tail_chunk_totals_answer_like_parts() {
    let (da, db) = (tmpdir("tailtot_a"), tmpdir("tailtot_b"));
    let a = GTable::open("a", &da, Some(spec()), Some(schema()), false).unwrap();
    let b = GTable::open("b", &db, Some(spec()), Some(schema()), false).unwrap();
    let n = 3 * index::GRANULE as i64 + 12_345;
    for k in 0..7 {
        let (s, e) = (n * k / 7, n * (k + 1) / 7);
        a.commit(trades(s, e - s)).unwrap();
        b.commit(trades(s, e - s)).unwrap();
    }
    b.fold(1).unwrap();
    let (sa, sb) = (a.snapshot(), b.snapshot());
    let (va, vb) = (sa.view(), sb.view());
    let (t_lo, t_hi) = (1_000_000_000 + 50_000 * 1000, 1_000_000_000 + 150_000 * 1000);
    let reqs = vec![
        AggReq { v: 0, g: Some(0), ..Default::default() },
        AggReq { v: 1, g: None, ..Default::default() },
        AggReq { v: 0, g: Some(0), keys: Some(vec![1, 3]), ..Default::default() },
        AggReq { t0: Some(t_lo), t1: Some(t_hi), v: 0, vmin: Some(150.0), g: Some(0), keys: None, buckets: vec![Bucket { o: t_lo, w: (t_hi - t_lo) / 4, m: 3 }], m2: false, count_only: false },
    ];
    let norm = |c: index::Cells| -> Vec<(u32, usize, u64, i64, i64, i64)> {
        c.into_vec().into_iter().map(|(g, b, x)| (g, b, x.count, (x.sum * 4.0).round() as i64, (x.min * 4.0) as i64, (x.max * 4.0) as i64)).collect()
    };
    for (i, r) in reqs.iter().enumerate() {
        let (ca, st) = index::agg(&va, r, a.group_count(0)).unwrap();
        let (cb, _) = index::agg(&vb, r, b.group_count(0)).unwrap();
        assert_eq!(norm(ca), norm(cb), "request {i}");
        if i < 2 {
            assert_eq!((st.granules_from_totals, st.granules_scanned), (3, 1), "request {i}: full tail chunks from totals");
        }
    }
    let _ = (std::fs::remove_dir_all(&da), std::fs::remove_dir_all(&db));
}

#[test]
fn brush_cells_equal_exact_brush() {
    use super::http::{brush, brush_layout};
    // Layouts cover the range with aligned power-of-two bins, at most BRUSH_CELLS cells.
    for &(lo, hi, bins) in &[(0i64, 1i64, 64i64), (-1_000_003, 5_000_017, 64), (1_700_000_000_000_000_000, 1_700_000_900_000_000_000, 37), (7, 7, 1)] {
        let (o, w, c) = brush_layout(lo, hi, bins);
        assert!(o <= lo && hi < o + w * bins && w % c == 0 && c * bins <= super::http::BRUSH_CELLS, "{lo} {hi} {bins}");
        assert!(w == 1 || (hi - lo.div_euclid(w / 2) * (w / 2)) / (w / 2) >= bins, "smallest width");
    }
    let dir = tmpdir("brush");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    let v = 0; // position among the value columns (price)
    let mut start = 0;
    let check = |t: &Arc<GTable>| {
        let snap = t.snapshot();
        let rows = snap.rows();
        // Times run from 1e9 in steps of ~1000 (see `trades`).
        let (b0, span) = (1_000_000_000i64, rows as i64 * 1000);
        let filters = [
            (None, None, None),
            (Some(b0 + 5_000_003), Some(b0 + 60_000_017), None),
            (None, None, Some(100.5)),
            (Some(-50), Some(b0 + span / 3), Some(150.0)),
            (Some(b0 + span / 2 + 1), Some(b0 + span / 2 + 3), None),
            (Some(b0 + span / 7), None, Some(220.25)),
            (Some(b0 + span + 10_000), None, None),
        ];
        let mut nonzero = 0;
        for &(a, b, m) in &filters {
            for bins in [1, 37, 64] {
                let fast = brush(t, &snap, a, b, m, bins, v, false).unwrap();
                let again = brush(t, &snap, a, b, m, bins, v, false).unwrap();
                assert!(snap.parts.is_empty() || again.cached, "second brush comes from the cache");
                let want = brush(t, &snap, a.map(|_| fast.t0_used), b.map(|_| fast.t1_used), m, bins, v, true).unwrap();
                assert_eq!((fast.lo, fast.width), (want.lo, want.width));
                assert_eq!((&fast.counts, fast.count), (&want.counts, want.count), "{a:?} {b:?} {m:?} {bins}");
                assert_eq!((&again.counts, again.count), (&want.counts, want.count));
                assert!((fast.sum - want.sum).abs() <= 1e-9 * want.sum.abs().max(1.0));
                nonzero += (fast.count > 0 && fast.count < rows) as usize;
                // The window used contains the one asked for.
                assert!(a.is_none_or(|a| fast.t0_used <= a.max(fast.lo)) && b.is_none_or(|b| fast.t1_used >= b.min(fast.lo + fast.width * bins - 1)));
            }
        }
        assert_eq!(brush(t, &snap, None, None, None, 64, v, false).unwrap().count, rows);
        assert!(nonzero >= 12, "windows that cut the data: {nonzero}");
    };
    for k in 0..5 {
        let n = 30_000 + k * 5_000;
        t.commit(trades(start, n)).unwrap();
        start += n;
        if k % 2 == 1 {
            t.fold(1).unwrap();
        }
        check(&t);
    }
    while t.merge().unwrap() > 0 {}
    check(&t);
}

#[test]
fn info_during_folds_does_not_deadlock() {
    // `info_json` once took the state lock before the fold lock, the reverse of a fold.
    let dir = tmpdir("infolock");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let done = done.clone();
        std::thread::spawn(move || {
            for _ in 0..600 {
                std::thread::sleep(std::time::Duration::from_millis(100));
                if done.load(std::sync::atomic::Ordering::Relaxed) {
                    return;
                }
            }
            eprintln!("info_during_folds_does_not_deadlock: stuck for 60 s");
            std::process::abort();
        });
    }
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (t, stop) = (t.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut n = 0;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    assert!(t.info_json().contains("\"resort_failed\":0"));
                    n += 1;
                }
                n
            })
        })
        .collect();
    let mut start = 0;
    for k in 0..40 {
        t.commit(trades(start, 5_000)).unwrap();
        start += 5_000;
        if k % 4 == 3 {
            t.fold(1).unwrap();
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let calls: usize = readers.into_iter().map(|r| r.join().unwrap()).sum();
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(calls > 0);
    assert_eq!(t.snapshot().rows(), 200_000);
}

#[test]
fn pinned_table_answers_the_same_and_holds_its_blocks() {
    let dir = tmpdir("pin");
    let mut sp = spec();
    sp.pin = true;
    let mut all = Vec::new();
    {
        let t = GTable::open("t", &dir, Some(sp), Some(schema()), true).unwrap();
        let mut start = 0;
        for k in 0..4 {
            let b = trades(start, 90_000 + k * 1_000);
            start += b.num_rows() as i64;
            t.commit(b.clone()).unwrap();
            all.push(b);
            t.fold(1).unwrap();
        }
        t.warm_pinned();
        let info = t.info_json();
        assert!(info.contains("\"pinned\":true"), "{info}");
        let held: usize = t.snapshot().parts.iter().map(|p| p.dash.pinned_bytes()).sum();
        assert!(held > 0, "blocks resident after warming");
        t.sort_fresh().unwrap();
        assert_parts_sorted(&t);
        check_sql(&t, &all);
        // A merged part is pinned too; the merged-away parts give their memory back.
        while t.merge().unwrap() > 0 {}
        t.warm_pinned();
        assert!(t.snapshot().parts.iter().all(|p| p.dash.pinned_bytes() > 0));
        check_sql(&t, &all);
    }
    // `pin` is kept in table.spec.
    let t = GTable::open("t", &dir, None, None, true).unwrap();
    assert!(t.spec.pin);
    check_sql(&t, &all);
}

#[test]
fn explain_reports_index_answers_and_plan_metrics() {
    let dir = tmpdir("explain");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    t.commit(trades(0, 150_000)).unwrap();
    t.fold(1).unwrap();
    t.commit(trades(150_000, 20_000)).unwrap();
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    let tables = super::Tables::default();
    super::http::install(&tables, &e, t.clone()).unwrap();
    let role = crate::catalog::Role::Reader;
    // From the index: which table, which aggregates, granules from totals or scanned.
    let o = e.execute_explain("SELECT sym, COUNT(*), SUM(price) FROM t GROUP BY sym", role).unwrap();
    let ex = o.explain.clone().unwrap();
    assert!(ex.contains("\"index_answers\":[{\"table\":\"t\",\"aggregates\":[\"count\",\"sum\"],\"group_by\":\"sym\""), "{ex}");
    assert!(ex.contains("\"granules_total\":4"), "3 part granules + 1 tail chunk: {ex}");
    assert!(ex.contains("\"path\":\"answered without scanning\""), "{ex}");
    // A scan: DataFusion's plan with metrics; same answer as without explain.
    let q = "SELECT note, COUNT(*) FROM t WHERE size > 250 GROUP BY note ORDER BY note";
    let o = e.execute_explain(q, role).unwrap();
    let ex = o.explain.clone().unwrap();
    assert!(ex.contains("\"path\":\"DataFusion\"") && ex.contains("\"index_answers\":[]") && ex.contains("output_rows="), "{ex}");
    let plain = e.execute(q, role).unwrap();
    assert_eq!(crate::sql::text_rows(&o).unwrap(), crate::sql::text_rows(&plain).unwrap());
    assert!(plain.explain.is_none());
    assert!(crate::sql::to_json(&o).unwrap().contains(",\"explain\":{\"path\""));
}

/// A narrow integer value column: DataFusion widens it once into a shared projection
/// (`CAST(w AS Int64) AS __common_expr_n`) under the aggregate; still answered from the index,
/// with the same answers as DataFusion.
#[test]
fn widened_common_expression_from_the_index() {
    use datafusion::arrow::array::Int16Array;
    let dir = tmpdir("widen");
    let sch = parse_schema("ts:ts_ns,g:str,w:i16").unwrap();
    let sp = Spec { time: "ts".into(), values: vec!["w".into()], groups: vec!["g".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
    let t = GTable::open("t", &dir, Some(sp), Some(sch.clone()), true).unwrap();
    let n = 60_000i64;
    let b = RecordBatch::try_new(
        sch,
        vec![
            Arc::new(TimestampNanosecondArray::from((0..n).map(|i| i * 1000).collect::<Vec<_>>())),
            Arc::new(StringArray::from((0..n).map(|i| format!("g{}", i % 5)).collect::<Vec<_>>())),
            Arc::new(Int16Array::from((0..n).map(|i| ((i * 7919) % 30000) as i16).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    t.commit(b.clone()).unwrap();
    t.fold(1).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let ctx = ctx_with(&t, &[b]);
    for q in [
        "SELECT SUM(w), SUM(w + 1), SUM(w + 2), SUM(w + 89) FROM {}",
        "SELECT g, SUM(w + 1), SUM(w + 7), MAX(w) FROM {} GROUP BY g ORDER BY g",
    ] {
        let (got, used) = rt.block_on(async {
            let plan = ctx.sql(&q.replace("{}", "t")).await.unwrap().into_optimized_plan().unwrap();
            let (plan, used) = sql::rewrite_plan(plan).unwrap();
            (rows_of(&datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap()), used)
        });
        let want = rt.block_on(async { rows_of(&ctx.sql(&q.replace("{}", "r")).await.unwrap().collect().await.unwrap()) });
        assert_eq!(got, want, "{q}");
        assert_eq!(used, 1, "{q}");
    }
}

/// COUNT(DISTINCT group column) and APPROX_DISTINCT of it: exact, from the dictionary ids in
/// the index (NULL keys not counted), with time and key filters, grouped or not.
#[test]
fn distinct_group_keys_from_the_index() {
    let dir = tmpdir("distinct");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    let all = vec![trades(0, 150_000), trades(150_000, 20_000)];
    t.commit(all[0].clone()).unwrap();
    t.fold(1).unwrap();
    t.commit(all[1].clone()).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let ctx = ctx_with(&t, &all);
    for (q, want_used) in [
        ("SELECT COUNT(DISTINCT sym) FROM {}", 1),
        ("SELECT COUNT(DISTINCT sym) FROM {} WHERE ts >= TIMESTAMP '2001-09-09 01:46:41' AND ts < TIMESTAMP '2001-09-09 01:46:42'", 1),
        ("SELECT COUNT(DISTINCT sym) FROM {} WHERE sym IN ('S1', 'S2', 'nope')", 1),
        ("SELECT APPROX_DISTINCT(sym) FROM {}", 1),
        ("SELECT COUNT(DISTINCT sym), COUNT(*), SUM(price) FROM {}", 1),
        ("SELECT COUNT(DISTINCT sym) FROM {} WHERE price > 300", 1),
    ] {
        let (got, used, plan) = rt.block_on(async {
            let plan = ctx.sql(&q.replace("{}", "t")).await.unwrap().into_optimized_plan().unwrap();
            let shown = plan.display_indent().to_string();
            let (plan, used) = sql::rewrite_plan(plan).unwrap();
            (rows_of(&datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap()), used, shown)
        });
        let want = rt.block_on(async { rows_of(&ctx.sql(&q.replace("{}", "r").replace("APPROX_DISTINCT(sym)", "COUNT(DISTINCT sym)")).await.unwrap().collect().await.unwrap()) });
        assert_eq!(got, want, "{q}");
        assert_eq!(used, want_used, "{q}\n{plan}");
    }
}

/// Scans read only granules whose statistics allow a match (time, group ids, value ranges);
/// every answer equals the reference, including filters it cannot use and keys never seen.
#[test]
fn scans_skip_granules_by_index_statistics() {
    let dir = tmpdir("skip");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    let all = vec![trades(0, 400_000), trades(400_000, 30_000)];
    t.commit(all[0].clone()).unwrap();
    t.fold(1).unwrap();
    t.sort_fresh().unwrap();
    t.commit(all[1].clone()).unwrap();
    assert!(t.snapshot().parts.iter().map(|p| p.dash.granules.len()).sum::<usize>() >= 6);
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let ctx = ctx_with(&t, &all);
    let skipped = || sql::GRANULES_SKIPPED.load(std::sync::atomic::Ordering::Relaxed);
    for (q, prunes) in [
        ("SELECT ts, price, size FROM {} WHERE sym = 'S3' AND size = 77 ORDER BY ts", true),
        ("SELECT COUNT(*), MAX(note) FROM {} WHERE sym IN ('S1', 'nope')", true),
        ("SELECT note, COUNT(*) FROM {} WHERE ts >= TIMESTAMP '2001-09-09 01:46:41' AND ts < TIMESTAMP '2001-09-09 01:46:45' GROUP BY note ORDER BY note", true),
        ("SELECT COUNT(*), MIN(note) FROM {} WHERE sym = 'nope'", true),
        ("SELECT COUNT(*), MAX(ts) FROM {} WHERE price > 349.0 AND note = 'n1'", false),
        ("SELECT sym, COUNT(*) FROM {} WHERE sym IN ('S2', NULL) OR size < 3 GROUP BY sym ORDER BY sym NULLS FIRST", false),
        ("SELECT COUNT(*) FROM {} WHERE sym IS NULL AND note = 'n2'", false),
        ("SELECT * FROM {} WHERE sym = 'S5' ORDER BY ts DESC LIMIT 7", true),
    ] {
        let before = skipped();
        let got = rt.block_on(async { rows_of(&ctx.sql(&q.replace("{}", "t")).await.unwrap().collect().await.unwrap()) });
        let want = rt.block_on(async { rows_of(&ctx.sql(&q.replace("{}", "r")).await.unwrap().collect().await.unwrap()) });
        assert_eq!(got, want, "{q}");
        if prunes {
            assert!(skipped() > before, "no granule skipped: {q}");
        }
    }
}

/// Bloom and trigram skip indexes: built in the background from the part files (row order
/// matters: a unique id per row lives in exactly one granule), survive reopening, and make
/// selective scans skip granules with answers equal to the reference.
#[test]
fn bloom_and_ngram_skip_indexes() {
    use datafusion::arrow::array::Int32Array;
    let dir = tmpdir("bloom");
    let sch = parse_schema("ts:ts_ns,sym:str,price:f64,id:str,code:i32,url:str").unwrap();
    let mk_spec = || Spec { time: "ts".into(), values: vec!["price".into()], groups: vec!["sym".into()], pin: false, bloom: vec!["id".into(), "code".into()], ngram: vec!["url".into()], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
    let mk = |a: i64, n: i64| {
        RecordBatch::try_new(
            sch.clone(),
            vec![
                Arc::new(TimestampNanosecondArray::from((a..a + n).map(|i| 1_000_000_000 + i * 1000).collect::<Vec<_>>())),
                Arc::new(StringArray::from((a..a + n).map(|i| format!("S{}", (i * 31) % 5)).collect::<Vec<_>>())),
                Arc::new(Float64Array::from((a..a + n).map(|i| (i % 1000) as f64).collect::<Vec<_>>())),
                Arc::new(StringArray::from((a..a + n).map(|i| if i % 977 == 0 { None } else { Some(format!("id-{i}")) }).collect::<Vec<_>>())),
                Arc::new(Int32Array::from((a..a + n).map(|i| (i * 7919 % 1_000_003) as i32).collect::<Vec<_>>())),
                Arc::new(StringArray::from((a..a + n).map(|i| if i % 100_003 == 17 { format!("https://site{}.example/QZX/{i}", i % 50) } else { format!("https://site{}.example/page/{}", i % 50, i * 13 % 100_000) }).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    };
    let all = vec![mk(0, 400_000), mk(400_000, 25_000)];
    {
        let t = GTable::open("t", &dir, Some(mk_spec()), Some(sch.clone()), true).unwrap();
        t.commit(all[0].clone()).unwrap();
        t.fold(1).unwrap();
        t.sort_fresh().unwrap();
        while t.build_skip().unwrap() {}
        assert_eq!(t.skips().len(), 3 * t.snapshot().parts.iter().filter(|p| p.files.len() == 1).count());
    }
    // reopened: the indexes load from their side files
    let t = GTable::open("t", &dir, None, None, true).unwrap();
    assert!(t.skips().is_empty());
    while t.build_skip().unwrap() {}
    assert!(!t.skips().is_empty());
    t.commit(all[1].clone()).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let ctx = ctx_with(&t, &all);
    let skipped = || sql::GRANULES_SKIPPED.load(std::sync::atomic::Ordering::Relaxed);
    for (q, prunes) in [
        ("SELECT ts, sym, price FROM {} WHERE id = 'id-123457'", true),
        ("SELECT COUNT(*) FROM {} WHERE id IN ('id-5', 'id-399999', 'id-410000', 'nope')", true),
        ("SELECT COUNT(*) FROM {} WHERE id = 'nope'", true),
        ("SELECT COUNT(*), MIN(id) FROM {} WHERE code = 7919", true),
        ("SELECT COUNT(*) FROM {} WHERE code = 7919.5", false),
        ("SELECT COUNT(*) FROM {} WHERE id IS NULL", false),
        ("SELECT COUNT(*), MIN(url) FROM {} WHERE url LIKE '%QZX/%'", true),
        // digit trigrams are in every granule: nothing to skip, still right
        ("SELECT COUNT(*) FROM {} WHERE url LIKE '%/page/99999%'", false),
        ("SELECT COUNT(*) FROM {} WHERE url LIKE '%site7.example%'", false),
        ("SELECT COUNT(*) FROM {} WHERE url LIKE '%zz%'", false),
        ("SELECT COUNT(*) FROM {} WHERE url NOT LIKE '%/page/99999%'", false),
    ] {
        let before = skipped();
        let got = rt.block_on(async { rows_of(&ctx.sql(&q.replace("{}", "t")).await.unwrap().collect().await.unwrap()) });
        let want = rt.block_on(async { rows_of(&ctx.sql(&q.replace("{}", "r")).await.unwrap().collect().await.unwrap()) });
        assert_eq!(got, want, "{q}");
        if prunes {
            assert!(skipped() > before, "no granule skipped: {q}");
        }
    }
}

/// Every cell layout (flat, one hash map, partitioned maps) gives the same cells, and an
/// aggregation past its cell cap stops with TOO_MANY_CELLS.
#[test]
fn cell_layouts_agree_and_large_aggregations_are_capped() {
    let dir = tmpdir("layouts");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    t.commit(trades(0, 300_000)).unwrap();
    t.fold(1).unwrap();
    t.commit(trades(300_000, 40_000)).unwrap();
    let snap = t.snapshot();
    let view = snap.view();
    let (t_lo, t_hi) = index::time_range(&view).unwrap();
    let reqs = [
        AggReq { v: 0, g: Some(0), ..Default::default() },
        AggReq { t0: Some(t_lo + 5_000_000), t1: Some(t_hi), v: 1, vmin: Some(120.0), g: Some(0), keys: None, buckets: vec![Bucket { o: t_lo, w: (t_hi - t_lo) / 997 + 1, m: 996 }], m2: true, count_only: false },
    ];
    let order = std::sync::atomic::Ordering::Relaxed;
    for r in &reqs {
        let mut outs = Vec::new();
        for layout in [1u8, 2, 3] {
            index::FORCE_LAYOUT.store(layout, order);
            let (c, _) = index::agg_capped(&view, r, t.group_count(0), usize::MAX).unwrap();
            index::FORCE_LAYOUT.store(0, order);
            outs.push(c.into_vec().into_iter().map(|(g, b, a)| (g, b, a.count, a.sum.to_bits(), a.min.to_bits(), a.max.to_bits(), (a.m2 * 1e6).round() as i64)).collect::<Vec<_>>());
        }
        assert!(outs[0].len() >= 8);
        // sums may differ in the last bit with merge order: compare counts, min, max exactly
        for o in &outs[1..] {
            assert_eq!(o.len(), outs[0].len());
            for (a, b) in o.iter().zip(&outs[0]) {
                assert_eq!((a.0, a.1, a.2, a.4, a.5), (b.0, b.1, b.2, b.4, b.5));
                assert!((f64::from_bits(a.3) - f64::from_bits(b.3)).abs() <= 1e-9 * f64::from_bits(b.3).abs());
            }
        }
    }
    index::FORCE_LAYOUT.store(3, order);
    let e = index::agg_capped(&view, &reqs[1], t.group_count(0), 50).err();
    index::FORCE_LAYOUT.store(0, order);
    assert_eq!(e.as_deref(), Some(index::TOO_MANY_CELLS));
}

/// GROUP BY date_bin(..) (alone, with the group column, with an origin, under time and key
/// filters) from the index's time buckets, equal to DataFusion.
#[test]
fn date_bin_groups_from_the_index() {
    let dir = tmpdir("datebin");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    let all = vec![trades(0, 150_000), trades(150_000, 20_000)];
    t.commit(all[0].clone()).unwrap();
    t.fold(1).unwrap();
    t.commit(all[1].clone()).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let ctx = ctx_with(&t, &all);
    for q in [
        "SELECT date_bin(INTERVAL '10 milliseconds', ts) AS b, COUNT(*), SUM(price), MAX(size) FROM {} GROUP BY 1 ORDER BY 1",
        "SELECT sym, date_bin(INTERVAL '7 milliseconds', ts, TIMESTAMP '2001-09-09 01:46:40.003') AS b, AVG(size), MIN(price) FROM {} GROUP BY 1, 2 ORDER BY 1 NULLS FIRST, 2",
        "SELECT date_bin(INTERVAL '3 milliseconds', ts) AS b, sym, COUNT(*) FROM {} WHERE ts >= TIMESTAMP '2001-09-09 01:46:40.020' AND ts < TIMESTAMP '2001-09-09 01:46:40.100' GROUP BY 2, 1 ORDER BY 1, 2 NULLS FIRST",
        "SELECT date_bin(INTERVAL '5 milliseconds', ts) AS b, SUM(price), STDDEV(price) FROM {} WHERE sym = 'S3' GROUP BY b ORDER BY b",
        "SELECT date_bin(INTERVAL '1 second', ts) AS b, COUNT(*) FROM {} WHERE sym = 'nope' GROUP BY b",
        // > 256 result rows: answered as an in-memory batch, not literal rows
        "SELECT sym, date_bin(INTERVAL '1 millisecond', ts) AS b, COUNT(*), SUM(size), MAX(price) FROM {} GROUP BY sym, b ORDER BY sym NULLS FIRST, b",
    ] {
        let (got, used) = rt.block_on(async {
            let plan = ctx.sql(&q.replace("{}", "t")).await.unwrap().into_optimized_plan().unwrap();
            let (plan, used) = sql::rewrite_plan(plan).unwrap();
            (rows_of(&datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap()), used)
        });
        let want = rt.block_on(async { rows_of(&ctx.sql(&q.replace("{}", "r")).await.unwrap().collect().await.unwrap()) });
        assert_eq!(used, 1, "{q}");
        assert_eq!(got.len(), want.len(), "{q}");
        for (g, w) in got.iter().zip(&want) {
            for (a, b) in g.iter().zip(w) {
                match (a.parse::<f64>(), b.parse::<f64>()) {
                    (Ok(x), Ok(y)) => assert!((x - y).abs() <= 1e-9 * y.abs().max(1e-12), "{q}: {a} vs {b}"),
                    _ => assert_eq!(a, b, "{q}"),
                }
            }
        }
    }
}

/// SAMPLE BY with every fill mode on hand-checked data with gaps, vwap/first/last, ORDER BY
/// and LIMIT applied after the fill, and the bucketed aggregates answered from the index.
#[test]
fn sample_by_fills_and_macros() {
    let dir = tmpdir("sampleby");
    let sch = parse_schema("ts:ts_ns,sym:str,price:f64,size:i64").unwrap();
    let sp = Spec { time: "ts".into(), values: vec!["price".into(), "size".into()], groups: vec!["sym".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
    let t = GTable::open("q", &dir, Some(sp), Some(sch.clone()), true).unwrap();
    let s = 1_000_000_000i64;
    let rows: [(i64, &str, f64, i64); 6] = [(0, "A", 10.0, 1), (s / 2, "A", 20.0, 3), (s / 10, "B", 100.0, 2), (s + s / 5, "A", 30.0, 1), (3 * s + s / 2, "B", 130.0, 2), (4 * s + s / 10, "A", 70.0, 1)];
    let b = RecordBatch::try_new(
        sch,
        vec![
            Arc::new(TimestampNanosecondArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    t.commit(b).unwrap();
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    let tables = super::Tables::default();
    super::http::install(&tables, &e, t.clone()).unwrap();
    let run = |q: &str| {
        let o = e.execute(q, crate::catalog::Role::Reader).unwrap_or_else(|e| panic!("{q}: {e}"));
        let used = o.fast_path_aggregates;
        (crate::sql::text_rows(&o).unwrap().into_iter().map(|r| r.into_iter().map(|c| c.unwrap_or_else(|| "-".into())).collect::<Vec<_>>().join(" ")).collect::<Vec<_>>(), used)
    };
    let t0 = "1970-01-01T00:00:0";
    let (got, used) = run("SELECT ts, sym, avg(price) FROM q SAMPLE BY 1s");
    assert_eq!(got, vec![format!("{t0}0 A 15.0"), format!("{t0}1 A 30.0"), format!("{t0}4 A 70.0"), format!("{t0}0 B 100.0"), format!("{t0}3 B 130.0")]);
    assert!(used > 0, "bucketed avg from the index");
    let fill = |mode: &str| run(&format!("SELECT ts, sym, avg(price) FROM q SAMPLE BY 1s FILL({mode})")).0;
    let col = |v: Vec<String>| v.into_iter().map(|r| r.rsplit(' ').next().unwrap().to_string()).collect::<Vec<_>>();
    assert_eq!(col(fill("NULL")), ["15.0", "30.0", "-", "-", "70.0", "100.0", "-", "-", "130.0", "-"]);
    assert_eq!(col(fill("PREV")), ["15.0", "30.0", "30.0", "30.0", "70.0", "100.0", "100.0", "100.0", "130.0", "130.0"]);
    assert_eq!(col(fill("LINEAR")), ["15.0", "30.0", "43.333333333333336", "56.66666666666667", "70.0", "100.0", "110.0", "120.0", "130.0", "-"]);
    assert_eq!(col(fill("0")), ["15.0", "30.0", "0.0", "0.0", "70.0", "100.0", "0.0", "0.0", "130.0", "0.0"]);
    assert_eq!(col(fill("NONE")).len(), 5);
    // per-aggregate modes; ORDER BY / LIMIT after the fill
    let (got, _) = run("SELECT ts, sym, avg(price), sum(size) FROM q WHERE sym = 'A' SAMPLE BY 1s FILL(PREV, 0) ORDER BY ts DESC LIMIT 3");
    assert_eq!(got, vec![format!("{t0}4 A 70.0 1"), format!("{t0}3 A 30.0 0"), format!("{t0}2 A 30.0 0")]);
    // vwap, first, last per bucket
    let (got, _) = run("SELECT ts, vwap(price, size), first(price), last(price) FROM q SAMPLE BY 2s");
    assert_eq!(got, vec![format!("{t0}0 42.857142857142854 10.0 30.0"), format!("{t0}2 130.0 130.0 130.0"), format!("{t0}4 70.0 70.0 70.0")]);
    for bad in ["SELECT ts, avg(price) FROM q SAMPLE BY 1M", "SELECT avg(price) FROM q SAMPLE BY 1s"] {
        assert!(e.execute(bad, crate::catalog::Role::Reader).is_err(), "{bad}");
    }
}

/// Cost of the per-granule mean/M2 (C3) when folding: build_granules with and without it.
/// Timing only: `cargo test --release -- --ignored m2_fold_cost --nocapture`.
#[test]
#[ignore]
fn m2_fold_cost() {
    let n = 8_500_000usize;
    let c = index::IndexCols {
        t: (0..n as i64).map(|i| 1_700_000_000_000_000_000 + i * 1000).collect(),
        v: vec![(0..n).map(|i| 100.0 + ((i * 37) % 1000) as f64 * 0.25).collect(), (0..n).map(|i| ((i * 13) % 500 + 1) as f64).collect()],
        g: vec![(0..n).map(|i| ((i / 17_000) % 500) as u32).collect()],
        totals: Default::default(),
        t_bounds: Default::default(),
    };
    for _ in 0..3 {
        for no_m2 in [false, true] {
            index::NO_M2.store(no_m2, std::sync::atomic::Ordering::Relaxed);
            let t0 = std::time::Instant::now();
            std::hint::black_box(index::build_granules(&c));
            eprintln!("build_granules {} rows, M2 {}: {:.1} ms", n, if no_m2 { "off" } else { "on " }, t0.elapsed().as_secs_f64() * 1e3);
        }
    }
    index::NO_M2.store(false, std::sync::atomic::Ordering::Relaxed);
}

#[test]
fn grid_pages_at_any_offset_match_a_full_sort() {
    let dir = tmpdir("grid");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), false).unwrap();
    let mut start = 0;
    let mut add = |t: &GTable, n: i64, fold: bool| {
        t.commit(trades(start, n)).unwrap();
        start += n;
        if fold {
            t.fold(1).unwrap();
        }
    };
    add(&t, 90_000, true);
    add(&t, 70_000, true);
    // every page of a whole walk, ascending and descending, by time and by price (with ties)
    let walk = |t: &GTable, col: Option<usize>, desc: bool| -> Vec<(i64, f64)> {
        let snap = t.snapshot();
        let n = snap.rows();
        let mut out = Vec::new();
        let mut off = 0u64;
        while off < n {
            let (hits, info) = grid::page_sorted(t, &snap, col, desc, off, 7_777).unwrap();
            assert_eq!(info.total, n);
            out.extend(hits.iter().map(|h| (h.t, h.v[0])));
            off += 7_777;
        }
        out
    };
    let check = |t: &GTable, stage: &str| {
        let n = t.snapshot().rows() as usize;
        for col in [None, Some(0)] {
            let asc = walk(t, col, false);
            assert_eq!(asc.len(), n, "{stage}");
            let key = |r: &(i64, f64)| if col.is_none() { r.0 as f64 } else { r.1 };
            assert!(asc.windows(2).all(|w| key(&w[0]) <= key(&w[1])), "{stage} {col:?}: ascending");
            let mut ts: Vec<i64> = asc.iter().map(|r| r.0).collect();
            ts.sort();
            ts.dedup();
            assert_eq!(ts.len(), n, "{stage} {col:?}: every row once");
            let mut desc = walk(t, col, true);
            desc.reverse();
            assert_eq!(desc, asc, "{stage} {col:?}: descending is ascending reversed");
            // a deep page on its own equals that slice of the walk
            let snap = t.snapshot();
            let (hits, _) = grid::page_sorted(t, &snap, col, false, 123_457, 50).unwrap();
            assert_eq!(hits.iter().map(|h| (h.t, h.v[0])).collect::<Vec<_>>(), asc[123_457..123_507].to_vec(), "{stage} {col:?}");
        }
    };
    check(&t, "parts only");
    // a new part and a tail on top of the cached main runs (small run: part + tail)
    add(&t, 20_000, true);
    add(&t, 5_000, false);
    check(&t, "main + new part + tail");
    let snap = t.snapshot();
    let (_, info) = grid::page_sorted(&t, &snap, Some(0), false, 0, 1).unwrap();
    assert_eq!((info.backend, info.main_rows, info.small_rows), ("cached", 160_000, 25_000));
    // merged away: the main run is rebuilt
    while t.merge().unwrap() > 0 {}
    check(&t, "after merge");
    // storage order
    let snap = t.snapshot();
    let (total, hits) = grid::page_storage(&t, &snap, 184_990, 100).unwrap();
    assert_eq!((total, hits.len()), (185_000, 10));
    let _ = std::fs::remove_dir_all(&dir);
}

/// NaN sorts above every number in SQL comparisons (Arrow's total order): `v >= x` holds on NaN
/// rows, `v < x` and `v = x` do not. Granule pruning and the index must not drop them: a granule
/// of only NaN, scattered NaN and a NULL, folded into parts and in the tail, give the same answers
/// as the same rows in memory, through the index rewrite and through the scan.
#[test]
fn nan_rows_match_value_filters_like_in_memory() {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let sch = parse_schema("ts:ts_ns,sym:str,price:f64").unwrap();
    let batch = |a: i64, n: i64| {
        RecordBatch::try_new(
            sch.clone(),
            vec![
                Arc::new(TimestampNanosecondArray::from((a..a + n).map(|i| i * 1000).collect::<Vec<_>>())),
                Arc::new(StringArray::from((a..a + n).map(|i| Some(format!("S{}", i % 3))).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(
                    (a..a + n)
                        .map(|i| if i < 9_000 || i % 501 == 0 { Some(f64::NAN) } else if i == 20_000 { None } else { Some((i % 400) as f64) })
                        .collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    let dir = tmpdir("nanfilter");
    let spec = Spec { time: "ts".into(), values: vec!["price".into()], groups: vec!["sym".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
    let t = GTable::open("t", &dir, Some(spec), Some(sch.clone()), false).unwrap();
    let (a, b) = (batch(0, 60_000), batch(60_000, 5_000));
    t.commit(a.clone()).unwrap();
    t.fold(1).unwrap();
    t.commit(b.clone()).unwrap();
    let ctx = ctx_with(&t, &[a, b]);
    for q in [
        "SELECT COUNT(*) FROM {} WHERE price >= 1000",
        "SELECT COUNT(*) FROM {} WHERE price > 398",
        "SELECT sym, COUNT(*) FROM {} WHERE price >= 399.5 GROUP BY sym ORDER BY sym",
        "SELECT COUNT(*) FROM {} WHERE price < 1000",
        "SELECT COUNT(*) FROM {} WHERE price = 5",
        "SELECT COUNT(*), SUM(price) FROM {} WHERE price >= 0 AND ts < TIMESTAMP '1970-01-01 00:00:00.008'",
        "SELECT COUNT(*) FROM {} WHERE price BETWEEN 10 AND 20",
        // integer buckets of a timestamp column (its stored nanoseconds)
        "SELECT CAST(ts AS BIGINT) / 7000000 AS b, sym, COUNT(*) FROM {} GROUP BY b, sym ORDER BY b, sym",
        "SELECT CASE WHEN ts < TIMESTAMP '1970-01-01 00:00:00.02' THEN 0 ELSE least((CAST(ts AS BIGINT) - 20000000) / 9000000, 3) END AS b, COUNT(*) FROM {} GROUP BY b ORDER BY b",
    ] {
        let (x, y) = (q.replace("{}", "t"), q.replace("{}", "r"));
        let got = rt.block_on(async {
            let plan = ctx.sql(&x).await.unwrap().into_optimized_plan().unwrap();
            let (plan, _) = sql::rewrite_plan(plan).unwrap();
            rows_of(&datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap())
        });
        let scan = rt.block_on(async { rows_of(&ctx.sql(&x).await.unwrap().collect().await.unwrap()) });
        let want = rt.block_on(async { rows_of(&ctx.sql(&y).await.unwrap().collect().await.unwrap()) });
        assert_eq!(got, want, "index rewrite: {x}");
        assert_eq!(scan, want, "scan: {x}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Integer time buckets in GROUP BY (`(t - o) / w`, `t / w`, `least(.., m)`, and
/// `CASE WHEN t < o THEN 0 ELSE .. END`, one or two of them, with a group column or not) come
/// from the index where the rows allow it and always equal the same query over the rows in
/// memory; a division over rows before `o` (truncation toward zero) is left to DataFusion.
#[test]
fn integer_time_buckets_from_the_index_equal_in_memory() {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let sch = parse_schema("ts:u32,region:u32,val:f32").unwrap();
    let batch = |a: u32, n: u32| {
        RecordBatch::try_new(
            sch.clone(),
            vec![
                Arc::new(datafusion::arrow::array::UInt32Array::from((a..a + n).map(|i| 1_000 + (i * 7919) % 50_000).collect::<Vec<_>>())),
                Arc::new(datafusion::arrow::array::UInt32Array::from((a..a + n).map(|i| i % 64).collect::<Vec<_>>())),
                Arc::new(datafusion::arrow::array::Float32Array::from((a..a + n).map(|i| ((i % 1000) as f32) / 8.0 - 40.0).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    };
    let dir = tmpdir("intbuckets");
    let spec = Spec { time: "ts".into(), values: vec!["val".into()], groups: vec!["region".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
    let t = GTable::open("t", &dir, Some(spec), Some(sch.clone()), false).unwrap();
    let (a, b) = (batch(0, 80_000), batch(80_000, 7_000));
    t.commit(a.clone()).unwrap();
    t.fold(1).unwrap();
    t.commit(b.clone()).unwrap();
    let ctx = ctx_with(&t, &[a, b]);
    let cb = |o: i64, w: i64, m: i64| format!("CASE WHEN ts < {o} THEN 0 ELSE least((CAST(ts AS BIGINT) - {o}) / {w}, {m}) END");
    let agg = "COUNT(*), SUM(CAST(val AS DOUBLE)), MIN(val), MAX(val)";
    // (query, from the index)
    let qs: Vec<(String, bool)> = vec![
        (format!("SELECT region, {} AS cb, {agg} FROM {{}} GROUP BY region, cb ORDER BY region, cb", cb(1_000, 6_250, 7)), true),
        (format!("SELECT region, {} AS rb, {} AS cb, {agg} FROM {{}} GROUP BY region, rb, cb ORDER BY region, rb, cb", cb(1_000, 5_000, 9), cb(1_000, 6_250, 7)), true),
        // origin inside the data: rows before it are bucket 0
        (format!("SELECT {} AS cb, {agg} FROM {{}} GROUP BY cb ORDER BY cb", cb(20_000, 3_000, 5)), true),
        (format!("SELECT {} AS cb, {agg} FROM {{}} WHERE ts >= 30000 AND ts <= 30500 AND val >= 10 GROUP BY cb ORDER BY cb", cb(1_000, 6_250, 7)), true),
        // a range past the cap: everything in the last bucket
        (format!("SELECT {} AS cb, COUNT(*) FROM {{}} WHERE ts >= 45000 GROUP BY cb ORDER BY cb", cb(1_000, 1_000, 3)), true),
        ("SELECT (CAST(ts AS BIGINT) - 1000) / 777 AS b, region, COUNT(*), SUM(CAST(val AS DOUBLE)) FROM {} GROUP BY b, region ORDER BY b, region".into(), true),
        ("SELECT ts / 1000 AS b, COUNT(*) FROM {} WHERE ts BETWEEN 4321 AND 9876 GROUP BY b ORDER BY b".into(), true),
        ("SELECT least((CAST(ts AS BIGINT) - 1000) / 777, 20) AS b, COUNT(*) FROM {} GROUP BY b ORDER BY b".into(), true),
        ("SELECT least(20, (CAST(ts AS BIGINT) + 5) / 777) AS b, COUNT(*) FROM {} WHERE ts > 40000 GROUP BY b ORDER BY b".into(), true),
        // nothing in range
        (format!("SELECT {} AS cb, COUNT(*) FROM {{}} WHERE ts > 60000 GROUP BY cb ORDER BY cb", cb(1_000, 6_250, 7)), true),
        // rows before the origin without the CASE: negative buckets, DataFusion answers
        ("SELECT (CAST(ts AS BIGINT) - 20000) / 3000 AS b, COUNT(*) FROM {} GROUP BY b ORDER BY b".into(), false),
        // not a bucket of the time column
        ("SELECT (CAST(region AS BIGINT) - 1) / 3 AS b, COUNT(*) FROM {} GROUP BY b ORDER BY b".into(), false),
        // a CASE whose origin differs from the division's
        ("SELECT CASE WHEN ts < 5000 THEN 0 ELSE (CAST(ts AS BIGINT) - 1000) / 100 END AS b, COUNT(*) FROM {} GROUP BY b ORDER BY b".into(), false),
    ];
    for (q, from_index) in &qs {
        let (x, y) = (q.replace("{}", "t"), q.replace("{}", "r"));
        let (got, used) = rt.block_on(async {
            let plan = ctx.sql(&x).await.unwrap().into_optimized_plan().unwrap();
            let (plan, used) = sql::rewrite_plan(plan).unwrap();
            (rows_of(&datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap()), used)
        });
        let want = rt.block_on(async { rows_of(&ctx.sql(&y).await.unwrap().collect().await.unwrap()) });
        assert!(!want.is_empty() || x.contains("60000"), "{x}");
        assert_eq!(got, want, "{x}");
        assert_eq!(used > 0, *from_index, "from the index: {x}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Narrow time slices of parts ordered by (group, time) read only the 256-row blocks their
/// sub-granule zones overlap, and answer exactly as the rows in memory: grouped or not, with
/// buckets, value and key filters, decimal values, slices on block edges and outside the data.
#[test]
fn time_slices_through_sub_zones_equal_in_memory() {
    use std::sync::atomic::Ordering::Relaxed;
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let sch = parse_schema("ts:u32,region:u32,val:f64").unwrap();
    let batch = |a: u32, n: u32| {
        RecordBatch::try_new(
            sch.clone(),
            vec![
                Arc::new(datafusion::arrow::array::UInt32Array::from((a..a + n).map(|i| 10_000 + (i * 7919) % 40_000).collect::<Vec<_>>())),
                Arc::new(datafusion::arrow::array::UInt32Array::from((a..a + n).map(|i| (i / 3) % 50).collect::<Vec<_>>())),
                Arc::new(Float64Array::from((a..a + n).map(|i| ((i % 2000) as f64) / 100.0 - 5.0).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    };
    let dir = tmpdir("subzones");
    let spec = Spec { time: "ts".into(), values: vec!["val".into()], groups: vec!["region".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
    let t = GTable::open("t", &dir, Some(spec), Some(sch.clone()), false).unwrap();
    let (a, b) = (batch(0, 300_000), batch(300_000, 4_000));
    t.commit(a.clone()).unwrap();
    t.fold(1).unwrap();
    t.commit(b.clone()).unwrap();
    for p in &t.snapshot().parts {
        p.dash.disable_time_projection();
        p.dash.build_sub_zones();
    }
    let ctx = ctx_with(&t, &[a, b]);
    let before = index::SUB_ZONE_SCANS.load(Relaxed);
    for q in [
        "SELECT region, COUNT(*), SUM(val), MIN(val), MAX(val) FROM {} WHERE ts >= 20000 AND ts <= 20040 GROUP BY region ORDER BY region",
        "SELECT COUNT(*), SUM(val), AVG(val) FROM {} WHERE ts BETWEEN 33333 AND 33500",
        "SELECT region, COUNT(*) FROM {} WHERE ts >= 12000 AND ts < 12100 AND val >= 3.5 GROUP BY region ORDER BY region",
        "SELECT COUNT(*), SUM(val) FROM {} WHERE ts >= 25000 AND ts <= 25300 AND region = 7",
        "SELECT region, SUM(val) FROM {} WHERE ts >= 41000 AND ts <= 41200 AND region IN (1, 2, 49) GROUP BY region ORDER BY region",
        "SELECT (CAST(ts AS BIGINT) - 30000) / 20 AS b, COUNT(*), SUM(val) FROM {} WHERE ts >= 30000 AND ts <= 30199 GROUP BY b ORDER BY b",
        "SELECT COUNT(*) FROM {} WHERE ts >= 60000",
        "SELECT COUNT(*), SUM(val) FROM {} WHERE ts = 49999",
    ] {
        let (x, y) = (q.replace("{}", "t"), q.replace("{}", "r"));
        let (got, used) = rt.block_on(async {
            let plan = ctx.sql(&x).await.unwrap().into_optimized_plan().unwrap();
            let (plan, used) = sql::rewrite_plan(plan).unwrap();
            (rows_of(&datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap()), used)
        });
        let want = rt.block_on(async { rows_of(&ctx.sql(&y).await.unwrap().collect().await.unwrap()) });
        // decimal values (scale 2) summed in another order: equal to 1e-12, the rest exactly
        let close = |a: &str, b: &str| a == b || matches!((a.parse::<f64>(), b.parse::<f64>()), (Ok(x), Ok(y)) if (x - y).abs() <= 1e-12 * x.abs().max(y.abs()).max(1.0));
        assert!(got.len() == want.len() && got.iter().zip(&want).all(|(r, w)| r.len() == w.len() && r.iter().zip(w).all(|(a, b)| close(a, b))), "{x}\n{got:?}\n{want:?}");
        assert!(used > 0, "from the index: {x}");
    }
    assert!(index::SUB_ZONE_SCANS.load(Relaxed) > before, "no granule went through the sub-zones");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Time rows read in place through the sub-granule zones equal the decoded column for every
/// integer codec a time block gets (byte-aligned or bit-packed frame of reference or deltas,
/// double deltas), for runs of blocks anywhere in a granule, its first and last included.
#[test]
fn time_runs_read_in_place_equal_decoded_for_every_codec() {
    let n = 2 * index::GRANULE + 1000;
    let mut rng = 0x2545_f491_4f6c_dd1du64;
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let cols: Vec<(&str, Vec<i64>)> = vec![
        ("random", (0..n).map(|_| (next() % 1_000_000) as i64).collect()),
        ("random wide", (0..n).map(|_| (next() % (1 << 40)) as i64).collect()),
        ("runs of rising times", {
            let mut v = Vec::with_capacity(n);
            let mut t = 0i64;
            for i in 0..n {
                t = if i % 5000 == 0 { 1_000 } else { t + (next() % 300) as i64 };
                v.push(t);
            }
            v
        }),
        ("steady rate with jitter", (0..n as i64).map(|i| 1_700_000_000_000_000_000 + i * 1_000_000 + (i * 7919 % 13)).collect()),
        ("constant", vec![42; n]),
        // a rate that drifts: deltas vary widely, their changes little (double delta)
        ("drifting rate", (0..n as i64).map(|i| 1_000_000 + i * 1000 + i * i / 64).collect()),
    ];
    let dir = tmpdir("timeruns");
    std::fs::create_dir_all(&dir).unwrap();
    let mut codecs = std::collections::BTreeSet::new();
    for (name, t) in &cols {
        let c = IndexCols { t: t.clone(), v: vec![(0..n).map(|i| i as f64).collect()], g: vec![], totals: Default::default(), t_bounds: Default::default() };
        let gr = index::build_granules(&c);
        let path = dir.join("t.dash");
        index::write_dash(&path, &c, &gr).unwrap();
        let d = index::DashPart::open(&path).unwrap();
        d.build_sub_zones();
        let (mut out, mut raw) = (Vec::new(), Vec::new());
        for gi in 0..d.granules.len() {
            codecs.insert(d.block_codec(gi, 0));
            let len = d.granules[gi].len as usize;
            let z = d.sub_zones(gi).expect("zones").to_vec();
            let nb = z.len();
            let start = d.granules[gi].start as usize;
            // block sets: first, last, a run in the middle, scattered blocks
            for blocks in [vec![0], vec![nb - 1], (nb / 3..nb / 3 + 4).collect::<Vec<_>>(), vec![1, 2, 7, nb - 2]] {
                let idx: Vec<u32> = blocks.iter().filter(|&&b| b < nb).flat_map(|&b| (b * index::SUB) as u32..((b + 1) * index::SUB).min(len) as u32).collect();
                if !d.gather_time_runs(gi, &idx, &z, &mut out, &mut raw).unwrap() {
                    continue; // a codec read whole (lz4): nothing to compare
                }
                let want: Vec<i64> = idx.iter().map(|&i| t[start + i as usize]).collect();
                assert_eq!(out, want, "{name}, granule {gi}, blocks {blocks:?}, codec {:?}", d.block_codec(gi, 0));
            }
        }
    }
    // byte-aligned and bit-packed, both kinds, and double deltas all came up
    for want in [(5, 0), (6, 2)] {
        assert!(codecs.contains(&want), "codec {want:?} not exercised: {codecs:?}");
    }
    assert!(codecs.iter().any(|c| c.1 == 1), "no delta block exercised: {codecs:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Time slices answered from a part's time-ordered projection equal the in-memory answers, the
/// projection is used only where it reads less, and its file survives a reopen (kept by the
/// MANIFEST sweep) and goes with its part.
#[test]
fn time_slices_through_the_time_projection_equal_in_memory() {
    use std::sync::atomic::Ordering::Relaxed;
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let sch = parse_schema("ts:u32,region:u32,val:f64").unwrap();
    let batch = |a: u32, n: u32| {
        RecordBatch::try_new(
            sch.clone(),
            vec![
                Arc::new(datafusion::arrow::array::UInt32Array::from((a..a + n).map(|i| 10_000 + (i * 7919) % 40_000).collect::<Vec<_>>())),
                Arc::new(datafusion::arrow::array::UInt32Array::from((a..a + n).map(|i| (i / 3) % 50).collect::<Vec<_>>())),
                Arc::new(Float64Array::from((a..a + n).map(|i| ((i % 2000) as f64) / 100.0 - 5.0).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    };
    let dir = tmpdir("tproj");
    let spec = Spec { time: "ts".into(), values: vec!["val".into()], groups: vec!["region".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
    let t = GTable::open("t", &dir, Some(spec.clone()), Some(sch.clone()), false).unwrap();
    let (a, b) = (batch(0, 300_000), batch(300_000, 4_000));
    t.commit(a.clone()).unwrap();
    t.fold(1).unwrap();
    t.sort_fresh().unwrap();
    t.commit(b.clone()).unwrap();
    let snap = t.snapshot();
    let part = &snap.parts[0];
    assert!(part.dash.wants_time_projection(), "group-ordered part: every granule spans the time range");
    // built only once the workload asks: narrow slices note demand, then the build is queued
    let ctx = ctx_with(&t, &[a.clone(), b.clone()]);
    assert!(part.dash.time_projection().is_none() && !index::proj_path(&part.dash_file).exists(), "not built before queries want it");
    for _ in 0..3 {
        rt.block_on(async {
            let plan = ctx.sql("SELECT COUNT(*) FROM t WHERE ts >= 20000 AND ts <= 20040").await.unwrap().into_optimized_plan().unwrap();
            let (plan, _) = sql::rewrite_plan(plan).unwrap();
            datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap();
        });
    }
    assert!(part.dash.proj_demand.load(Relaxed) >= 3, "narrow slices counted as wanting the projection");
    assert!(t.info_json().contains("\"queries_wanting_projection\":"), "{}", t.info_json());
    // the queued build runs in the background; build here too (whichever comes first wins)
    part.dash.build_time_projection(true).unwrap();
    let proj = part.dash.time_projection().expect("projection built");
    assert_eq!(proj.rows, part.dash.rows);
    assert!(proj.granules.windows(2).all(|w| w[0].t_hi <= w[1].t_lo), "projection granules in time order");
    let before = index::PROJ_USES.load(Relaxed);
    for q in [
        "SELECT region, COUNT(*), SUM(val), MIN(val), MAX(val) FROM {} WHERE ts >= 20000 AND ts <= 20040 GROUP BY region ORDER BY region",
        "SELECT COUNT(*), SUM(val), AVG(val) FROM {} WHERE ts BETWEEN 33333 AND 33500",
        "SELECT region, COUNT(*) FROM {} WHERE ts >= 12000 AND ts < 12100 AND val >= 3.5 GROUP BY region ORDER BY region",
        "SELECT COUNT(*), SUM(val) FROM {} WHERE ts >= 25000 AND ts <= 25300 AND region = 7",
        "SELECT region, SUM(val), VAR_SAMP(val) FROM {} WHERE ts >= 41000 AND ts <= 49200 AND region IN (1, 2, 49) GROUP BY region ORDER BY region",
        "SELECT (CAST(ts AS BIGINT) - 30000) / 20 AS b, COUNT(*), SUM(val) FROM {} WHERE ts >= 30000 AND ts <= 30199 GROUP BY b ORDER BY b",
        "SELECT COUNT(*), SUM(val) FROM {} WHERE ts = 49999",
        "SELECT region, COUNT(*) FROM {} WHERE ts >= 10000 GROUP BY region ORDER BY region",
    ] {
        let (x, y) = (q.replace("{}", "t"), q.replace("{}", "r"));
        let (got, used) = rt.block_on(async {
            let plan = ctx.sql(&x).await.unwrap().into_optimized_plan().unwrap();
            let (plan, used) = sql::rewrite_plan(plan).unwrap();
            (rows_of(&datafusion::prelude::DataFrame::new(ctx.state(), plan).collect().await.unwrap()), used)
        });
        let want = rt.block_on(async { rows_of(&ctx.sql(&y).await.unwrap().collect().await.unwrap()) });
        let close = |a: &str, b: &str| a == b || matches!((a.parse::<f64>(), b.parse::<f64>()), (Ok(x), Ok(y)) if (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0));
        assert!(got.len() == want.len() && got.iter().zip(&want).all(|(r, w)| r.len() == w.len() && r.iter().zip(w).all(|(a, b)| close(a, b))), "{x}\n{got:?}\n{want:?}");
        assert!(used > 0, "from the index: {x}");
    }
    assert!(index::PROJ_USES.load(Relaxed) > before, "no slice used the projection");
    assert!(part.dash.proj_used.load(Relaxed) > 0);
    // the file is kept on reopen and reused
    let pf = index::proj_path(&part.dash_file);
    assert!(pf.exists());
    drop((ctx, snap, t));
    let t = GTable::open("t", &dir, Some(spec), Some(sch.clone()), false).unwrap();
    assert!(pf.exists(), "kept by the MANIFEST sweep");
    let snap = t.snapshot();
    snap.parts[0].dash.build_time_projection(false).unwrap();
    assert!(snap.parts[0].dash.time_projection().is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

/// SQL DDL and DML on durable tables: CREATE TABLE (roles given and inferred), INSERT as one
/// all-or-nothing commit, CREATE TABLE .. AS SELECT, rows back after reopening, DROP TABLE
/// removes the files, and the statements that must fail do so without effect.
#[test]
fn sql_creates_inserts_and_drops_durable_tables() {
    use crate::catalog::Role;
    let root = tmpdir("sqlddl");
    std::fs::create_dir_all(&root).unwrap();
    let tables = Arc::new(Tables { data_dir: Some(root.clone()), durable: true, ..Default::default() });
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    let one = |sql: &str| -> Vec<String> {
        let out = e.execute(sql, Role::Admin).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        let mut v = Vec::new();
        for b in &out.batches {
            let f: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap()).collect();
            for i in 0..b.num_rows() {
                v.push(f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|"));
            }
        }
        v
    };
    let fails = |sql: &str| e.execute(sql, Role::Admin).is_err();

    one("CREATE TABLE trades (ts TIMESTAMP, sym VARCHAR, price DOUBLE, size BIGINT) WITH (time = 'ts', value = 'price,size', group = 'sym')");
    assert!(root.join("trades").join("table.spec").exists());
    assert_eq!(e.execute("INSERT INTO trades VALUES ('2026-01-01T00:00:01', 'A', 10.5, 3), ('2026-01-01T00:00:02', 'B', 11.0, 4), ('2026-01-01T00:00:03', 'A', 12.0, 5)", Role::Writer).unwrap().tag, "INSERT 0 3");
    assert_eq!(one("SELECT sym, COUNT(*), SUM(price), SUM(size) FROM trades GROUP BY sym ORDER BY sym"), vec!["A|2|22.5|8", "B|1|11.0|4"]);
    // one statement, one commit: a row that fails to convert leaves none of them
    assert!(fails("INSERT INTO trades VALUES ('2026-01-01T00:00:04', 'C', 1.0, 1), ('2026-01-01T00:00:05', 'C', CAST('x' AS DOUBLE), 1)"));
    assert_eq!(one("SELECT COUNT(*) FROM trades"), vec!["3"]);
    // roles inferred: first timestamp/date as time, first numeric as value, first string as group
    one("CREATE TABLE events (kind TEXT, at DATE, n INT)");
    let spec = std::fs::read_to_string(root.join("events").join("table.spec")).unwrap();
    assert!(spec.contains("time at") && spec.contains("value n") && spec.contains("group kind"), "{spec}");
    one("INSERT INTO events VALUES ('x', '2026-02-01', 1), ('y', '2026-02-02', 2)");
    // CREATE TABLE .. AS SELECT
    one("CREATE TABLE big_a AS SELECT * FROM trades WHERE sym = 'A'");
    assert_eq!(one("SELECT COUNT(*), SUM(size) FROM big_a"), vec!["2|8"]);
    // errors without effect
    assert!(fails("CREATE TABLE trades (ts TIMESTAMP, v DOUBLE)"), "exists");
    one("CREATE TABLE IF NOT EXISTS trades (ts TIMESTAMP, v DOUBLE)");
    assert!(fails("CREATE TABLE notime (a INT, b DOUBLE)"), "no time column");
    assert!(!root.join("notime").exists());
    assert!(fails("CREATE TABLE badopt (ts TIMESTAMP, v DOUBLE) WITH (colour = 'red')"));
    assert!(!root.join("badopt").exists());
    // temporary tables stay DataFusion's, in memory
    one("CREATE TEMPORARY TABLE scratch (a INT)");
    one("INSERT INTO scratch VALUES (1), (2)");
    assert_eq!(one("SELECT SUM(a) FROM scratch"), vec!["3"]);
    assert!(!root.join("scratch").exists());

    // reopen everything from disk: the rows are back (WAL replay)
    drop(e);
    let names: Vec<String> = tables.map.read().unwrap().keys().cloned().collect();
    let old: Vec<(String, std::sync::Weak<GTable>)> = tables.map.read().unwrap().iter().map(|(n, t)| (n.clone(), Arc::downgrade(t))).collect();
    tables.map.write().unwrap().clear();
    // background work (a fold in flight) lets go of them soon after; a busy disk slows it
    // (an SMR hard disk shared with the other suites took over 10 s on 27 December)
    let t0 = std::time::Instant::now();
    while old.iter().any(|(_, w)| w.strong_count() > 0) && t0.elapsed() < std::time::Duration::from_secs(30) {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    // the closed tables are gone (their WAL files closed): nothing else holds them
    let alive: Vec<(String, usize)> = old.iter().filter(|(_, w)| w.strong_count() > 0).map(|(n, w)| (n.clone(), w.strong_count())).collect();
    assert!(alive.is_empty(), "tables still held after closing: {alive:?}");
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    for n in &names {
        let t = GTable::open(n, &root.join(n), None, None, true).unwrap();
        super::http::install(&tables, &e, t).unwrap();
    }
    let q = |sql: &str| -> String {
        let out = e.execute(sql, Role::Reader).unwrap();
        ArrayFormatter::try_new(out.batches[0].column(0).as_ref(), &FormatOptions::default()).unwrap().value(0).to_string()
    };
    assert_eq!(q("SELECT SUM(price) FROM trades"), "33.5");
    assert_eq!(q("SELECT SUM(n) FROM events"), "3");
    assert_eq!(q("SELECT COUNT(*) FROM big_a"), "2");

    // DROP TABLE: gone from SQL and from disk
    e.execute("DROP TABLE big_a", Role::Admin).unwrap();
    assert!(!root.join("big_a").exists());
    assert!(e.execute("SELECT COUNT(*) FROM big_a", Role::Reader).is_err());
    e.execute("DROP TABLE IF EXISTS big_a", Role::Admin).unwrap();
    assert!(e.execute("DROP TABLE big_a", Role::Admin).is_err());
    // writers may not create or drop
    assert!(e.execute("DROP TABLE trades", Role::Writer).is_err());
    assert!(root.join("trades").exists());

    // DELETE of old rows by time (by whole parts; other DELETEs: sql_delete_and_update_rewrite_parts),
    // and readers may not delete
    assert!(e.execute("DELETE FROM trades WHERE sym = 'A'", Role::Reader).is_err());
    assert!(e.execute("DELETE FROM trades WHERE ts < TIMESTAMP '2026-01-01T00:00:02'", Role::Reader).is_err());
    assert_eq!(e.execute("DELETE FROM trades WHERE ts < TIMESTAMP '2026-01-01T00:00:02'", Role::Writer).unwrap().tag, "DELETE 1");
    assert_eq!(q("SELECT SUM(price) FROM trades"), "23.0");
    assert_eq!(e.execute("DELETE FROM trades WHERE ts <= '2026-01-01T00:00:02'", Role::Writer).unwrap().tag, "DELETE 1");
    assert_eq!(q("SELECT SUM(price) FROM trades"), "12.0");
    // TTL as a table option (a date or timestamp time column only)
    assert!(e.execute("CREATE TABLE ttl_bad (t BIGINT, v DOUBLE) WITH (time = 't', ttl = '7d')", Role::Admin).is_err());
    e.execute("CREATE TABLE ttl_ok (ts TIMESTAMP, v DOUBLE) WITH (ttl = '7d')", Role::Admin).unwrap();
    assert!(std::fs::read_to_string(root.join("ttl_ok").join("table.spec")).unwrap().contains("ttl 604800"));
    e.execute("INSERT INTO ttl_ok VALUES ('2000-01-01T00:00:00', 1.0), (now(), 2.0)", Role::Writer).unwrap();
    let t = tables.get("ttl_ok").unwrap();
    // the background TTL step may have dropped it already
    t.drop_before(t.time_units_ago(t.spec.ttl_secs).unwrap()).unwrap();
    assert_eq!(t.stats.rows_dropped.load(Ordering::Relaxed), 1);
    assert_eq!(q("SELECT SUM(v) FROM ttl_ok"), "2.0");
    drop(t);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn wal_records_are_compressed_and_round_trip() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    let schema = Arc::new(Schema::new(vec![Field::new("t", DataType::Int64, false), Field::new("s", DataType::Utf8, false)]));
    let n = 50_000i64;
    let b = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from((0..n).map(|i| 1_700_000_000_000 + i).collect::<Vec<_>>())), Arc::new(StringArray::from((0..n).map(|i| format!("sym{}", i % 50)).collect::<Vec<_>>()))],
    )
    .unwrap();
    let mut plain = Vec::new();
    {
        let mut w = StreamWriter::try_new(&mut plain, b.schema_ref()).unwrap();
        w.write(&b).unwrap();
        w.finish().unwrap();
    }
    let enc = super::ipc_encode(&b).unwrap();
    eprintln!("WAL record: {} bytes compressed, {} plain", enc.len(), plain.len());
    assert!(enc.len() * 10 < plain.len() * 7, "WAL record {} bytes vs {} uncompressed: not compressed", enc.len(), plain.len());
    let (_, back) = super::ipc_decode(&enc).unwrap();
    assert_eq!(back.len(), 1);
    assert_eq!(back[0], b);
}

#[test]
fn wal_batch_only_roundtrip_alter_and_legacy() {
    let dir = tmpdir("wal_wb01");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    let b1 = trades(0, 100);
    t.commit(b1.clone()).unwrap();
    let rows1 = t.rows();
    // Write a legacy full-IPC WAL record directly to verify backwards compatibility.
    let legacy_batch = trades(100, 20);
    let legacy_ipc = super::ipc_encode(&legacy_batch).unwrap();
    t.wal.as_ref().unwrap().append_raw(&legacy_ipc).unwrap().wait().unwrap();
    drop(t);

    // ALTER TABLE ADD COLUMN before folding the old-schema WAL records (both SPDBWB01 and legacy).
    super::add_columns(&dir, &[Field::new("note", DataType::Utf8, true)]).unwrap();
    let t2 = GTable::open("t", &dir, Some(spec()), None, true).unwrap();
    assert_eq!(t2.rows(), rows1 + 20);
    assert_eq!(t2.schema.fields().len(), schema().fields().len() + 1);
    // Commit new rows under the new schema and reopen once more.
    let mut cols: Vec<ArrayRef> = trades(200, 50).columns().to_vec();
    cols.push(Arc::new(datafusion::arrow::array::StringArray::from(vec![Some("hi"); 50])));
    let b2 = RecordBatch::try_new(t2.schema.clone(), cols).unwrap();
    t2.commit(b2).unwrap();
    let total = t2.rows();
    drop(t2);

    let t3 = GTable::open("t", &dir, Some(spec()), None, true).unwrap();
    assert_eq!(t3.rows(), total);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn wal_encode_record_single_buffer_smaller_and_faster_on_small_batches() {
    let schema = schema();
    let s_msg = super::strip_ipc_eos(super::schema_bytes(&schema).unwrap());
    let sid = super::schema_id(&s_msg);
    for &n in &[10usize, 100, 1_000, 50_000] {
        let b = trades(0, n as i64);
        let old_p = super::ipc_encode(&b).unwrap();
        let old_rec = crate::storage::wal::encode_raw_record(&old_p).unwrap();
        let new_rec = super::wal_encode_record(sid, &b, None).unwrap();
        let new_txn_rec = super::wal_encode_record(sid, &b, Some(99)).unwrap();
        assert_eq!(new_txn_rec.len(), new_rec.len() + 16);
        assert!(new_rec.len() < old_rec.len(), "n={n}: new {} should be smaller than old {}", new_rec.len(), old_rec.len());
        // Verify batch-only payload decodes back to the exact batch.
        let mut old_schemas = HashMap::new();
        let (_, back) = super::wal_decode_record(&new_rec[crate::storage::wal::RAW_HEADER_LEN..], Path::new("."), sid, &s_msg, &mut old_schemas).unwrap();
        assert_eq!(back, vec![b.clone()]);
        let (g, inner) = super::txn::unwrap(&new_txn_rec[crate::storage::wal::RAW_HEADER_LEN..]).unwrap();
        assert_eq!(g, 99);
        let (_, back_txn) = super::wal_decode_record(inner, Path::new("."), sid, &s_msg, &mut old_schemas).unwrap();
        assert_eq!(back_txn, vec![b]);
    }
}

/// Folds keep nearly time-ordered arrivals as they are, sort scrambled ones by time; either way
/// a merge then sorts the part by (group, time), and answers equal the reference throughout.
#[test]
fn time_ordered_folds_sort_only_scrambled_arrivals() {
    let dir = tmpdir("tfold");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    let mut all = Vec::new();
    // nearly ordered: two "clients" whose batches overlap a little in time
    let a = trades(0, 60_000);
    let b = trades(55_000, 60_000);
    for x in [&a, &b] {
        t.commit(x.clone()).unwrap();
        all.push(x.clone());
    }
    t.fold(1).unwrap();
    let p0 = t.state.read().unwrap().parts[0].clone();
    let idx = p0.dash.read_all().unwrap();
    assert!(idx.t.windows(2).any(|w| w[0] > w[1]), "kept in arrival order (not sorted)");
    assert!(!p0.sorted);
    // scrambled: rows in a stride permutation (reverse order would still keep granules tight)
    let n = 50_000usize;
    let c = trades(200_000, n as i64);
    let rev: Vec<u32> = (0..n as u64).map(|i| (i * 7919 % n as u64) as u32).collect();
    let c = datafusion::arrow::compute::take_record_batch(&c, &datafusion::arrow::array::UInt32Array::from(rev)).unwrap();
    t.commit(c.clone()).unwrap();
    all.push(c);
    t.fold(1).unwrap();
    let p1 = t.state.read().unwrap().parts[1].clone();
    let idx = p1.dash.read_all().unwrap();
    assert!(idx.t.windows(2).all(|w| w[0] <= w[1]), "scrambled arrivals sorted by time at fold");
    check_sql(&t, &all);
    assert_eq!(t.sort_fresh().unwrap(), 2);
    assert_parts_sorted(&t);
    check_sql(&t, &all);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A commit into a full tail queues until a fold makes room (no 503), and reports the wait.
#[test]
fn full_tail_queues_commits_until_a_fold_makes_room() {
    let dir = tmpdir("admit");
    let mut t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    Arc::get_mut(&mut t).unwrap().max_tail_rows = 30_000;
    t.commit(trades(0, 25_000)).unwrap();
    let folder = {
        let t = t.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            t.fold(1).unwrap()
        })
    };
    let t0 = Instant::now();
    assert_eq!(t.commit(trades(25_000, 10_000)).unwrap(), 10_000, "queued, not rejected");
    assert!(t0.elapsed() >= Duration::from_millis(250), "waited for the fold");
    assert_eq!(folder.join().unwrap(), 25_000);
    assert_eq!(t.stats.queued_commits.load(Ordering::Relaxed), 1);
    assert_eq!(t.stats.busy_rejections.load(Ordering::Relaxed), 0);
    assert_eq!(t.stats.queued_rows.load(Ordering::Relaxed), 0);
    assert_eq!(t.rows(), 35_000);
    assert!(t.info_json().contains("\"unsorted_rows\":25000"), "{}", t.info_json());
    let info = t.info_json();
    assert!(info.contains("\"wal\":{\"mb\":") && !info.contains("\"records\":0,"), "{info}");
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// DELETE and UPDATE see rows a fold has claimed but not yet published: the statement waits
/// for that fold instead of missing its rows (the randomized transaction checker once saw a
/// DELETE count 2 rows of 4 and an UPDATE 18 of 23 while background folds ran). The test holds
/// the publish lock, so a fold claims the tail and stops before publishing.
#[test]
fn delete_and_update_wait_for_a_fold_in_flight() {
    use datafusion::prelude::{col, lit};
    for update in [false, true] {
        let dir = tmpdir(if update { "inflight_u" } else { "inflight_d" });
        let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
        t.commit(trades(0, 1_000)).unwrap();
        let guard = t.fold.lock().unwrap();
        let folder = {
            let t = t.clone();
            std::thread::spawn(move || t.fold(1).unwrap())
        };
        while t.state.read().unwrap().claimed_rows < 1_000 {
            std::thread::sleep(Duration::from_millis(1));
        }
        let stmt = {
            let t = t.clone();
            std::thread::spawn(move || {
                let pred = col("size").gt(lit(0i64));
                if update { t.update_where(pred, vec![(3, col("size") + lit(1i64))]) } else { t.delete_where(pred) }
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        drop(guard);
        assert_eq!(folder.join().unwrap(), 1_000);
        assert_eq!(stmt.join().unwrap().unwrap(), 1_000, "every committed row is seen (update: {update})");
        assert_eq!(t.rows(), if update { 1_000 } else { 0 });
        drop(t);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Parts too big for the small-part merge merge by size tiers: four of a tier make one.
#[test]
fn large_parts_merge_by_tiers() {
    let dir = tmpdir("tiers");
    let mut t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    {
        let m = Arc::get_mut(&mut t).unwrap();
        m.merge_small_rows = 10_000;
        m.merge_max_rows = 40_000;
    }
    let mut all = Vec::new();
    let mut start = 0;
    for _ in 0..5 {
        let b = trades(start, 12_000);
        start += 12_000;
        t.commit(b.clone()).unwrap();
        all.push(b);
        t.fold(1).unwrap();
    }
    // each fold's part is sorted alone (none is small enough to merge with others); once four
    // tier-1 parts are sorted, they merge into one
    t.sort_fresh().unwrap();
    assert_eq!(t.stats.merges.load(Ordering::Relaxed), 1);
    assert_eq!(t.part_count(), 2);
    assert_eq!(t.state.read().unwrap().parts[0].rows, 48_000);
    assert_eq!(t.merge_with(Duration::ZERO).unwrap(), 0, "a tier-2 part and a tier-1 part stay");
    assert_parts_sorted(&t);
    check_sql(&t, &all);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Rows before a time go: whole parts dropped, a split part rewritten (sorted and unsorted
/// parts both), tail rows folded first; answers equal the reference without those rows; the
/// result survives reopening. Also through SQL `DELETE FROM t WHERE ts < ..`.
#[test]
fn drop_before_removes_old_rows_and_keeps_order() {
    let dir = tmpdir("ttl");
    let all = vec![trades(0, 30_000), trades(30_000, 30_000), trades(60_000, 30_000), trades(90_000, 10_000)];
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    for (k, b) in all.iter().enumerate() {
        t.commit(b.clone()).unwrap();
        if k < 3 {
            t.fold(1).unwrap();
        }
        if k == 1 {
            t.sort_fresh().unwrap(); // a sorted part next to unsorted ones
        }
    }
    let ts_of = |i: i64| 1_000_000_000 + i * 1000 + (i * 7919 % 13) * 10;
    // inside the second batch: the first part goes, the second is split
    let cut = ts_of(45_000);
    let total: u64 = all.iter().map(|b| b.num_rows() as u64).sum();
    let dropped = t.drop_before(cut).unwrap();
    // reference: the same rows filtered
    let keep = |b: &RecordBatch| {
        let ts = b.column(0).as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
        let mask = datafusion::arrow::array::BooleanArray::from((0..b.num_rows()).map(|i| ts.value(i) >= cut).collect::<Vec<_>>());
        datafusion::arrow::compute::filter_record_batch(b, &mask).unwrap()
    };
    let rest: Vec<RecordBatch> = all.iter().map(keep).collect();
    let left: u64 = rest.iter().map(|b| b.num_rows() as u64).sum();
    assert_eq!(dropped, total - left);
    assert_eq!(t.rows() as u64, left);
    assert_eq!(t.tail_rows(), 0, "the tail was folded first");
    assert!(t.snapshot().parts.iter().all(|p| p.dash.read_all().unwrap().t.iter().all(|&x| x >= cut)));
    check_sql(&t, &rest);
    t.sort_fresh().unwrap();
    assert_parts_sorted(&t);
    check_sql(&t, &rest);
    drop(t);
    let t = GTable::open("t", &dir, None, None, true).unwrap();
    assert_eq!(t.rows() as u64, left);
    check_sql(&t, &rest);
    // nothing older: no-op
    assert_eq!(t.drop_before(cut).unwrap(), 0);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Line protocol fills columns by name (tags, typed fields, escapes, quoted strings), takes the
/// timestamp in the given precision, leaves missing columns NULL, and refuses unknown columns.
#[test]
fn line_protocol_rows_commit_like_csv() {
    let dir = tmpdir("ilp");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), false).unwrap();
    let body = b"trades,sym=S1 price=10.5,size=3i,note=\"a b\" 1000000000000\n\
# comment\n\
trades,sym=S\\ 2 price=11,size=4i 1000001\n\
\n\
trades price=12.25 1000002000\r\n";
    let b = t.parse_ilp(body, "n").unwrap();
    assert_eq!(b.num_rows(), 3);
    let row = |i: usize| b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap().value(i).to_string()).collect::<Vec<_>>().join("|");
    assert_eq!(row(0), "1970-01-01T00:16:40|S1|10.5|3|a b");
    assert_eq!(row(1), "1970-01-01T00:00:00.001000001|S 2|11.0|4|");
    assert_eq!(row(2), "1970-01-01T00:00:01.000002||12.25||");
    let b2 = t.parse_ilp(b"x,sym=S1 price=1 5\n", "s").unwrap();
    assert_eq!(ArrayFormatter::try_new(b2.column(0).as_ref(), &FormatOptions::default()).unwrap().value(0).to_string(), "1970-01-01T00:00:05");
    assert!(t.parse_ilp(b"x,colour=red price=1 5\n", "n").is_err(), "unknown column");
    assert!(t.parse_ilp(b"x price=1 notanumber\n", "n").is_err());
    assert!(t.parse_ilp(b"x ts=1 5\n", "n").is_err(), "time given as a field");
    assert_eq!(t.commit(b).unwrap(), 3);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// With dedup on (time, sym), a retried batch adds nothing, whether its rows are still in the
/// tail, folded into a part, or merged; duplicates inside one batch go too; distinct rows at
/// the same time stay; it holds across reopening (the WAL holds only the kept rows).
#[test]
fn dedup_drops_retried_rows_wherever_the_originals_are() {
    let dir = tmpdir("dedup");
    let mut sp = spec();
    sp.dedup = Some(vec!["sym".into()]);
    let t = GTable::open("t", &dir, Some(sp.clone()), Some(schema()), true).unwrap();
    let a = trades(0, 20_000);
    let b = trades(20_000, 20_000);
    assert_eq!(t.commit(a.clone()).unwrap(), 20_000);
    assert_eq!(t.commit(a.clone()).unwrap(), 0, "retry while in the tail");
    t.fold(1).unwrap();
    assert_eq!(t.commit(a.slice(5_000, 100)).unwrap(), 0, "retry of part of a folded batch");
    assert_eq!(t.commit(b.clone()).unwrap(), 20_000);
    t.fold(1).unwrap();
    t.sort_fresh().unwrap();
    assert_eq!(t.commit(b.slice(0, 10)).unwrap(), 0, "retry after a merge");
    // one batch holding its own duplicates, and a row at an existing time with a new sym
    let c = trades(40_000, 1000);
    let both = datafusion::arrow::compute::concat_batches(&schema(), &[c.clone(), c.clone()]).unwrap();
    assert_eq!(t.commit(both).unwrap(), 1000);
    let mut cols = a.slice(0, 1).columns().to_vec();
    cols[1] = Arc::new(StringArray::from(vec![Some("NEW")]));
    let other = RecordBatch::try_new(schema(), cols).unwrap();
    assert_eq!(t.commit(other.clone()).unwrap(), 1, "same time, other key: kept");
    assert_eq!(t.rows(), 41_001);
    assert_eq!(t.stats.duplicates_dropped.load(Ordering::Relaxed), 20_000 + 100 + 10 + 1000);
    check_sql(&t, &[a.clone(), b.clone(), c.clone(), other.clone()]);
    drop(t);
    let t = GTable::open("t", &dir, None, None, true).unwrap();
    assert_eq!(t.rows(), 41_001);
    assert_eq!(t.commit(c.clone()).unwrap(), 0, "retry after reopening (rows in the WAL)");
    assert!(std::fs::read_to_string(dir.join("table.spec")).unwrap().contains("dedup sym"));
    check_sql(&t, &[a, b, c, other]);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn periods_number_calendar_units() {
    // reference: Arrow's own calendar (days since 1970 formatted as dates)
    let first = -25_567i32; // 1900-01-01
    let n = 146_097 + 400; // over 400 years
    let days = datafusion::arrow::array::Int32Array::from((first..first + n).collect::<Vec<_>>());
    let dates = cast(&cast(&(Arc::new(days) as ArrayRef), &DataType::Date32).unwrap(), &DataType::Utf8).unwrap();
    let dates = dates.as_any().downcast_ref::<StringArray>().unwrap();
    for k in 0..n as usize {
        let d = dates.value(k);
        let (y, m): (i64, i64) = (d[..4].parse().unwrap(), d[5..7].parse().unwrap());
        let s = (first as i64 + k as i64) * 86_400 + 43_200;
        assert_eq!(Period::Month.of_secs(s), (y - 1970) * 12 + m - 1, "{d}");
        assert_eq!(Period::Year.of_secs(s), y - 1970, "{d}");
        assert_eq!(Period::Day.of_secs(s), first as i64 + k as i64);
    }
    // weeks start on Monday: 1970-01-05 is week 0
    assert_eq!(Period::Week.of_secs(4 * 86_400), 0);
    assert_eq!(Period::Week.of_secs(4 * 86_400 - 1), -1);
    assert_eq!(Period::Week.of_secs(11 * 86_400 - 1), 0);
    assert_eq!(Period::Hour.of_secs(3599), 0);
    assert_eq!(Period::Hour.of_secs(-1), -1);
}

/// Day partitions: a fold over three days writes three parts, a late row adds a part to its
/// own day, merges stay inside a day, and dropping old days drops whole parts (no rewrite).
#[test]
fn day_partitions_split_folds_and_bound_merges() {
    let dir = tmpdir("part");
    let mut sp = spec();
    sp.partition = Some(Period::Day);
    let t = GTable::open("t", &dir, Some(sp), Some(schema()), true).unwrap();
    let day = 86_400_000_000_000i64;
    let at = |b: RecordBatch, t0: i64| {
        let n = b.num_rows() as i64;
        let mut cols = b.columns().to_vec();
        cols[0] = Arc::new(TimestampNanosecondArray::from((0..n).map(|i| t0 + i * (3 * day / n)).collect::<Vec<_>>()));
        RecordBatch::try_new(schema(), cols).unwrap()
    };
    let d0 = 20_000 * day;
    let a = at(trades(0, 30_000), d0); // spans days 0, 1, 2
    t.commit(a.clone()).unwrap();
    t.fold(1).unwrap();
    let parts = t.snapshot().parts;
    assert_eq!(parts.len(), 3);
    let days: Vec<Option<i64>> = parts.iter().map(|p| t.part_partition(p)).collect();
    assert_eq!(days, vec![Some(20_000), Some(20_001), Some(20_002)]);
    // a late batch for day 0 only
    let mut late = trades(30_000, 500);
    let mut cols = late.columns().to_vec();
    cols[0] = Arc::new(TimestampNanosecondArray::from((0..500).map(|i| d0 + 7 + i).collect::<Vec<i64>>()));
    late = RecordBatch::try_new(schema(), cols).unwrap();
    t.commit(late.clone()).unwrap();
    t.fold(1).unwrap();
    assert_eq!(t.part_count(), 4);
    t.sort_fresh().unwrap();
    // merges never cross days: day 0's two parts became one, three parts in all
    let parts = t.snapshot().parts;
    assert_eq!(parts.len(), 3, "{:?}", parts.iter().map(|p| (p.seq, p.rows)).collect::<Vec<_>>());
    assert!(parts.iter().all(|p| t.part_partition(p).is_some()));
    check_sql(&t, &[a.clone(), late.clone()]);
    // drop days 0 and 1: whole parts go, nothing rewritten
    let seqs: Vec<u64> = parts.iter().map(|p| p.seq).collect();
    let dropped = t.drop_before(d0 + 2 * day).unwrap();
    let left = t.snapshot().parts;
    assert_eq!(left.len(), 1);
    assert!(seqs.contains(&left[0].seq), "the day-2 part is kept as it was");
    assert_eq!(dropped + left[0].rows, 30_500);
    drop(t);
    let t = GTable::open("t", &dir, None, None, true).unwrap();
    assert_eq!(t.spec.partition, Some(Period::Day));
    assert_eq!(t.rows() as u64, left[0].rows);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// N4: the GPU path gives the CPU's cells: counts, value counts, min and max exactly, sums to
/// rounding. Several parts (split over GPU segments) and a tail; negative values, NaN and
/// infinities; time slices, value and key filters, buckets (cells in workgroup memory and in
/// global memory), count-only. Skipped where there is no adapter at all.
#[cfg(feature = "gpu")]
#[test]
fn gpu_aggregation_matches_the_cpu() {
    use crate::gpu;
    if !gpu::describe().contains("queries") || gpu::describe().contains("unavailable") {
        eprintln!("no GPU adapter: skipped");
        return;
    }
    let dir = tmpdir("gpu");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), true).unwrap();
    let odd = |b: RecordBatch, start: i64| {
        let mut cols = b.columns().to_vec();
        let p = b.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        let v: Vec<f64> = (0..b.num_rows() as i64)
            .map(|i| {
                let r = start + i;
                match r {
                    _ if r % 389 == 0 => f64::NAN,
                    _ if r % 97 == 0 => -1e6 - r as f64 * 0.5,
                    150_001 => f64::INFINITY,
                    150_002 | 150_003 => f64::NEG_INFINITY,
                    _ => p.value(i as usize) * if r % 5 == 0 { -1.0 } else { 1.0 },
                }
            })
            .collect();
        cols[2] = Arc::new(Float64Array::from(v));
        RecordBatch::try_new(schema(), cols).unwrap()
    };
    let mut start = 0;
    for n in [150_000i64, 130_000, 200_000] {
        t.commit(odd(trades(start, n), start)).unwrap();
        t.fold(1).unwrap();
        start += n;
    }
    t.commit(odd(trades(start, 30_000), start)).unwrap();
    let snap = t.snapshot();
    let view = snap.view();
    let (lo, hi) = index::time_range(&view).unwrap();
    let groups = t.group_count(0);
    let mut seed = 0x9e37_79b9u64;
    let mut rnd = |n: u64| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 33) % n.max(1)
    };
    let span = (hi - lo) as u64;
    let before = gpu::QUERIES.load(Ordering::Relaxed);
    let tries = 120;
    for q in 0..tries {
        let (a, b) = (lo + rnd(span) as i64, lo + rnd(span) as i64);
        let (t0, t1) = match rnd(4) {
            0 => (None, None),
            1 => (Some(a.min(b)), None),
            _ => (Some(a.min(b)), Some(a.max(b))),
        };
        let count_only = rnd(6) == 0;
        let vmin = (!count_only && rnd(3) == 0).then(|| [-1e6, 0.0, 150.0, 300.0][rnd(4) as usize]);
        let g = (rnd(4) != 0).then_some(0);
        // (callers set keys only with a group column)
        let keys = (g.is_some() && rnd(3) == 0).then(|| (0..groups as u32).filter(|_| rnd(2) == 0).collect::<Vec<_>>());
        let buckets = (0..rnd(3))
            .map(|_| {
                let m = [1, 3, 15, 60][rnd(4) as usize];
                Bucket { o: lo + rnd(span / 4) as i64, w: (span / (m as u64 + 1)).max(1) as i64 + rnd(1000) as i64, m }
            })
            .collect();
        let req = AggReq { t0, t1, v: rnd(2) as usize, vmin, g, keys, buckets, m2: false, count_only };
        let run = |mode| {
            gpu::force_for_this_thread(mode);
            let r = index::agg_capped(&view, &req, groups, usize::MAX);
            gpu::force_for_this_thread(None);
            r.unwrap().0.into_vec()
        };
        let (cpu, on) = (run(Some(gpu::Mode::Off)), run(Some(gpu::Mode::Required)));
        assert_eq!(cpu.len(), on.len(), "query {q}: {req:?}");
        for ((g1, b1, x), (g2, b2, y)) in cpu.iter().zip(&on) {
            assert_eq!((g1, b1, x.count), (g2, b2, y.count), "query {q}: {req:?}");
            if count_only {
                continue;
            }
            assert_eq!((x.vn, x.min.to_bits(), x.max.to_bits()), (y.vn, y.min.to_bits(), y.max.to_bits()), "query {q} cell ({g1},{b1}): {req:?}");
            let ok = if x.sum.is_finite() { (x.sum - y.sum).abs() <= 1e-9 * x.sum.abs().max(1e6) } else { x.sum.to_bits() == y.sum.to_bits() || (x.sum.is_nan() && y.sum.is_nan()) };
            assert!(ok, "query {q} cell ({g1},{b1}): sum {} vs {}: {req:?}", x.sum, y.sum);
        }
    }
    let used = gpu::QUERIES.load(Ordering::Relaxed) - before;
    assert!(used > tries / 2, "GPU used for {used} of {tries} queries");
    eprintln!("{}", gpu::describe());
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// R4: DELETE and UPDATE on a durable table through SQL: atomic part rewrites, the index's
/// answers equal a plain scan's after each, and everything survives a reopen.
#[test]
fn sql_delete_and_update_rewrite_parts() {
    use crate::catalog::Role;
    let root = tmpdir("sqldml");
    std::fs::create_dir_all(&root).unwrap();
    let tables = Arc::new(Tables { data_dir: Some(root.clone()), durable: true, ..Default::default() });
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    let rows = |e: &crate::sql::SqlEngine, sql: &str| -> Vec<String> {
        let out = e.execute(sql, Role::Admin).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        let mut v = Vec::new();
        for b in &out.batches {
            let f: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap()).collect();
            for i in 0..b.num_rows() {
                v.push(f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|"));
            }
        }
        v
    };
    let tag = |e: &crate::sql::SqlEngine, sql: &str| e.execute(sql, Role::Writer).unwrap_or_else(|err| panic!("{sql}: {err:?}")).tag;
    rows(&e, "CREATE TABLE m (ts TIMESTAMP, sym VARCHAR, px DOUBLE, qty BIGINT, note VARCHAR) WITH (time = 'ts', value = 'px,qty', group = 'sym')");
    // three parts and a tail
    for k in 0..4 {
        let vals: Vec<String> = (0..500).map(|i| {
            let n = k * 500 + i;
            format!("(TIMESTAMP '2026-03-01 00:00:00' + INTERVAL '{n} seconds', '{}', {}.5, {}, 'n{}')", ["A", "B", "C", "D"][n % 4], n % 97, n % 13, n % 5)
        }).collect();
        tag(&e, &format!("INSERT INTO m VALUES {}", vals.join(",")));
        if k < 3 {
            tables.map.read().unwrap()["m"].fold(1).unwrap();
        }
    }
    let t = tables.map.read().unwrap()["m"].clone();
    assert_eq!(t.part_count(), 3);
    // the index's answer (fast path) and a plain scan's must agree
    let check = |e: &crate::sql::SqlEngine, want_rows: &str| {
        let q = "SELECT sym, COUNT(*), SUM(px), SUM(qty), MIN(px), MAX(qty) FROM m GROUP BY sym ORDER BY sym";
        let fast = rows(e, q);
        let plain = rows(e, "SELECT sym, COUNT(*), SUM(px), SUM(qty), MIN(px), MAX(qty) FROM (SELECT * FROM m WHERE note IS NOT NULL OR note IS NULL) GROUP BY sym ORDER BY sym");
        assert_eq!(fast, plain);
        assert_eq!(rows(e, "SELECT COUNT(*) FROM m"), vec![want_rows.to_string()]);
    };
    check(&e, "2000");
    // DELETE by a value and a non-index column
    let n_del = rows(&e, "SELECT COUNT(*) FROM m WHERE qty = 7 OR note = 'n3'")[0].clone();
    assert_eq!(tag(&e, "DELETE FROM m WHERE qty = 7 OR note = 'n3'"), format!("DELETE {n_del}"));
    let left: u64 = 2000 - n_del.parse::<u64>().unwrap();
    check(&e, &left.to_string());
    assert_eq!(rows(&e, "SELECT COUNT(*) FROM m WHERE qty = 7 OR note = 'n3'"), vec!["0"]);
    // NULL predicate keeps the row
    tag(&e, "INSERT INTO m VALUES (TIMESTAMP '2026-03-02 00:00:00', 'E', NULL, 1, NULL)");
    assert_eq!(tag(&e, "DELETE FROM m WHERE px > 1000000"), "DELETE 0");
    let n_big = rows(&e, "SELECT COUNT(*) FROM m WHERE px > 10")[0].clone();
    assert_eq!(tag(&e, "DELETE FROM m WHERE px > 10"), format!("DELETE {n_big}"));
    assert_eq!(rows(&e, "SELECT COUNT(*) FROM m WHERE sym = 'E'"), vec!["1"]);
    let left = rows(&e, "SELECT COUNT(*) FROM m")[0].clone();
    check(&e, &left);
    // UPDATE values, a group column and a plain column; NULL-safe
    let n_up = rows(&e, "SELECT COUNT(*) FROM m WHERE sym = 'B'")[0].clone();
    assert_eq!(tag(&e, "UPDATE m SET px = px * 2, qty = qty + 100, note = 'upd' WHERE sym = 'B'"), format!("UPDATE {n_up}"));
    assert_eq!(rows(&e, "SELECT COUNT(*) FROM m WHERE note = 'upd' AND qty >= 100"), vec![n_up.clone()]);
    tag(&e, "UPDATE m SET sym = 'Z' WHERE sym = 'C'");
    assert_eq!(rows(&e, "SELECT COUNT(*) FROM m WHERE sym = 'C'"), vec!["0"]);
    check(&e, &left);
    // refused: the time column, subqueries
    assert!(e.execute("UPDATE m SET ts = TIMESTAMP '2027-01-01 00:00:00'", Role::Writer).is_err());
    assert!(e.execute("DELETE FROM m WHERE px IN (SELECT px FROM m)", Role::Writer).is_err());
    // the time-cut DELETE still drops by parts
    tag(&e, "DELETE FROM m WHERE ts < TIMESTAMP '2026-03-01 00:05:00'");
    assert_eq!(rows(&e, "SELECT COUNT(*) FROM m WHERE ts < TIMESTAMP '2026-03-01 00:05:00'"), vec!["0"]);
    let before = rows(&e, "SELECT sym, COUNT(*), SUM(px), SUM(qty) FROM m GROUP BY sym ORDER BY sym");
    // reopen: all of it durable
    drop((e, t));
    tables.map.write().unwrap().clear();
    std::thread::sleep(std::time::Duration::from_millis(200));
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    super::http::install(&tables, &e, GTable::open("m", &root.join("m"), None, None, true).unwrap()).unwrap();
    assert_eq!(rows(&e, "SELECT sym, COUNT(*), SUM(px), SUM(qty) FROM m GROUP BY sym ORDER BY sym"), before);
    // a DELETE of everything leaves an empty table
    tag(&e, "DELETE FROM m");
    assert_eq!(rows(&e, "SELECT COUNT(*) FROM m"), vec!["0"]);
    drop(e);
    tables.map.write().unwrap().clear();
}

/// R4: BEGIN .. COMMIT across tables: all or nothing, for readers and after a crash.
#[test]
fn transactions_commit_across_tables_or_not_at_all() {
    use crate::catalog::Role;
    let root = tmpdir("sqltxn");
    std::fs::create_dir_all(&root).unwrap();
    let tables = Arc::new(Tables { data_dir: Some(root.clone()), durable: true, ..Default::default() });
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    let count = |e: &crate::sql::SqlEngine, t: &str| -> String {
        let out = e.execute(&format!("SELECT COUNT(*) FROM {t}"), Role::Reader).unwrap();
        ArrayFormatter::try_new(out.batches[0].column(0).as_ref(), &FormatOptions::default()).unwrap().value(0).to_string()
    };
    e.execute("CREATE TABLE acct (ts TIMESTAMP, who VARCHAR, amt BIGINT)", Role::Admin).unwrap();
    e.execute("CREATE TABLE audit (ts TIMESTAMP, what VARCHAR, n BIGINT)", Role::Admin).unwrap();
    // a whole block in one request
    let out = e.execute_script("BEGIN; INSERT INTO acct VALUES ('2026-01-01T00:00:00', 'a', 10), ('2026-01-01T00:00:01', 'b', -10); INSERT INTO audit (ts, what) VALUES ('2026-01-01T00:00:01', 'transfer'); COMMIT", Role::Writer).unwrap();
    assert_eq!(out.tag, "COMMIT");
    assert_eq!((count(&e, "acct"), count(&e, "audit")), ("2".into(), "1".into()));
    // a connection's transaction: invisible to others until COMMIT
    let mut s = crate::sql::Session::default();
    e.execute_in(&mut s, "BEGIN", Role::Writer).unwrap();
    assert_eq!(e.execute_in(&mut s, "INSERT INTO acct VALUES ('2026-01-01T00:00:02', 'c', 5)", Role::Writer).unwrap().tag, "INSERT 0 1");
    e.execute_in(&mut s, "INSERT INTO audit SELECT ts, 'more', 1 FROM acct", Role::Writer).unwrap();
    assert!(s.in_transaction());
    assert_eq!((count(&e, "acct"), count(&e, "audit")), ("2".into(), "1".into()));
    assert_eq!(e.execute_in(&mut s, "COMMIT", Role::Writer).unwrap().tag, "COMMIT");
    assert_eq!((count(&e, "acct"), count(&e, "audit")), ("3".into(), "3".into()));
    // ROLLBACK, and an error inside: nothing
    e.execute_script("BEGIN; INSERT INTO acct VALUES ('2026-01-01T00:00:03', 'd', 1); INSERT INTO audit VALUES ('2026-01-01T00:00:03', 'x', 1); ROLLBACK", Role::Writer).unwrap();
    let mut s = crate::sql::Session::default();
    e.execute_in(&mut s, "BEGIN; INSERT INTO acct VALUES ('2026-01-01T00:00:04', 'e', 1)", Role::Writer).unwrap();
    assert!(e.execute_in(&mut s, "INSERT INTO nosuch VALUES (1)", Role::Writer).is_err());
    assert!(e.execute_in(&mut s, "INSERT INTO audit VALUES ('2026-01-01T00:00:04', 'y', 1)", Role::Writer).is_err(), "failed transaction");
    assert_eq!(e.execute_in(&mut s, "COMMIT", Role::Writer).unwrap().tag, "ROLLBACK");
    assert!(e.execute_script("BEGIN; INSERT INTO acct VALUES ('2026-01-01T00:00:05', 'f', 1)", Role::Writer).is_err(), "left open");
    assert!(e.execute_script("BEGIN; DELETE FROM acct; COMMIT", Role::Writer).is_err());
    assert!(e.execute_script("BEGIN; INSERT INTO acct VALUES ('2026-01-01T00:00:05', 'f', 1); COMMIT", Role::Reader).is_err(), "readers may not write");
    assert_eq!((count(&e, "acct"), count(&e, "audit")), ("3".into(), "3".into()));
    // the commit record fails: neither table gets the rows, now or after recovery
    crate::fault::set_failing(&format!("txn_commit@{}", root.display()), true);
    assert!(e.execute_script("BEGIN; INSERT INTO acct VALUES ('2026-01-01T00:00:06', 'g', 1); INSERT INTO audit VALUES ('2026-01-01T00:00:06', 'z', 1); COMMIT", Role::Writer).is_err());
    crate::fault::set_failing(&format!("txn_commit@{}", root.display()), false);
    assert_eq!((count(&e, "acct"), count(&e, "audit")), ("3".into(), "3".into()));
    // later commits are not held back by the failed one
    e.execute("INSERT INTO acct VALUES ('2026-01-01T00:00:07', 'h', 1)", Role::Writer).unwrap();
    assert_eq!(count(&e, "acct"), "4");
    // recovery as a new process: committed rows replay from the WAL, the failed ones do not
    drop(e);
    tables.map.write().unwrap().clear();
    std::thread::sleep(std::time::Duration::from_millis(200));
    super::txn::forget(&root);
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    for n in ["acct", "audit"] {
        super::http::install(&tables, &e, GTable::open(n, &root.join(n), None, None, true).unwrap()).unwrap();
    }
    assert_eq!((count(&e, "acct"), count(&e, "audit")), ("4".into(), "3".into()));
    // and transactions go on after the restart (new ids)
    e.execute_script("BEGIN; INSERT INTO acct VALUES ('2026-01-01T00:00:08', 'i', 1); INSERT INTO audit VALUES ('2026-01-01T00:00:08', 'w', 1); COMMIT", Role::Writer).unwrap();
    assert_eq!((count(&e, "acct"), count(&e, "audit")), ("5".into(), "4".into()));
    drop(e);
    tables.map.write().unwrap().clear();
}

/// R4: concurrent multi-table transactions and readers: every snapshot sees each transaction
/// in both tables or in neither (the two tables' totals always match).
#[test]
fn transactions_are_atomic_for_concurrent_readers() {
    use crate::catalog::Role;
    let root = tmpdir("sqltxnc");
    std::fs::create_dir_all(&root).unwrap();
    let tables = Arc::new(Tables { data_dir: Some(root.clone()), durable: true, ..Default::default() });
    let e = Arc::new(crate::sql::SqlEngine::new(Some(256)).unwrap());
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    e.execute("CREATE TABLE l (ts TIMESTAMP, k VARCHAR, n BIGINT)", Role::Admin).unwrap();
    e.execute("CREATE TABLE r (ts TIMESTAMP, k VARCHAR, n BIGINT)", Role::Admin).unwrap();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writers: Vec<_> = (0..3)
        .map(|w| {
            let e = e.clone();
            std::thread::spawn(move || {
                for i in 0..40 {
                    let n = (w * 1000 + i) % 7 + 1;
                    e.execute_script(&format!("BEGIN; INSERT INTO l VALUES ('2026-01-01T00:00:00', 'w{w}', {n}); INSERT INTO r VALUES ('2026-01-01T00:00:00', 'w{w}', {n}), ('2026-01-01T00:00:01', 'w{w}', 0); COMMIT"), Role::Writer).unwrap();
                }
            })
        })
        .collect();
    let reader = {
        let (e, stop) = (e.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut checks = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let out = e.execute("SELECT (SELECT COALESCE(SUM(n), 0) FROM l) AS a, (SELECT COALESCE(SUM(n), 0) FROM r) AS b, (SELECT COUNT(*) FROM r) AS c, (SELECT COUNT(*) FROM l) AS d", Role::Reader).unwrap();
                let f: Vec<String> = out.batches[0].columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap().value(0).to_string()).collect();
                assert_eq!(f[0], f[1], "sums differ: {f:?}");
                assert_eq!(f[2].parse::<u64>().unwrap(), 2 * f[3].parse::<u64>().unwrap(), "counts differ: {f:?}");
                checks += 1;
            }
            checks
        })
    };
    for w in writers {
        w.join().unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(reader.join().unwrap() > 0);
    let out = e.execute("SELECT COUNT(*) FROM l", Role::Reader).unwrap();
    assert_eq!(ArrayFormatter::try_new(out.batches[0].column(0).as_ref(), &FormatOptions::default()).unwrap().value(0).to_string(), "120");
    drop(e);
    tables.map.write().unwrap().clear();
}

/// R4 checker: random inserts, multi-table transactions (committed, rolled back, failed at the
/// commit record), DELETEs, UPDATEs, folds, merges and reopens on two durable tables, against
/// an in-memory model of both. After every step each table's rows must equal the model's.
/// SPEEDYDB_TXN_CHECK_STEPS sets the length (default 120), SPEEDYDB_TXN_CHECK_SEED the seed.
#[test]
fn randomized_transaction_checker() {
    use crate::catalog::Role;
    let steps: usize = std::env::var("SPEEDYDB_TXN_CHECK_STEPS").ok().and_then(|v| v.parse().ok()).unwrap_or(120);
    let mut seed: u64 = std::env::var("SPEEDYDB_TXN_CHECK_SEED").ok().and_then(|v| v.parse().ok()).unwrap_or(0x5eed_1234);
    eprintln!("randomized_transaction_checker: seed {seed}, {steps} steps");
    let mut rnd = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    let root = tmpdir("txncheck");
    std::fs::create_dir_all(&root).unwrap();
    let tables = Arc::new(Tables { data_dir: Some(root.clone()), durable: true, ..Default::default() });
    let open = |tables: &Arc<Tables>| {
        let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
        e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
        e
    };
    let mut e = open(&tables);
    for t in ["ta", "tb"] {
        e.execute(&format!("CREATE TABLE {t} (ts TIMESTAMP, k VARCHAR, v BIGINT, w DOUBLE) WITH (time = 'ts', value = 'v,w', group = 'k')"), Role::Admin).unwrap();
    }
    // the model: (ts seconds, k, v, w) per table
    let mut model: [Vec<(i64, String, i64, f64)>; 2] = [vec![], vec![]];
    let mut clock = 0i64;
    let dump = |e: &crate::sql::SqlEngine, t: &str| -> Vec<String> {
        let out = e.execute(&format!("SELECT CAST(date_part('epoch', ts) AS BIGINT), k, v, w FROM {t} ORDER BY 1, 2, 3, 4"), Role::Reader).unwrap();
        let mut v = Vec::new();
        for b in &out.batches {
            let f: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap()).collect();
            for i in 0..b.num_rows() {
                v.push(f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|"));
            }
        }
        v
    };
    let render = |m: &Vec<(i64, String, i64, f64)>| -> Vec<String> {
        let mut m = m.clone();
        m.sort_by(|a, b| (a.0, &a.1, a.2).cmp(&(b.0, &b.1, b.2)).then(a.3.partial_cmp(&b.3).unwrap()));
        m.iter().map(|r| format!("{}|{}|{}|{:?}", r.0, r.1, r.2, r.3)).collect()
    };
    let rows_sql = |rs: &[(i64, String, i64, f64)]| rs.iter().map(|r| format!("(TO_TIMESTAMP_SECONDS({}), '{}', {}, {:?})", r.0, r.1, r.2, r.3)).collect::<Vec<_>>().join(", ");
    let mut make_rows = |rnd: &mut dyn FnMut(u64) -> u64, n: usize| -> Vec<(i64, String, i64, f64)> {
        (0..n)
            .map(|_| {
                clock += 1 + rnd(3) as i64;
                (clock, ["a", "b", "c", "d", "e"][rnd(5) as usize].to_string(), rnd(50) as i64 - 10, (rnd(1000) as f64) / 4.0)
            })
            .collect()
    };
    let names = ["ta", "tb"];
    let mut counts = [0usize; 9];
    for step in 0..steps {
        let op = rnd(100);
        let what;
        if op < 25 {
            // single insert
            let i = rnd(2) as usize;
            let n = 1 + rnd(20) as usize;
            let rs = make_rows(&mut rnd, n);
            e.execute(&format!("INSERT INTO {} VALUES {}", names[i], rows_sql(&rs)), Role::Writer).unwrap();
            model[i].extend(rs);
            what = 0;
        } else if op < 45 {
            // a transaction over both tables: committed, rolled back, or failing at the commit record
            let (na, nb) = (1 + rnd(10) as usize, 1 + rnd(10) as usize);
            let (ra, rb) = (make_rows(&mut rnd, na), make_rows(&mut rnd, nb));
            let fate = rnd(4);
            let end = if fate == 1 { "ROLLBACK" } else { "COMMIT" };
            let point = format!("txn_commit@{}", root.display());
            if fate == 2 {
                crate::fault::set_failing(&point, true);
            }
            let r = e.execute_script(&format!("BEGIN; INSERT INTO ta VALUES {}; INSERT INTO tb VALUES {}; {end}", rows_sql(&ra), rows_sql(&rb)), Role::Writer);
            crate::fault::set_failing(&point, false);
            match fate {
                1 => assert_eq!(r.unwrap().tag, "ROLLBACK"),
                2 => assert!(r.is_err()),
                _ => {
                    r.unwrap();
                    model[0].extend(ra);
                    model[1].extend(rb);
                }
            }
            what = match fate { 1 => 2, 2 => 3, _ => 1 };
        } else if op < 57 {
            // DELETE on a value or group
            let i = rnd(2) as usize;
            let (c, x) = (rnd(3), rnd(40) as i64 - 10);
            let (pred, f): (String, Box<dyn Fn(&(i64, String, i64, f64)) -> bool>) = match c {
                0 => (format!("v = {x}"), Box::new(move |r| r.2 == x)),
                1 => {
                    let k = ["a", "b", "c", "d", "e"][(x.unsigned_abs() % 5) as usize].to_string();
                    (format!("k = '{k}' AND v > 20"), Box::new(move |r| r.1 == k && r.2 > 20))
                }
                _ => (format!("w < {}", x * 4), Box::new(move |r| r.3 < (x * 4) as f64)),
            };
            let want = model[i].iter().filter(|r| f(r)).count();
            assert_eq!(e.execute(&format!("DELETE FROM {} WHERE {pred}", names[i]), Role::Writer).unwrap().tag, format!("DELETE {want}"), "step {step}");
            model[i].retain(|r| !f(r));
            what = 4;
        } else if op < 67 {
            // UPDATE values and the group column
            let i = rnd(2) as usize;
            let k = ["a", "b", "c", "d", "e"][rnd(5) as usize].to_string();
            let nk = ["a", "b", "c", "d", "e"][rnd(5) as usize].to_string();
            let want = model[i].iter().filter(|r| r.1 == k).count();
            assert_eq!(e.execute(&format!("UPDATE {} SET v = v + 1, w = w * 2, k = '{nk}' WHERE k = '{k}'", names[i]), Role::Writer).unwrap().tag, format!("UPDATE {want}"), "step {step}");
            for r in model[i].iter_mut().filter(|r| r.1 == k) {
                r.2 += 1;
                r.3 *= 2.0;
                r.1 = nk.clone();
            }
            what = 5;
        } else if op < 80 {
            tables.map.read().unwrap()[names[rnd(2) as usize]].fold(1).unwrap();
            what = 6;
        } else if op < 90 {
            let t = tables.map.read().unwrap()[names[rnd(2) as usize]].clone();
            let _ = t.sort_fresh();
            let _ = t.merge_with(std::time::Duration::ZERO);
            what = 7;
        } else {
            // close everything and reopen from disk (as a new process: the commit log too)
            drop(e);
            tables.map.write().unwrap().clear();
            std::thread::sleep(std::time::Duration::from_millis(100));
            super::txn::forget(&root);
            e = open(&tables);
            for n in names {
                super::http::install(&tables, &e, GTable::open(n, &root.join(n), None, None, true).unwrap()).unwrap();
            }
            what = 8;
        }
        counts[what] += 1;
        for i in 0..2 {
            assert_eq!(dump(&e, names[i]), render(&model[i]), "table {} after step {step} (op kind {what})", names[i]);
        }
    }
    eprintln!("ops: insert {}, txn commit {}, rollback {}, failed {}, delete {}, update {}, fold {}, merge {}, reopen {}", counts[0], counts[1], counts[2], counts[3], counts[4], counts[5], counts[6], counts[7], counts[8]);
    drop(e);
    tables.map.write().unwrap().clear();
}

/// R4: a primary key rejects a commit with a duplicate (nothing of it committed); dedup drops.
#[test]
fn primary_key_rejects_duplicates() {
    use crate::catalog::Role;
    let root = tmpdir("pk");
    std::fs::create_dir_all(&root).unwrap();
    let tables = Arc::new(Tables { data_dir: Some(root.clone()), durable: true, ..Default::default() });
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    e.execute("CREATE TABLE p (ts TIMESTAMP, id VARCHAR, x BIGINT) WITH (time = 'ts', value = 'x', group = 'id', primary_key = 'id')", Role::Admin).unwrap();
    let count = || {
        let out = e.execute("SELECT COUNT(*) FROM p", Role::Reader).unwrap();
        ArrayFormatter::try_new(out.batches[0].column(0).as_ref(), &FormatOptions::default()).unwrap().value(0).to_string()
    };
    e.execute("INSERT INTO p VALUES ('2026-01-01T00:00:00', 'a', 1), ('2026-01-01T00:00:00', 'b', 2)", Role::Writer).unwrap();
    // same (ts, id) as an existing row, or twice in one statement: refused, nothing committed
    assert!(e.execute("INSERT INTO p VALUES ('2026-01-01T00:00:01', 'c', 3), ('2026-01-01T00:00:00', 'a', 9)", Role::Writer).is_err());
    assert!(e.execute("INSERT INTO p VALUES ('2026-01-01T00:00:02', 'd', 1), ('2026-01-01T00:00:02', 'd', 2)", Role::Writer).is_err());
    assert_eq!(count(), "2");
    // also once folded to a part, and inside a transaction (which then commits nothing)
    tables.map.read().unwrap()["p"].fold(1).unwrap();
    assert!(e.execute("INSERT INTO p VALUES ('2026-01-01T00:00:00', 'b', 5)", Role::Writer).is_err());
    e.execute("CREATE TABLE q (ts TIMESTAMP, id VARCHAR, x BIGINT)", Role::Admin).unwrap();
    assert!(e.execute_script("BEGIN; INSERT INTO q VALUES ('2026-01-01T00:00:00', 'z', 1); INSERT INTO p VALUES ('2026-01-01T00:00:00', 'a', 1); COMMIT", Role::Writer).is_err());
    let out = e.execute("SELECT COUNT(*) FROM q", Role::Reader).unwrap();
    assert_eq!(ArrayFormatter::try_new(out.batches[0].column(0).as_ref(), &FormatOptions::default()).unwrap().value(0).to_string(), "0");
    // a new key is fine; the spec survives a reopen
    e.execute("INSERT INTO p VALUES ('2026-01-01T00:00:00', 'c', 3)", Role::Writer).unwrap();
    assert_eq!(count(), "3");
    assert!(std::fs::read_to_string(root.join("p").join("table.spec")).unwrap().contains("unique 1"));
    drop(e);
    tables.map.write().unwrap().clear();
}


/// T4: DECIMAL prices stay exact: 1000 × 0.10 sums to 100.00 (f64 gives 99.99999999999859) in
/// the tail, after a fold, by group, and after a reopen; the column keeps its decimal type.
#[test]
fn decimal_prices_stay_exact() {
    use crate::catalog::Role;
    let root = tmpdir("decimal");
    std::fs::create_dir_all(&root).unwrap();
    let tables = Arc::new(Tables { data_dir: Some(root.clone()), durable: true, ..Default::default() });
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    let rows = |e: &crate::sql::SqlEngine, sql: &str| -> Vec<String> {
        let out = e.execute(sql, Role::Admin).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        let mut v = Vec::new();
        for b in &out.batches {
            let f: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap()).collect();
            for i in 0..b.num_rows() {
                v.push(f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|"));
            }
        }
        v
    };
    rows(&e, "CREATE TABLE px (ts TIMESTAMP, sym VARCHAR, price DECIMAL(18,2)) WITH (time = 'ts', value = 'price', group = 'sym')");
    let vals: Vec<String> = (0..1000).map(|i| format!("(TIMESTAMP '2026-01-01 00:00:00' + INTERVAL '{i} seconds', '{}', 0.10)", if i % 2 == 0 { "A" } else { "B" })).collect();
    rows(&e, &format!("INSERT INTO px VALUES {}", vals.join(", ")));
    // more digits than a double holds, in every statement that can carry them; doubles as before
    rows(&e, "CREATE TABLE big (ts TIMESTAMP, m DECIMAL(38,6), d DOUBLE) WITH (time = 'ts')");
    rows(&e, "INSERT INTO big VALUES (TIMESTAMP '2026-01-01', 12345678901234567.89, 0.1), (TIMESTAMP '2026-01-02', -1000000000000000000000.000001, 0.30000000000000004), (TIMESTAMP '2026-01-03', 1.5, NULL), (TIMESTAMP '2026-01-04', NULL, 0.12345678901234567890)");
    e.execute_script("BEGIN; INSERT INTO big VALUES (TIMESTAMP '2026-01-05', 98765432109876543.21, 2.5), (TIMESTAMP '2026-01-06', 0.25, 3); INSERT INTO big (ts, m) VALUES (TIMESTAMP '2026-01-07', 1234567890123456789012); COMMIT", Role::Writer).unwrap();
    rows(&e, "UPDATE big SET m = 11111111111111111.11 WHERE m = 98765432109876543.21");
    rows(&e, "DELETE FROM big WHERE m = 1234567890123456789012");
    assert_eq!(rows(&e, "SELECT m, d FROM big ORDER BY ts"), vec!["12345678901234567.890000|0.1", "-1000000000000000000000.000001|0.30000000000000004", "1.500000|", "|0.12345678901234568", "11111111111111111.110000|2.5", "0.250000|3.0"]);
    assert_eq!(rows(&e, "SELECT COUNT(*) FROM big WHERE m IN (12345678901234567.89, 1.5) OR m < -1000000000000000000000"), vec!["3"]);
    assert_eq!(rows(&e, "SELECT CAST(12345678901234567.89 AS DECIMAL(38,2)) AS a"), vec!["12345678901234567.89"]);
    rows(&e, "DROP TABLE big");
    let check = |e: &crate::sql::SqlEngine, when: &str| {
        assert_eq!(rows(e, "SELECT arrow_typeof(price) FROM px LIMIT 1"), vec!["Decimal128(18, 2)"], "{when}");
        assert_eq!(rows(e, "SELECT SUM(price), MIN(price), MAX(price) FROM px"), vec!["100.00|0.10|0.10"], "{when}");
        assert_eq!(rows(e, "SELECT sym, SUM(price) FROM px GROUP BY sym ORDER BY sym"), vec!["A|50.00", "B|50.00"], "{when}");
        assert_eq!(rows(e, "SELECT SUM(price) FROM px WHERE ts >= TIMESTAMP '2026-01-01 00:08:20'"), vec!["50.00"], "{when}");
    };
    check(&e, "tail");
    let t = tables.map.read().unwrap()["px"].clone();
    while t.fold(1).unwrap() > 0 {}
    check(&e, "folded");
    drop((e, t));
    tables.map.write().unwrap().clear();
    std::thread::sleep(std::time::Duration::from_millis(200));
    let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    super::http::install(&tables, &e, GTable::open("px", &root.join("px"), None, None, true).unwrap()).unwrap();
    check(&e, "reopened");
    drop(e);
    tables.map.write().unwrap().clear();
}

/// A5: an online backup taken while transactions commit across two tables (and folds run) opens
/// as a database where both tables agree (each transaction whole or absent), holding at least
/// every row committed before it started and none written after it ended; a MANIFEST of a newer
/// format is refused with a clear message.
#[test]
fn online_backup_is_consistent_and_restores() {
    use crate::catalog::Role;
    let root = tmpdir("backup_src");
    let dest = tmpdir("backup_dst");
    let _ = std::fs::remove_dir_all(&dest);
    std::fs::create_dir_all(&root).unwrap();
    let tables = Arc::new(Tables { data_dir: Some(root.clone()), durable: true, ..Default::default() });
    let e = Arc::new(crate::sql::SqlEngine::new(Some(256)).unwrap());
    e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
    e.execute("CREATE TABLE l (ts TIMESTAMP, k VARCHAR, n BIGINT)", Role::Admin).unwrap();
    e.execute("CREATE TABLE r (ts TIMESTAMP, k VARCHAR, n BIGINT)", Role::Admin).unwrap();
    let txn = |e: &crate::sql::SqlEngine, i: u64| {
        e.execute_script(&format!("BEGIN; INSERT INTO l VALUES ('2026-01-01T00:00:00', 'k', {i}); INSERT INTO r VALUES ('2026-01-01T00:00:00', 'k', {i}), ('2026-01-01T00:00:01', 'k', 0); COMMIT"), Role::Writer).unwrap();
    };
    for i in 0..50 {
        txn(&e, i);
    }
    // some rows in parts, the rest in the WAL tail
    for n in ["l", "r"] {
        tables.map.read().unwrap()[n].fold(1).unwrap();
    }
    for i in 50..80 {
        txn(&e, i);
    }
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let (e, stop, tables) = (e.clone(), stop.clone(), tables.clone());
        std::thread::spawn(move || {
            let mut i = 1000;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                txn(&e, i);
                if i % 25 == 0 {
                    let t = tables.map.read().unwrap()["l"].clone();
                    t.fold(1).unwrap();
                }
                i += 1;
            }
            i - 1000
        })
    };
    std::thread::sleep(std::time::Duration::from_millis(100));
    let out = super::backup::backup(&tables, &dest).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let during = writer.join().unwrap();
    assert!(during > 0, "transactions ran during the backup");
    assert!(out.contains("\"tables\":2"), "{out}");
    assert!(dest.join("BACKUP").exists() && dest.join("txlog").exists());
    // refused: inside the data directory, or an existing directory
    assert!(super::backup::backup(&tables, &root.join("inner")).is_err());
    assert!(super::backup::backup(&tables, &dest).is_err());
    let after_l: u64 = rows_u64(&e, "SELECT COUNT(*) FROM l");
    drop(e);
    tables.map.write().unwrap().clear();
    super::txn::forget(&root);
    // restore: open the backup as a data directory
    let t2 = Arc::new(Tables { data_dir: Some(dest.clone()), durable: true, ..Default::default() });
    let e2 = crate::sql::SqlEngine::new(Some(256)).unwrap();
    e2.set_catalog(Arc::new(super::http::SqlCatalog { tables: t2.clone() }));
    for n in ["l", "r"] {
        super::http::install(&t2, &e2, GTable::open(n, &dest.join(n), None, None, true).unwrap()).unwrap();
    }
    let (cl, cr) = (rows_u64(&e2, "SELECT COUNT(*) FROM l"), rows_u64(&e2, "SELECT COUNT(*) FROM r"));
    assert_eq!(cr, 2 * cl, "every transaction whole in the backup: l {cl}, r {cr}");
    assert_eq!(rows_u64(&e2, "SELECT SUM(n) FROM l"), rows_u64(&e2, "SELECT SUM(n) FROM r"));
    assert!(cl >= 80, "rows from before the backup: {cl}");
    assert!(cl < after_l, "rows from after the backup are not in it: {cl} vs {after_l}");
    drop(e2);
    t2.map.write().unwrap().clear();
    super::txn::forget(&dest);
    // a newer format is refused
    let m = dest.join("l").join("MANIFEST");
    let text = std::fs::read_to_string(&m).unwrap();
    assert!(text.starts_with(&format!("format {}\n", super::backup::FORMAT)), "{text}");
    std::fs::write(&m, text.replacen(&format!("format {}", super::backup::FORMAT), "format 99", 1)).unwrap();
    let err = GTable::open("l", &dest.join("l"), None, None, true).err().unwrap();
    assert!(err.contains("newer SpeedyDB"), "{err}");
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&dest);
}

fn rows_u64(e: &crate::sql::SqlEngine, sql: &str) -> u64 {
    let out = e.execute(sql, crate::catalog::Role::Admin).unwrap();
    let a = datafusion::arrow::compute::cast(out.batches[0].column(0), &DataType::UInt64).unwrap();
    a.as_any().downcast_ref::<datafusion::arrow::array::UInt64Array>().unwrap().value(0)
}

/// I4: background threads run below normal priority on Windows (queries win busy cores).
#[cfg(windows)]
#[test]
fn background_threads_below_normal_on_windows() {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentThread() -> *mut std::ffi::c_void;
        fn GetThreadPriority(thread: *mut std::ffi::c_void) -> i32;
    }
    let p = std::thread::spawn(|| {
        super::background_priority();
        // SAFETY: the current thread's pseudo-handle.
        unsafe { GetThreadPriority(GetCurrentThread()) }
    })
    .join()
    .unwrap();
    assert_eq!(p, -1);
}

/// I7: a materialized view equals its query on the source: rows from before it (folded and in
/// the tail), rows committed while it is made, later INSERTs and transactions, after a restart;
/// the source cannot be dropped under it.
#[test]
fn materialized_view_equals_its_query() {
    use crate::catalog::Role;
    let root = tmpdir("matview");
    std::fs::create_dir_all(&root).unwrap();
    let open_all = |tables: &Arc<Tables>| {
        let e = Arc::new(crate::sql::SqlEngine::new(Some(256)).unwrap());
        e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
        e
    };
    let tables = Arc::new(Tables { data_dir: Some(root.clone()), durable: true, ..Default::default() });
    let e = open_all(&tables);
    let rows = |e: &crate::sql::SqlEngine, sql: &str| -> Vec<String> {
        let out = e.execute(sql, Role::Admin).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        let mut v = Vec::new();
        for b in &out.batches {
            let f: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap()).collect();
            for i in 0..b.num_rows() {
                v.push(f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|"));
            }
        }
        v
    };
    rows(&e, "CREATE TABLE trades (ts TIMESTAMP, sym VARCHAR, price DOUBLE, size BIGINT) WITH (time = 'ts', value = 'price,size', group = 'sym')");
    let mut seed: u64 = 99;
    let mut batch = move |n: usize, base: u64| -> String {
        let v: Vec<String> = (0..n)
            .map(|_| {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let r = seed >> 33;
                let price = if r % 13 == 0 { "NULL".to_string() } else { format!("{}", (r % 400) as f64 * 0.25) };
                format!("(TIMESTAMP '2026-01-01 00:00:00' + INTERVAL '{} seconds', 'S{}', {price}, {})", base + (r % 600), r % 4, r % 7)
            })
            .collect();
        format!("INSERT INTO trades VALUES {}", v.join(", "))
    };
    rows(&e, &batch(500, 0));
    tables.map.read().unwrap()["trades"].fold(1).unwrap();
    rows(&e, &batch(300, 0));
    let q = "SELECT date_bin(INTERVAL '1 minute', ts) AS m, sym, COUNT(*) AS n, COUNT(price) AS np, SUM(size) AS vol, AVG(price) AS px, MIN(price) AS lo, MAX(size) AS hi FROM trades WHERE size > 0 GROUP BY 1, 2";
    // a writer during the creation
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let w = {
        let (e, stop) = (e.clone(), stop.clone());
        let mut b2 = batch.clone();
        std::thread::spawn(move || {
            let mut k = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                e.execute(&b2(20, 600), Role::Writer).unwrap();
                k += 1;
            }
            k
        })
    };
    std::thread::sleep(std::time::Duration::from_millis(30));
    rows(&e, &format!("CREATE MATERIALIZED VIEW per_min AS {q}"));
    std::thread::sleep(std::time::Duration::from_millis(30));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(w.join().unwrap() > 0);
    let order = " ORDER BY m, sym";
    let check = |e: &crate::sql::SqlEngine, when: &str| {
        let want = rows(e, &format!("SELECT * FROM ({q}) x{order}"));
        let got = rows(e, &format!("SELECT * FROM per_min{order}"));
        assert!(want.len() > 20, "{when}");
        assert_eq!(got, want, "{when}");
    };
    check(&e, "created during writes");
    rows(&e, &batch(400, 1200));
    e.execute_script(&format!("BEGIN; {}; {}; COMMIT", batch(50, 0), batch(50, 3000)), Role::Writer).unwrap();
    check(&e, "after inserts and a transaction");
    assert!(e.execute("DROP TABLE trades", Role::Admin).is_err());
    assert!(e.execute("DROP TABLE per_min__mv", Role::Admin).is_err());
    assert!(e.execute(&format!("CREATE MATERIALIZED VIEW per_min AS {q}"), Role::Admin).is_err());
    assert!(e.execute("CREATE MATERIALIZED VIEW bad AS SELECT sym, COUNT(DISTINCT size) FROM trades GROUP BY sym", Role::Admin).is_err());
    // restart: the view attaches again and keeps up
    let before = rows(&e, &format!("SELECT * FROM per_min{order}"));
    drop(e);
    tables.map.write().unwrap().clear();
    super::txn::forget(&root);
    std::thread::sleep(std::time::Duration::from_millis(200));
    let e = open_all(&tables);
    for n in ["trades", "per_min__mv"] {
        super::http::install(&tables, &e, GTable::open(n, &root.join(n), None, None, true).unwrap()).unwrap();
    }
    assert_eq!(e.renew_views().unwrap(), 1);
    assert_eq!(rows(&e, &format!("SELECT * FROM per_min{order}")), before);
    rows(&e, &batch(200, 50));
    check(&e, "after a restart");
    rows(&e, "DROP MATERIALIZED VIEW per_min");
    assert!(!root.join("per_min__mv").exists() || !root.join("per_min__mv").join("table.spec").exists());
    rows(&e, &batch(10, 0));
    rows(&e, "DROP TABLE trades");
    drop(e);
    tables.map.write().unwrap().clear();
    let _ = std::fs::remove_dir_all(&root);
}

/// An unsorted file is sorted in pieces, some kept in memory and some written out: every row comes
/// back once, in order, and no batch holds a whole block's texts.
#[test]
fn wide_rows_sort_in_runs_of_bounded_memory() {
    let dir = tmpdir("wide_runs");
    let t = GTable::open("t", &dir, Some(spec()), Some(schema()), false).unwrap();
    let n = 60_000i64;
    for k in 0..6 {
        let r = k * 10_000..(k + 1) * 10_000;
        t.commit(RecordBatch::try_new(schema(), vec![
            Arc::new(TimestampNanosecondArray::from_iter_values(r.clone().map(|i| i ^ 1))),
            Arc::new(StringArray::from_iter_values(r.clone().map(|i| format!("S{}", i * 7919 % 13)))),
            Arc::new(Float64Array::from_iter_values(r.clone().map(|i| i as f64))),
            Arc::new(Int64Array::from_iter_values(r.clone())),
            Arc::new(StringArray::from_iter_values(r.map(|i| format!("{i:0>200}")))),
        ]).unwrap()).unwrap();
    }
    t.fold(1).unwrap();
    let part = t.state.read().unwrap().parts[0].clone();
    assert!(!part.sorted);
    let (rt, ctx) = super::io();
    let out = dir.join("parts").join("tmp-runs-test");
    let (cap, mut keep) = (2 << 20, 5 << 20);
    let runs = rt.block_on(super::sorted_runs(ctx, &part.files[0], &t.schema, "ts", &["sym".into(), "ts".into()], cap, &mut keep, &out)).unwrap();
    assert!(!runs.mem.is_empty() && runs.files.len() > 1, "{} in memory, {} files", runs.mem.len(), runs.files.len());
    assert!(runs.mem.iter().flatten().all(|b| b.get_array_memory_size() < 4 << 20));
    let _ = std::fs::remove_dir_all(&out);
    drop(runs);
    assert!(t.resort_with(Duration::ZERO).unwrap());
    assert_parts_sorted(&t);
    assert_eq!(index_differs_from_files(&t, true), None);
    let c = ctx_with(&t, &[]);
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let b = rt.block_on(async { c.sql("SELECT COUNT(*), SUM(size), COUNT(DISTINCT note) FROM t").await.unwrap().collect().await.unwrap() });
    let v = |i: usize| b[0].column(i).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    assert_eq!((v(0), v(1), v(2)), (n, n * (n - 1) / 2, n));
    assert!(!std::fs::read_dir(dir.join("parts")).unwrap().flatten().any(|f| f.file_name().to_string_lossy().starts_with("tmp-")));
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// ALTER TABLE ADD COLUMN: rows there are read NULL (in memory, in the log, in parts of every
/// kind of column), new ones their values; filters, totals, groups, merges, a reopen, an insert
/// waiting for the change; and what it refuses.
#[test]
fn added_columns_are_null_before_and_kept_after() {
    use crate::catalog::Role;
    let root = tmpdir("alter");
    std::fs::create_dir_all(&root).unwrap();
    let tables = Arc::new(Tables { data_dir: Some(root.clone()), durable: true, ..Default::default() });
    let engine = |tables: &Arc<Tables>| {
        let e = crate::sql::SqlEngine::new(Some(256)).unwrap();
        e.set_catalog(Arc::new(super::http::SqlCatalog { tables: tables.clone() }));
        e
    };
    let rows = |e: &crate::sql::SqlEngine, sql: &str| -> Vec<String> {
        let out = e.execute(sql, Role::Admin).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        let mut v = Vec::new();
        for b in &out.batches {
            let f: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap()).collect();
            for i in 0..b.num_rows() {
                v.push(f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|"));
            }
        }
        v
    };
    let e = engine(&tables);
    rows(&e, "CREATE TABLE a (ts TIMESTAMP, k VARCHAR, v INT) WITH (time = 'ts', value = 'v', group = 'k')");
    let put = |e: &crate::sql::SqlEngine, from: i32, cols: &str, more: &str| {
        let vals: Vec<String> = (from..from + 100).map(|i| format!("(TIMESTAMP '2026-01-01' + INTERVAL '{i} seconds', 'k{}', {i}{more})", i % 3)).collect();
        rows(e, &format!("INSERT INTO a (ts, k, v{cols}) VALUES {}", vals.join(", ")));
    };
    put(&e, 0, "", "");
    let fold = || {
        let t = tables.get("a").unwrap();
        while t.fold(1).unwrap() > 0 {}
    };
    fold();
    put(&e, 100, "", ""); // in memory and in the log only
    rows(&e, "ALTER TABLE a ADD COLUMN n BIGINT, ADD COLUMN s VARCHAR");
    rows(&e, "ALTER TABLE a ADD COLUMN IF NOT EXISTS n INT");
    rows(&e, "ALTER TABLE a ADD d DECIMAL(12,2), ADD f DOUBLE, ADD b BOOLEAN, ADD at DATE");
    let check = |e: &crate::sql::SqlEngine, when: &str| {
        assert_eq!(rows(e, "SELECT COUNT(*), COUNT(n), COUNT(s), COUNT(d), COUNT(f), COUNT(b), COUNT(at), SUM(n), MAX(s), SUM(d), AVG(f) FROM a"), vec!["300|100|100|100|100|100|100|500|x|125.00|0.5"], "{when}");
        assert_eq!(rows(e, "SELECT COUNT(*), MIN(v), MAX(v) FROM a WHERE n IS NULL"), vec!["200|0|199"], "{when}");
        assert_eq!(rows(e, "SELECT COUNT(*) FROM a WHERE s LIKE 'x%' AND n = 5 AND d > 1 AND b"), vec!["100"], "{when}");
        assert_eq!(rows(e, "SELECT s, COUNT(*), SUM(v) FROM a GROUP BY s ORDER BY s NULLS FIRST"), vec!["|200|19900", "x|100|24950"], "{when}");
        assert_eq!(rows(e, "SELECT v, n, s, d, f, b, at FROM a WHERE v IN (7, 150, 250) ORDER BY v"), vec!["7||||||", "150||||||", "250|5|x|1.25|0.5|true|2026-02-03"], "{when}");
        assert_eq!(rows(e, "SELECT k, SUM(v) FROM a WHERE k = 'k1' GROUP BY k"), vec!["k1|14950"], "{when}");
    };
    put(&e, 200, ", n, s, d, f, b, at", ", 5, 'x', 1.25, 0.5, true, DATE '2026-02-03'");
    check(&e, "in memory");
    fold();
    check(&e, "folded");
    let t = tables.get("a").unwrap();
    t.merge_with(std::time::Duration::ZERO).unwrap();
    drop(t);
    check(&e, "merged");
    // refused, the table unchanged
    for (sql, why) in [
        ("ALTER TABLE a ADD COLUMN v INT", "has a column"),
        ("ALTER TABLE a ADD COLUMN z INT NOT NULL", "not supported"),
        ("ALTER TABLE a ADD COLUMN z INT DEFAULT 5", "not supported"),
        ("ALTER TABLE a DROP COLUMN n", "only ADD COLUMN"),
        ("ALTER TABLE nope ADD COLUMN z INT", "no durable table"),
    ] {
        let err = format!("{:?}", e.execute(sql, Role::Admin).err().unwrap_or_else(|| panic!("{sql} passed")));
        assert!(err.contains(why), "{sql}: {err}");
    }
    assert!(e.execute("ALTER TABLE a ADD COLUMN z INT", Role::Writer).is_err());
    check(&e, "after refusals");
    drop(e);
    tables.map.write().unwrap().clear();
    std::thread::sleep(std::time::Duration::from_millis(200));
    let e = engine(&tables);
    super::http::install(&tables, &e, GTable::open("a", &root.join("a"), None, None, true).unwrap()).unwrap();
    check(&e, "reopened");
    // inserts and queries running through changes: none fails, no row is lost
    std::thread::scope(|s| {
        let w = s.spawn(|| (0..40).for_each(|i| put(&e, 1000 + i * 100, "", "")));
        let r = s.spawn(|| (0..60).for_each(|_| assert_eq!(rows(&e, "SELECT COUNT(*) FROM a WHERE v < 300"), vec!["300"])));
        for i in 0..5 {
            rows(&e, &format!("ALTER TABLE a ADD COLUMN w{i} INT"));
        }
        w.join().unwrap();
        r.join().unwrap();
    });
    assert_eq!(rows(&e, "SELECT COUNT(*), COUNT(w4), COUNT(n) FROM a"), vec!["4300|0|100"]);
    drop(e);
    tables.map.write().unwrap().clear();
}
