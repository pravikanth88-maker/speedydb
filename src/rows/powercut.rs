//! Power cuts, simulated (tests only): see `storage::disk`.
//!
//! Transfers between accounts, new rows, rows of both kinds of table in one transaction, tables
//! made and dropped, checkpoints and folds run together while everything they do to the disk is
//! recorded. The directory is then made as a power cut could have left it at many moments, opened,
//! and checked: what was confirmed by then is there, and no transaction is there by half. Then the
//! recovery itself is cut, and checked again.
//!
//! `SPEEDYDB_POWERCUTS=n`: so many workloads, of 25 cuts each (default 40, so 1,000 cuts).

use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{Float64Array, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;

use crate::gtable::{GTable, Spec, txn};
use crate::rows::value::{Type, Value};
use crate::rows::{Column, Index, Meta, Store};
use crate::storage::disk::test::{Record, Rng};

fn table(name: &str) -> Meta {
    let col = |n: &str| Column { name: n.into(), ty: Type::Int(8), not_null: true, default: None, always: false, most: 0, comment: None };
    Meta { number: 0, name: name.into(), columns: vec![col("id"), col("n")], indexes: vec![Index { name: format!("{name}_pk"), columns: vec![0], unique: true, primary: true, only: None, fns: vec![] }], checks: vec![], pointers: vec![], comment: None }
}

fn batch(id: u64) -> RecordBatch {
    let s = Schema::new(vec![Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), false), Field::new("v", DataType::Float64, true), Field::new("k", DataType::Utf8, true)]);
    RecordBatch::try_new(Arc::new(s), vec![Arc::new(TimestampMicrosecondArray::from(vec![id as i64])), Arc::new(Float64Array::from(vec![id as f64])), Arc::new(StringArray::from(vec![format!("k{}", id % 3)]))]).unwrap()
}

fn columns(dir: &Path) -> Arc<GTable> {
    let new = !dir.join("table.spec").exists();
    let spec = Spec { time: "ts".into(), values: vec!["v".into()], groups: vec!["k".into()], ..Default::default() };
    GTable::open("cols", dir, new.then_some(spec), new.then(|| batch(0).schema()), true).unwrap()
}

/// What a commit promises, as a number: 1xx.. a new row, 2.. rows of both kinds, 3.. a column row.
const NEW: u64 = 1_000_000;
const BOTH: u64 = 2_000_000;
const COLS: u64 = 3_000_000;

fn work(dir: &Path, seed: u64) -> Record {
    let (s, c) = (Store::open(&dir.join("rows")).unwrap(), columns(&dir.join("cols")));
    let t = s.create(table("t")).unwrap();
    let a = s.create(table("acc")).unwrap();
    let mut x = s.begin();
    let acc: Vec<u64> = (0..4).map(|i| x.insert(&a, vec![Value::Int(i), Value::Int(100)].into()).unwrap()).collect();
    x.commit().unwrap();
    drop((s, c, t, a));
    // (what is there so far counts as safe)
    let rec = Record::new(dir);
    let (s, c) = (Store::open(&dir.join("rows")).unwrap(), columns(&dir.join("cols")));
    let (t, a) = (s.table("t").unwrap(), s.table("acc").unwrap());
    std::thread::scope(|th| {
        let (s, c, t, a, rec, acc) = (&s, &c, &t, &a, &rec, &acc);
        for w in 0..3u64 {
            th.spawn(move || {
                let mut r = Rng(seed * 10 + w);
                for i in 0..14u64 {
                    let id = w * 1000 + i;
                    match r.below(5) {
                        0 | 1 => {
                            let mut x = s.begin();
                            x.insert(t, vec![Value::Int(id as i64), Value::Int(0)].into()).unwrap();
                            x.commit().unwrap();
                            rec.told(NEW + id);
                        }
                        2 => {
                            let mut x = s.begin();
                            x.insert(t, vec![Value::Int((BOTH + id) as i64), Value::Int(1)].into()).unwrap();
                            txn::commit_both(vec![(c.clone(), batch(BOTH + id))], x).unwrap();
                            rec.told(BOTH + id);
                        }
                        3 => {
                            c.commit(batch(COLS + id)).unwrap();
                            rec.told(COLS + id);
                        }
                        _ => {
                            let (i, j) = (r.below(4), r.below(3));
                            let j = if j == i { 3 } else { j };
                            loop {
                                let mut x = s.begin();
                                let n = |x: &crate::rows::Txn, i: usize| match x.get(a, acc[i]).unwrap()[1] {
                                    Value::Int(n) => n,
                                    _ => unreachable!(),
                                };
                                let (ni, nj) = (n(&x, i), n(&x, j));
                                let ok = x.update(a, acc[i], vec![Value::Int(i as i64), Value::Int(ni - 7)].into()).is_ok() && x.update(a, acc[j], vec![Value::Int(j as i64), Value::Int(nj + 7)].into()).is_ok();
                                if ok && x.commit().is_ok() {
                                    break;
                                }
                                s.catch_up();
                            }
                        }
                    }
                }
            });
        }
        th.spawn(move || {
            let mut r = Rng(seed * 10 + 9);
            for i in 0..4 {
                std::thread::sleep(std::time::Duration::from_millis(r.below(6) as u64));
                match r.below(3) {
                    0 => drop(c.fold(1).unwrap()),
                    _ => s.checkpoint().unwrap(),
                }
                if i == 2 {
                    s.create(table("extra")).unwrap();
                }
            }
        });
    });
    rec
}

fn check(dir: &Path, told: &HashSet<u64>) {
    let (s, c) = (Store::open(&dir.join("rows")).unwrap(), columns(&dir.join("cols")));
    let mut sum = 0;
    let (mut ids, mut both) = (HashSet::new(), HashSet::new());
    let v = s.view();
    v.scan(&s.table("acc").unwrap(), |_, r| {
        if let Value::Int(n) = r[1] {
            sum += n;
        }
        true
    });
    assert_eq!(sum, 400, "half a transfer");
    v.scan(&s.table("t").unwrap(), |_, r| {
        if let Value::Int(n) = r[0] {
            if n as u64 >= BOTH { both.insert(n as u64) } else { ids.insert(NEW + n as u64) };
        }
        true
    });
    thread_local!(static SQL: crate::sql::SqlEngine = crate::sql::SqlEngine::new(Some(256)).unwrap());
    let list: Vec<u64> = SQL.with(|e| {
        e.register_provider("cols", Arc::new(crate::gtable::sql::GTableProvider { table: c.clone() })).unwrap();
        let o = e.execute("SELECT v FROM cols", crate::catalog::Role::Admin).unwrap();
        e.deregister("cols").unwrap();
        o.batches.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<Float64Array>().unwrap().values().iter().map(|v| *v as u64).collect::<Vec<_>>()).collect()
    });
    let rows: HashSet<u64> = list.iter().copied().collect();
    assert_eq!(list.len(), rows.len(), "a row is there twice");
    for t in told {
        let there = match t / 1_000_000 {
            1 => ids.contains(t),
            2 => both.contains(t),
            _ => rows.contains(t),
        };
        assert!(there, "{t} was confirmed, and is gone");
    }
    let cols: HashSet<u64> = rows.into_iter().filter(|r| r / 1_000_000 == 2).collect();
    assert_eq!(cols, both, "half a transaction over both kinds of table");
}

#[test]
fn power_cuts() {
    let many: u64 = std::env::var("SPEEDYDB_POWERCUTS").ok().and_then(|v| v.parse().ok()).unwrap_or(40);
    let base = std::env::temp_dir().join(format!("speedydb_powercut_{}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    let next = std::sync::atomic::AtomicU64::new(1);
    std::thread::scope(|th| {
        for _ in 0..4 {
            th.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if seed > many {
                        return;
                    }
                    let top = base.join(seed.to_string());
                    let dir = top.join("db");
                    fs::create_dir_all(&dir).unwrap();
                    let rec = work(&dir, seed);
                    let mut r = Rng(seed);
                    for k in 0..25 {
                        let at = r.below(rec.len() + 1);
                        let to = top.join(format!("c{k}"));
                        let told = rec.cut(at, &to, &mut r);
                        // the recovery is cut too, then it must work all the same
                        let again = Record::new(&to);
                        check(&to, &told);
                        let to2 = top.join(format!("d{k}"));
                        let told2 = again.cut(r.below(again.len() + 1), &to2, &mut r);
                        assert!(told2.is_empty());
                        check(&to2, &told);
                    }
                    drop(rec);
                    let _ = fs::remove_dir_all(&top);
                }
            });
        }
    });
    let _ = fs::remove_dir_all(&base);
}
