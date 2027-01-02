use super::*;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("spdb_rows_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn col(name: &str, ty: Type) -> Column {
    Column { name: name.into(), ty, not_null: false, default: None, always: false, most: 0, comment: None }
}

/// id (primary key), email (unique), balance, with an index on balance.
fn accounts(name: &str) -> Meta {
    let ix = |n: &str, c: usize, unique, primary| Index { name: format!("{name}_{n}"), columns: vec![c], unique, primary, only: None, fns: vec![] };
    Meta { number: 0, name: name.into(), columns: vec![col("id", Type::Int(8)), col("email", Type::Text), col("balance", Type::Int(8))], indexes: vec![ix("pkey", 0, true, true), ix("email_key", 1, true, false), ix("balance_idx", 2, false, false)], checks: vec![("positive".into(), "balance >= 0".into())], pointers: vec![], comment: None }
}

fn row(id: i64, email: Option<&str>, balance: i64) -> Row {
    vec![Value::Int(id), email.map_or(Value::Null, |e| Value::Text(e.into())), Value::Int(balance)].into()
}

fn all(s: &Arc<Store>, t: &Table) -> BTreeMap<i64, Row> {
    let mut m = BTreeMap::new();
    s.view().scan(t, |_, r| {
        let Value::Int(id) = r[0] else { panic!() };
        assert!(m.insert(id, r.clone()).is_none(), "id {id} twice");
        true
    });
    m
}

/// Every index holds exactly the keys of the versions kept.
fn check_indexes(t: &Table) {
    let d = t.data.read().unwrap();
    for (ix, keys) in d.meta.indexes.iter().zip(&d.keys) {
        let want: BTreeSet<(Key, u64)> = d.rows.iter().flat_map(|(id, c)| c.iter().filter_map(|v| v.row.as_ref()).map(|r| (key_of(ix, r), *id))).collect();
        assert!(*keys == want, "index {}", ix.name);
    }
}

#[test]
fn values_survive_being_written() {
    let r: Row = vec![Value::Null, Value::Bool(true), Value::Int(i64::MIN), Value::Int(i64::MAX), Value::Float(-0.0), Value::Float(f64::NAN), Value::Dec(-12345678901234567890123456789), Value::Date(-1), Value::Time(1), Value::Text("a\0é".into()), Value::Bytes(vec![0, 255].into())].into();
    let mut b = Vec::new();
    put_row(&mut b, &r);
    assert_eq!(Reader { b: &b }.row().unwrap(), r);
    for n in 0..b.len() {
        assert!(Reader { b: &b[..n] }.row().is_err(), "cut at {n}");
    }
}

#[test]
fn keys_are_enforced() {
    let d = dir("keys");
    let s = Store::open(&d).unwrap();
    let t = s.create(accounts("a")).unwrap();
    let mut x = s.begin();
    x.insert(&t, row(1, Some("a"), 5)).unwrap();
    x.insert(&t, row(2, None, 5)).unwrap();
    x.insert(&t, row(3, None, 5)).unwrap(); // NULLs do not clash
    x.commit().unwrap();
    let with = |r: Row| {
        let mut x = s.begin();
        x.insert(&t, r)?;
        x.commit()
    };
    let e = with(row(1, None, 0)).unwrap_err();
    assert_eq!((e.sqlstate(), e.to_string().as_str()), ("23505", "duplicate key value violates unique constraint \"a_pkey\": (id)=(1) already exists"));
    assert_eq!(with(row(4, Some("a"), 0)).unwrap_err().sqlstate(), "23505");
    assert_eq!(with(vec![Value::Null, Value::Null, Value::Null].into()).unwrap_err().sqlstate(), "23502");
    // twice in one transaction
    let mut x = s.begin();
    x.insert(&t, row(9, None, 0)).unwrap();
    x.insert(&t, row(9, None, 0)).unwrap();
    assert_eq!(x.commit().unwrap_err().sqlstate(), "23505");
    // two rows swap their keys in one transaction; a key given up is free again
    let id = |k: i64| s.view().lookup(&t, 0, &[Value::Int(k)])[0].0;
    let (one, two) = (id(1), id(2));
    let mut x = s.begin();
    assert!(x.update(&t, one, row(2, None, 5)).unwrap() && x.update(&t, two, row(1, Some("b"), 5)).unwrap());
    x.commit().unwrap();
    with(row(5, Some("a"), 0)).unwrap();
    assert_eq!(id(1), two);
    assert_eq!(all(&s, &t).len(), 4);
    check_indexes(&t);
    // a unique index over rows that already clash is refused, and leaves nothing behind
    assert_eq!(s.create_index("a", Index { name: "u".into(), columns: vec![2], unique: true, primary: false, only: None, fns: vec![] }).unwrap_err().sqlstate(), "23505");
    assert_eq!(t.meta().indexes.len(), 3);
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn readers_keep_their_moment() {
    let d = dir("moment");
    let s = Store::open(&d).unwrap();
    let t = s.create(accounts("a")).unwrap();
    let mut x = s.begin();
    let id = x.insert(&t, row(1, Some("a"), 1)).unwrap();
    assert!(all(&s, &t).is_empty(), "seen before its commit");
    assert_eq!(x.lookup(&t, 0, &[Value::Int(1)]).len(), 1, "its own row");
    x.commit().unwrap();
    let old = s.view();
    let (mut a, mut b) = (s.begin(), s.begin());
    a.update(&t, id, row(1, Some("b"), 2)).unwrap();
    b.delete(&t, id);
    a.commit().unwrap();
    assert_eq!(b.commit().unwrap_err(), RowError::Conflict);
    let mut x = s.begin();
    assert!(x.delete(&t, id) && !x.delete(&t, id));
    x.commit().unwrap();
    assert_eq!(old.get(&t, id).unwrap(), row(1, Some("a"), 1));
    assert_eq!(old.lookup(&t, 1, &[Value::Text("a".into())]).len(), 1);
    assert!(old.lookup(&t, 1, &[Value::Text("b".into())]).is_empty());
    assert!(all(&s, &t).is_empty());
    // with the last old reader gone, the next commit clears the row away
    drop(old);
    let mut x = s.begin();
    x.insert(&t, row(2, None, 0)).unwrap();
    x.commit().unwrap();
    assert_eq!(t.data.read().unwrap().rows.len(), 1);
    check_indexes(&t);
    let _ = std::fs::remove_dir_all(&d);
}

/// Random transactions over two tables against a plain map, with checkpoints and restarts.
#[test]
fn same_as_a_model_through_restarts() {
    let d = dir("model");
    let mut s = Store::open(&d).unwrap();
    s.create(accounts("a")).unwrap();
    s.create(accounts("b")).unwrap();
    let mut model: [BTreeMap<i64, Row>; 2] = Default::default();
    let mut seed = 7u64;
    let mut rnd = |n: u64| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 33) % n
    };
    for step in 0..1500 {
        let ts = [s.table("a").unwrap(), s.table("b").unwrap()];
        let mut x = s.begin();
        let mut next = model.clone();
        let mut ok = true;
        for _ in 0..1 + rnd(6) {
            let n = rnd(2) as usize;
            let (t, m, id) = (&ts[n], &mut next[n], rnd(60) as i64);
            let email = format!("e{}", rnd(80));
            let new = row(id, (rnd(3) > 0).then_some(&email), rnd(5) as i64);
            let at = x.lookup(t, 0, &[Value::Int(id)]).first().map(|r| r.0);
            assert_eq!(at.is_some(), m.contains_key(&id));
            match (at, rnd(3)) {
                (Some(at), 0) => {
                    assert!(x.delete(t, at));
                    m.remove(&id);
                }
                (Some(at), _) => {
                    assert!(x.update(t, at, new.clone()).unwrap());
                    m.insert(id, new);
                }
                (None, _) => {
                    x.insert(t, new.clone()).unwrap();
                    m.insert(id, new);
                }
            }
        }
        for m in &next {
            let e: Vec<_> = m.values().filter(|r| !r[1].is_null()).map(|r| r[1].clone()).collect();
            ok &= e.iter().collect::<BTreeSet<_>>().len() == e.len();
        }
        if rnd(8) == 0 {
            drop(x); // rolled back
        } else {
            let r = x.commit();
            assert_eq!(r.is_ok(), ok, "step {step}: {r:?}");
            if ok {
                model = next;
            }
        }
        match rnd(60) {
            0 => s.checkpoint().unwrap(),
            1 => {
                drop(ts);
                drop(s);
                s = Store::open(&d).unwrap();
            }
            _ => {}
        }
        if step % 25 == 0 {
            for (n, m) in ["a", "b"].iter().zip(&model) {
                let t = s.table(n).unwrap();
                assert_eq!(all(&s, &t), *m, "step {step}");
                check_indexes(&t);
                assert_eq!(t.data.read().unwrap().meta.checks.len(), 1);
            }
        }
    }
    let _ = std::fs::remove_dir_all(&d);
}

/// Eight writers add to the same few balances, starting over on a conflict; checkpoints and
/// readers run at the same time. No addition is lost, and every reader sees whole transfers.
#[test]
fn no_update_is_lost() {
    let d = dir("lost");
    let s = Store::open(&d).unwrap();
    let t = s.create(accounts("a")).unwrap();
    let mut x = s.begin();
    let ids: Vec<u64> = (0..4).map(|i| x.insert(&t, row(i, None, 1000)).unwrap()).collect();
    x.commit().unwrap();
    let done = AtomicBool::new(false);
    let sum = |sn: &View| {
        let mut n = 0;
        sn.scan(&t, |_, r| {
            let Value::Int(b) = r[2] else { panic!() };
            n += b;
            true
        });
        n
    };
    std::thread::scope(|sc| {
        let ws: Vec<_> = (0..8usize)
            .map(|w| {
                let (s, t, ids) = (&s, &t, &ids);
                sc.spawn(move || {
                    for i in 0..100usize {
                        let (a, b) = ((w + i) % 4, (w + i * 3 + 1) % 4);
                        if a == b {
                            continue;
                        }
                        loop {
                            let mut x = s.begin();
                            for (k, by) in [(a, -1i64), (b, 1)] {
                                let r = x.get(t, ids[k]).unwrap();
                                let Value::Int(n) = r[2] else { panic!() };
                                x.update(t, ids[k], row(k as i64, None, n + by)).unwrap();
                            }
                            match x.commit() {
                                Ok(()) => break,
                                Err(RowError::Conflict) => std::thread::yield_now(),
                                Err(e) => panic!("{e}"),
                            }
                        }
                    }
                })
            })
            .collect();
        sc.spawn(|| {
            while !done.load(Ordering::SeqCst) {
                assert_eq!(sum(&s.view()), 4000);
            }
        });
        sc.spawn(|| {
            while !done.load(Ordering::SeqCst) {
                s.checkpoint().unwrap();
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        let r: Vec<_> = ws.into_iter().map(|w| w.join()).collect();
        done.store(true, Ordering::SeqCst);
        assert!(r.iter().all(|r| r.is_ok()));
    });
    let mut want = [1000i64; 4];
    for w in 0..8 {
        for i in 0..100 {
            let (a, b) = ((w + i) % 4, (w + i * 3 + 1) % 4);
            if a != b {
                want[a] -= 1;
                want[b] += 1;
            }
        }
    }
    let got = |s: &Arc<Store>, t: &Table| all(s, t).values().map(|r| if let Value::Int(b) = r[2] { b } else { panic!() }).collect::<Vec<_>>();
    assert_eq!(got(&s, &t), want);
    check_indexes(&t);
    drop((s, t));
    let s = Store::open(&d).unwrap();
    assert_eq!(got(&s, &s.table("a").unwrap()), want);
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn tables_and_indexes_survive_and_damage_is_reported() {
    let d = dir("ddl");
    let s = Store::open(&d).unwrap();
    let t = s.create(accounts("a")).unwrap();
    s.create(accounts("gone")).unwrap();
    assert!(s.create(accounts("a")).is_err());
    let mut x = s.begin();
    for i in 0..10_000 {
        x.insert(&t, row(i, None, i % 7)).unwrap();
    }
    x.commit().unwrap();
    s.checkpoint().unwrap();
    s.create_index("a", Index { name: "both".into(), columns: vec![2, 0], unique: true, primary: false, only: None, fns: vec![] }).unwrap();
    s.drop_table("gone").unwrap();
    let mut late = s.begin();
    late.insert(&t, row(-1, None, 0)).unwrap();
    s.drop_table("a").unwrap();
    assert!(late.commit().is_err(), "commit into a dropped table");
    let t = s.create(accounts("a")).unwrap();
    s.create_index("a", Index { name: "both".into(), columns: vec![2, 0], unique: true, primary: false, only: None, fns: vec![] }).unwrap();
    let t = s.table("a").unwrap(); // (a new form is a new table)
    let mut x = s.begin();
    (0..100).for_each(|i| {
        x.insert(&t, row(i, None, i % 7)).unwrap();
    });
    x.commit().unwrap();
    let meta = t.meta();
    drop((t, s));
    let s = Store::open(&d).unwrap();
    assert_eq!(s.names(), ["a"]);
    let t = s.table("a").unwrap();
    assert_eq!((t.meta(), all(&s, &t).len()), (meta, 100));
    let of3: Vec<i64> = s.view().lookup(&t, 3, &[Value::Int(3)]).iter().map(|r| if let Value::Int(i) = r.1[0] { i } else { 0 }).collect();
    assert_eq!(of3, (0..100).filter(|i| i % 7 == 3).collect::<Vec<_>>(), "in key order");
    s.checkpoint().unwrap();
    drop((t, s));
    let cp = checkpoints(&d).unwrap();
    assert_eq!(cp.len(), 1, "older checkpoints are removed");
    let mut b = std::fs::read(&cp[0].1).unwrap();
    let mid = b.len() / 2;
    b[mid] ^= 1;
    std::fs::write(&cp[0].1, b).unwrap();
    assert!(Store::open(&d).err().unwrap().contains("damaged"));
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn expression_index_enforces_unique_and_persists() {
    let d = dir("expr_ix");
    {
        let s = Store::open(&d).unwrap();
        let _t = s.create(Meta {
            number: 0,
            name: "users".into(),
            columns: vec![col("id", Type::Int(8)), col("email", Type::Text)],
            indexes: vec![Index { name: "users_pk".into(), columns: vec![0], unique: true, primary: true, only: None, fns: vec![] }],
            checks: vec![],
            pointers: vec![],
            comment: None,
        }).unwrap();
        s.create_index("users", Index {
            name: "users_lower_email".into(),
            columns: vec![1],
            unique: true,
            primary: false,
            only: None,
            fns: vec![IndexFn::Lower],
        }).unwrap();
        let t = s.table("users").unwrap();
        let mut x = s.begin();
        x.insert(&t, vec![Value::Int(1), Value::Text("Alice@Example.com".into())].into()).unwrap();
        x.commit().unwrap();

        let mut x2 = s.begin();
        x2.insert(&t, vec![Value::Int(2), Value::Text("alice@example.com".into())].into()).unwrap();
        let err = x2.commit().unwrap_err();
        assert_eq!(err.sqlstate(), "23505", "case-insensitive duplicate must fail: {err}");

        let mut x3 = s.begin();
        x3.insert(&t, vec![Value::Int(2), Value::Text("bob@example.com".into())].into()).unwrap();
        x3.commit().unwrap();
        s.checkpoint().unwrap();
    }
    let s = Store::open(&d).unwrap();
    let t = s.table("users").unwrap();
    let meta = t.meta();
    let ix = meta.indexes.iter().find(|i| i.name == "users_lower_email").expect("index persisted");
    assert_eq!(ix.fns, vec![IndexFn::Lower]);
    let mut x = s.begin();
    x.insert(&t, vec![Value::Int(3), Value::Text("BOB@EXAMPLE.COM".into())].into()).unwrap();
    let err = x.commit().unwrap_err();
    assert_eq!(err.sqlstate(), "23505");
    drop((t, s));
    let _ = std::fs::remove_dir_all(&d);
}
