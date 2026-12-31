//! Basic operations on real columns held in memory. Every line prints its answer for checking.
use crate::kit::*;
use memchr::memmem;
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};

const Q: Split = Split::Queue(1 << 16);

fn load<T: Copy + Default>(dir: &Path, name: &str) -> Vec<T> {
    use std::io::Read;
    let mut f = std::fs::File::open(dir.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    let n = f.metadata().unwrap().len() as usize / size_of::<T>();
    let mut v = vec![T::default(); n];
    // plain integers only: every bit pattern is a value
    f.read_exact(unsafe { std::slice::from_raw_parts_mut(v.as_mut_ptr() as *mut u8, n * size_of::<T>()) }).unwrap();
    v
}

fn show(name: &str, cpus: usize, mut f: impl FnMut(usize) -> String) {
    let mut cells = vec![];
    let mut ans = String::new();
    for t in [1, 4, cpus] {
        let (lo, hi, a) = best(if t == cpus { 5 } else { 2 }, || f(t));
        assert!(ans.is_empty() || ans == a, "{name}: {ans} / {a}");
        ans = a;
        cells.push(if t == cpus { format!("{lo:8.1} (worst {hi:.1})") } else { format!("{lo:8.1}") });
    }
    println!("{name:44} {} | {}", cells.join(" "), ans.chars().take(90).collect::<String>());
}

fn blocks(v: impl Fn(usize) -> i64 + Sync, n: usize, size: usize, cpus: usize) -> Vec<Block> {
    let mut b: Vec<(usize, Block)> = par(cpus, n, Split::Queue(size), |_, next| { let mut o = vec![]; while let Some(r) = next() { o.push((r.start, encode(&r.map(&v).collect::<Vec<_>>()))) } o }).into_iter().flatten().collect();
    b.sort_by_key(|x| x.0);
    b.into_iter().map(|x| x.1).collect()
}

/// Rows holding `pat`, searching the joined text and mapping hits back to rows.
fn like(txt: &[u8], off: &[u64], r: std::ops::Range<usize>, pat: &memmem::Finder, mut hit: impl FnMut(usize)) {
    let (mut at, end, mut row, len) = (off[r.start] as usize, off[r.end] as usize, r.start, pat.needle().len());
    while let Some(p) = pat.find(&txt[at..end]) {
        let p = at + p;
        let mut step = 1; // gallop to the row that holds byte p
        while row + step <= r.end && off[(row + step).min(r.end)] as usize <= p { row += step; step *= 2 }
        while step > 0 { if row + step <= r.end && off[row + step] as usize <= p { row += step } step /= 2 }
        while row + 1 < r.end && off[row + 1] as usize <= p { row += 1 }
        if p + len <= off[row + 1] as usize { hit(row); at = off[row + 1] as usize } else { at = p + 1 }
    }
}

pub fn run(dir: &Path) {
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    println!("{:44} {:>8} {:>8} {:>8}   ms by number of threads", "operation", 1, 4, cpus);
    {
        let v: Vec<i16> = load(dir, "width.i2");
        show("sum 2-byte column, plain", cpus, |t| par(t, v.len(), Q, |_, n| { let mut s = 0; while let Some(r) = n() { s += sum_i16(&v[r]) } s }).iter().sum::<i64>().to_string());
        for size in [1 << 16, 1 << 18] {
            let b = blocks(|i| v[i] as i64, v.len(), size, cpus);
            show(&format!("sum 2-byte column, {}K blocks {:.0} MB", size >> 10, b.iter().map(|b| b.bytes()).sum::<usize>() as f64 / 1e6), cpus, |t| par(t, b.len(), Split::Queue(1), |_, n| { let mut s = 0; while let Some(r) = n() { s += b[r].iter().map(|b| b.sum()).sum::<i128>() } s }).iter().sum::<i128>().to_string());
        }
        let v: Vec<i16> = load(dir, "adv.i2");
        show("count where 2-byte column <> 0, plain", cpus, |t| par(t, v.len(), Q, |_, n| { let mut s = 0; while let Some(r) = n() { s += count_ne_i16(&v[r], 0) } s }).iter().sum::<u64>().to_string());
        let b = blocks(|i| v[i] as i64, v.len(), 1 << 16, cpus);
        show("count where 2-byte column <> 0, blocks", cpus, |t| par(t, b.len(), Split::Queue(1), |_, n| { let mut s = 0; while let Some(r) = n() { s += b[r].iter().map(|b| b.n as u64 - b.count_eq(0)).sum::<u64>() } s }).iter().sum::<u64>().to_string());
    }
    {
        let v: Vec<i32> = load(dir, "region.i4");
        for runs in [false, true] {
            show(&format!("group by few numbers, top 10{}", if runs { ", runs" } else { "" }), cpus, |t| {
                let parts = par(t, v.len(), Q, |_, n| {
                    let mut tab = Table::<u32>::new(1 << 15, 0);
                    while let Some(r) = n() {
                        if runs {
                            let (mut k, mut c) = (v[r.start], 0);
                            for &x in &v[r] { if x == k { c += 1 } else { tab.add(k as u32, c); k = x; c = 1 } }
                            tab.add(k as u32, c);
                        } else { v[r].iter().for_each(|&x| tab.add(x as u32, 1)) }
                    }
                    tab
                });
                let mut all = Table::<u32>::new(1 << 15, 0);
                parts.iter().flat_map(|p| &p.slots).filter(|r| r.c > 0).for_each(|r| all.add(r.k, r.c));
                let mut c: Vec<u32> = all.slots.iter().map(|r| r.c).collect();
                c.sort_unstable_by(|a, b| b.cmp(a));
                format!("{} groups {:?}", all.used, &c[..4])
            });
        }
    }
    let user: Vec<i64> = load(dir, "user.i8");
    let n = user.len();
    show("average of 8-byte column, plain", cpus, |t| (par(t, n, Q, |_, nx| { let mut s = 0; while let Some(r) = nx() { s += sum_i64(&user[r]) } s }).iter().sum::<i128>() as f64 / n as f64).to_string());
    {
        let b = blocks(|i| user[i], n, 1 << 16, cpus);
        let k = user[n / 3];
        println!("  looking up {k}");
        show("find one value in 8-byte column, plain", cpus, |t| par(t, n, Q, |_, nx| { let mut s = 0; while let Some(r) = nx() { s += count_eq_i64(&user[r], k) } s }).iter().sum::<u64>().to_string());
        show("find one value, blocks with min/max", cpus, |t| par(t, b.len(), Split::Queue(1), |_, nx| { let mut s = 0; while let Some(r) = nx() { s += b[r].iter().map(|b| b.count_eq(k)).sum::<u64>() } s }).iter().sum::<u64>().to_string());
    }
    for runs in [false, true] {
        let mut b = Bufs::<u64>::new();
        show(&format!("group by many numbers, top 10{}", if runs { ", runs" } else { "" }), cpus, |t| {
            if b.len() != t { b = bufs(t, 9) }
            let (g, top) = group_top(t, n, 9, runs, &mut b, |i| Some(user[i] as u64));
            format!("{g} groups {:?}", top.iter().take(4).map(|x| x.0).collect::<Vec<_>>())
        });
    }
    let phrase: Vec<u32> = load(dir, "phrase_code.i4");
    {
        let mut b = Bufs::<Pair>::new();
        show("group by number + text code, top 10, runs", cpus, |t| {
            if b.len() != t { b = bufs(t, 9) }
            let (g, top) = group_top(t, n, 9, true, &mut b, |i| Some(Pair(user[i] as u64, phrase[i])));
            format!("{g} groups {:?}", top.iter().take(4).map(|x| x.0).collect::<Vec<_>>())
        });
    }
    drop(user);
    let dense = |t: usize, v: &[u32], groups: usize, skip: Option<u32>| {
        // codes are 0..groups, so a plain array of counters replaces the hash table
        let c: Vec<AtomicU32> = (0..groups).map(|_| AtomicU32::new(0)).collect();
        par(t, v.len(), Q, |_, nx| while let Some(r) = nx() {
            let (mut k, mut m) = (v[r.start], 0);
            for &x in &v[r] { if x == k { m += 1 } else { c[k as usize].fetch_add(m, Relaxed); k = x; m = 1 } }
            c[k as usize].fetch_add(m, Relaxed);
        });
        if let Some(s) = skip { c[s as usize].store(0, Relaxed) }
        let mut top: Vec<(u32, u32)> = par(t, groups, Q, |_, nx| {
            let mut h: Vec<(u32, u32)> = vec![];
            while let Some(r) = nx() {
                let low = if h.len() < 10 { 0 } else { h[9].0 };
                h.extend(r.map(|i| (c[i].load(Relaxed), i as u32)).filter(|x| x.0 > low));
                h.sort_unstable_by(|a, b| b.cmp(a));
                h.truncate(10);
            }
            h
        }).into_iter().flatten().collect();
        top.sort_unstable_by(|a, b| b.cmp(a));
        format!("{:?}", top.iter().take(4).map(|x| x.0).collect::<Vec<_>>())
    };
    let np = *phrase.iter().max().unwrap() as usize + 1;
    let (txt, off): (Vec<u8>, Vec<u64>) = (load(dir, "phrase.txt"), load(dir, "phrase.off"));
    let empty = (0..n).find(|&i| off[i] == off[i + 1]).map(|i| phrase[i]);
    show("group by text codes, 6M texts, filtered", cpus, |t| dense(t, &phrase, np, empty));
    show("count distinct text codes", cpus, |t| {
        let b: Vec<AtomicU64> = (0..np / 64 + 1).map(|_| AtomicU64::new(0)).collect();
        par(t, n, Q, |_, nx| while let Some(r) = nx() { for &x in &phrase[r] { let (w, m) = (&b[x as usize / 64], 1u64 << (x % 64)); if w.load(Relaxed) & m == 0 { w.fetch_or(m, Relaxed); } } });
        b.iter().map(|x| x.load(Relaxed).count_ones() as u64).sum::<u64>().to_string()
    });
    let pat = memmem::Finder::new("market");
    show("search short text, every row", cpus, |t| par(t, n, Q, |_, nx| { let mut s = 0u64; while let Some(r) = nx() { like(&txt, &off, r, &pat, |_| s += 1) } s }).iter().sum::<u64>().to_string());
    drop((txt, off, phrase));
    let url: Vec<u32> = load(dir, "url_code.i4");
    let (txt, off): (Vec<u8>, Vec<u64>) = (load(dir, "urldict.txt"), load(dir, "urldict.off"));
    let nu = off.len() - 1;
    show("group by text codes, 18M texts, top 10", cpus, |t| dense(t, &url, nu, None));
    show("search long text once per distinct value", cpus, |t| {
        let b: Vec<AtomicU64> = (0..nu / 64 + 1).map(|_| AtomicU64::new(0)).collect();
        par(t, nu, Split::Queue(1 << 14), |_, nx| while let Some(r) = nx() { like(&txt, &off, r, &pat, |i| { b[i / 64].fetch_or(1 << (i % 64), Relaxed); }) });
        par(t, n, Q, |_, nx| { let mut s = 0; while let Some(r) = nx() { s += url[r].iter().map(|&c| b[c as usize / 64].load(Relaxed) >> (c % 64) & 1).sum::<u64>() } s }).iter().sum::<u64>().to_string()
    });
    drop((txt, off, url));
    let time: Vec<i64> = load(dir, "time.i8");
    show("ten smallest of 8-byte column", cpus, |t| {
        let mut h: Vec<i64> = par(t, n, Q, |_, nx| {
            let mut h: Vec<i64> = vec![];
            while let Some(r) = nx() { for c in time[r].chunks(1024) {
                let low = if h.len() < 10 { i64::MAX } else { h[9] };
                if min_i64(c) < low { h.extend(c.iter().copied().filter(|&x| x < low)); h.sort_unstable(); h.truncate(10) }
            } }
            h
        }).into_iter().flatten().collect();
        h.sort_unstable();
        format!("{:?}", &h[..3])
    });
}
