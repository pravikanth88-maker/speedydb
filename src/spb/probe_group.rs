// Phase 3, step 1: the fastest GROUP BY on integer keys this machine does, written by hand over
// SPB blocks (the pgrust method: learn the real limit first, then build the engine path).
// Measurement only (`--features probe`), never in a normal build.
//
//   speedydb probe-group <spb dir> --keys A,B [--sums C,D] [--nonempty TEXTCOL] [--parts 256]
//
// Answers SELECT keys, COUNT(*) AS c, SUM(..) ... [WHERE text <> ''] GROUP BY keys ORDER BY c
// DESC LIMIT 10, with timings by phase:
//   1. scan: threads take blocks in order (contiguous chunks); each decodes its key and sum
//      columns to i64, keeps the rows passing the filter, packs the keys into one u64 (or u128
//      when wider), collapses runs of equal keys, and writes (key, rows, sums) into one of P
//      partitions by the key's hash (one row-format buffer per partition, reserved ahead);
//   2. aggregate: partitions in parallel, each into an open-addressing table sized from its row
//      count (no regrowth), then its own top 10 by count (exact: a group outside its partition's
//      top 10 has 10 groups ahead of it);
//   3. the top 10 of the partitions' top 10s.

use super::file::PartFile;
use super::table::part_paths;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

trait Key: Copy + Eq + Default + Send + Sync + std::fmt::Debug + 'static {
    fn pack(cols: &[&[i64]], bits: &[u32], r: usize) -> Self;
    fn hash(self) -> u64;
    fn unpack(self, bits: &[u32]) -> Vec<i64>;
}

#[inline]
fn mix(x: u64) -> u64 {
    let x = x.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^ (x >> 29)
}

impl Key for u64 {
    #[inline]
    fn pack(cols: &[&[i64]], bits: &[u32], r: usize) -> u64 {
        let mut k = 0u64;
        for (c, &b) in cols.iter().zip(bits) {
            k = if b == 64 { c[r] as u64 } else { (k << b) | (c[r] as u64 & ((1u64 << b) - 1)) };
        }
        k
    }
    #[inline]
    fn hash(self) -> u64 {
        mix(self)
    }
    fn unpack(self, bits: &[u32]) -> Vec<i64> {
        let mut out = Vec::new();
        let mut k = self;
        for &b in bits.iter().rev() {
            let v = if b == 64 { k } else { k & ((1u64 << b) - 1) };
            out.push(if b == 64 { v as i64 } else { ((v << (64 - b)) as i64) >> (64 - b) });
            k = if b == 64 { 0 } else { k >> b };
        }
        out.reverse();
        out
    }
}

impl Key for u128 {
    #[inline]
    fn pack(cols: &[&[i64]], bits: &[u32], r: usize) -> u128 {
        let mut k = 0u128;
        for (c, &b) in cols.iter().zip(bits) {
            k = (k << b) | (c[r] as u64 as u128 & ((1u128 << b) - 1));
        }
        k
    }
    #[inline]
    fn hash(self) -> u64 {
        mix((self as u64) ^ mix((self >> 64) as u64))
    }
    fn unpack(self, bits: &[u32]) -> Vec<i64> {
        let mut out = Vec::new();
        let mut k = self;
        for &b in bits.iter().rev() {
            let v = (k & ((1u128 << b) - 1)) as u64;
            out.push(if b == 64 { v as i64 } else { ((v << (64 - b)) as i64) >> (64 - b) });
            k >>= b;
        }
        out.reverse();
        out
    }
}

/// One partition row or table slot: key, rows, sums (up to S).
#[derive(Clone, Copy)]
struct Row<K: Key, const S: usize> {
    k: K,
    n: u64,
    s: [i64; S],
}
impl<K: Key, const S: usize> Default for Row<K, S> {
    fn default() -> Self {
        Row { k: K::default(), n: 0, s: [0; S] }
    }
}

struct Args {
    dir: String,
    keys: Vec<String>,
    sums: Vec<String>,
    nonempty: Option<String>,
    parts: usize,
}

fn parse(args: &[String]) -> Result<Args, String> {
    let mut a = Args { dir: String::new(), keys: Vec::new(), sums: Vec::new(), nonempty: None, parts: 256 };
    let mut it = args.iter();
    while let Some(x) = it.next() {
        let mut val = || it.next().cloned().ok_or(format!("{x} needs a value"));
        match x.as_str() {
            "--keys" => a.keys = val()?.split(',').map(String::from).collect(),
            "--sums" => a.sums = val()?.split(',').filter(|s| !s.is_empty()).map(String::from).collect(),
            "--nonempty" => a.nonempty = Some(val()?),
            "--parts" => a.parts = val()?.parse().map_err(|e| format!("--parts: {e}"))?,
            _ if a.dir.is_empty() => a.dir = x.clone(),
            _ => return Err(format!("unknown argument {x}")),
        }
    }
    if a.dir.is_empty() || a.keys.is_empty() || !a.parts.is_power_of_two() {
        return Err("usage: probe-group <dir> --keys A,B [--sums C,D] [--nonempty TEXT] [--parts 256]".into());
    }
    Ok(a)
}

pub fn run(args: &[String]) -> Result<(), String> {
    let a = parse(args)?;
    let t0 = Instant::now();
    let files: Vec<PartFile> = part_paths(std::path::Path::new(&a.dir))?.iter().map(|p| PartFile::open(p)).collect::<Result<_, _>>()?;
    let schema = files[0].schema.clone();
    let col = |n: &str| schema.index_of(n).map_err(|_| format!("no column {n}"));
    let kc: Vec<usize> = a.keys.iter().map(|n| col(n)).collect::<Result<_, _>>()?;
    let sc: Vec<usize> = a.sums.iter().map(|n| col(n)).collect::<Result<_, _>>()?;
    let fc = a.nonempty.as_deref().map(col).transpose()?;
    let bits: Vec<u32> = kc
        .iter()
        .map(|&c| match schema.field(c).data_type() {
            datafusion::arrow::datatypes::DataType::Int8 | datafusion::arrow::datatypes::DataType::UInt8 => 8,
            datafusion::arrow::datatypes::DataType::Int16 | datafusion::arrow::datatypes::DataType::UInt16 => 16,
            datafusion::arrow::datatypes::DataType::Int32 | datafusion::arrow::datatypes::DataType::UInt32 | datafusion::arrow::datatypes::DataType::Date32 => 32,
            _ => 64,
        })
        .collect();
    let width: u32 = bits.iter().sum();
    // `text <> ''` as a code test when the column has codes: the code of '' from the first block
    // holding an empty row
    let fcode = match fc {
        Some(c) => match schema.index_of(&format!("{}#code", schema.field(c).name())) {
            Ok(cc) => {
                let mut found = None;
                let mut buf = Vec::new();
                'outer: for f in &files {
                    for b in 0..f.blocks() {
                        if let Some((e, _)) = f.empty(b, c)? {
                            if let Some(i) = e.iter().position(|&x| x) {
                                f.ints(b, cc, &mut buf)?;
                                found = Some((cc, buf[i]));
                                break 'outer;
                            }
                        }
                    }
                }
                found
            }
            Err(_) => None,
        },
        None => None,
    };
    eprintln!("filter by code: {fcode:?}");
    eprintln!("opened {} parts in {:.1} ms; key bits {bits:?}", files.len(), t0.elapsed().as_secs_f64() * 1e3);
    let units: Vec<(usize, usize)> = files.iter().enumerate().flat_map(|(f, p)| (0..p.blocks()).map(move |b| (f, b))).collect();
    for round in 0..3 {
        let r = match (width <= 64, sc.len()) {
            (true, 0) => go::<u64, 0>(&files, &units, &kc, &sc, fc, fcode, &bits, a.parts),
            (true, 1) => go::<u64, 1>(&files, &units, &kc, &sc, fc, fcode, &bits, a.parts),
            (true, _) => go::<u64, 2>(&files, &units, &kc, &sc, fc, fcode, &bits, a.parts),
            (false, 0) => go::<u128, 0>(&files, &units, &kc, &sc, fc, fcode, &bits, a.parts),
            (false, 1) => go::<u128, 1>(&files, &units, &kc, &sc, fc, fcode, &bits, a.parts),
            (false, _) => go::<u128, 2>(&files, &units, &kc, &sc, fc, fcode, &bits, a.parts),
        }?;
        println!("round {round}: {r}");
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn go<K: Key, const S: usize>(files: &[PartFile], units: &[(usize, usize)], kc: &[usize], sc: &[usize], fc: Option<usize>, fcode: Option<(usize, i64)>, bits: &[u32], parts: usize) -> Result<String, String> {
    assert!(sc.len() <= S.max(sc.len()) && (S == 0 || sc.len() <= S));
    let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
    let pbits = parts.trailing_zeros();
    let next = AtomicUsize::new(0);
    let total_rows: u64 = units.iter().map(|&(f, b)| files[f].block_rows[b] as u64).sum();
    let per_part = (total_rows as usize / threads / parts) + 1024;
    let t1 = Instant::now();
    // phase 1: scan and partition
    let outs: Vec<Result<(Vec<Vec<Row<K, S>>>, u64), String>> = std::thread::scope(|sc_| {
        let hs: Vec<_> = (0..threads)
            .map(|_| {
                sc_.spawn(|| -> Result<(Vec<Vec<Row<K, S>>>, u64), String> {
                    let mut out: Vec<Vec<Row<K, S>>> = (0..parts).map(|_| Vec::with_capacity(per_part)).collect();
                    let mut kbuf: Vec<Vec<i64>> = vec![Vec::new(); kc.len()];
                    let mut sbuf: Vec<Vec<i64>> = vec![Vec::new(); sc.len()];
                    let mut kept = 0u64;
                    let mut cbuf: Vec<i64> = Vec::new();
                    const CHUNK: usize = 8;
                    loop {
                        let start = next.fetch_add(CHUNK, Ordering::Relaxed);
                        if start >= units.len() {
                            break;
                        }
                        for &(f, b) in &units[start..(start + CHUNK).min(units.len())] {
                            let file = &files[f];
                            let rows = file.block_rows[b] as usize;
                            let keep: Option<Vec<bool>> = match (fc, fcode) {
                                (_, Some((cc, code))) => {
                                    file.ints(b, cc, &mut cbuf)?;
                                    Some(cbuf[..rows].iter().map(|&x| x != code).collect())
                                }
                                (Some(c), None) => match file.empty(b, c)? {
                                    Some((e, nulls)) => Some(e.iter().enumerate().map(|(i, &em)| !em && nulls.as_ref().is_none_or(|n| n.is_valid(i))).collect()),
                                    None => return Err("filter column is not text".into()),
                                },
                                (None, None) => None,
                            };
                            if keep.as_ref().is_some_and(|k| !k.iter().any(|&x| x)) {
                                continue;
                            }
                            for (i, &c) in kc.iter().enumerate() {
                                file.ints(b, c, &mut kbuf[i])?;
                            }
                            for (i, &c) in sc.iter().enumerate() {
                                file.ints(b, c, &mut sbuf[i])?;
                            }
                            let kv: Vec<&[i64]> = kbuf.iter().map(|v| &v[..rows]).collect();
                            let mut r = 0;
                            while r < rows {
                                if keep.as_ref().is_some_and(|k| !k[r]) {
                                    r += 1;
                                    continue;
                                }
                                let k = K::pack(&kv, bits, r);
                                let mut row = Row::<K, S> { k, n: 1, s: [0; S] };
                                for j in 0..S.min(sc.len()) {
                                    row.s[j] = sbuf[j][r];
                                }
                                r += 1;
                                // runs of equal keys
                                while r < rows && keep.as_ref().is_none_or(|kk| kk[r]) && K::pack(&kv, bits, r) == k {
                                    row.n += 1;
                                    for j in 0..S.min(sc.len()) {
                                        row.s[j] += sbuf[j][r];
                                    }
                                    r += 1;
                                }
                                kept += row.n;
                                out[(k.hash() >> (64 - pbits)) as usize].push(row);
                            }
                        }
                    }
                    Ok((out, kept))
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let mut per_thread = Vec::new();
    let mut kept = 0u64;
    for o in outs {
        let (v, k) = o?;
        kept += k;
        per_thread.push(v);
    }
    let entries: usize = per_thread.iter().flatten().map(|v| v.len()).sum();
    let t_scan = t1.elapsed();
    // phase 2: each partition aggregated alone, then its top 10
    let t2 = Instant::now();
    let pnext = AtomicUsize::new(0);
    let groups = AtomicUsize::new(0);
    let tops: Vec<Vec<Row<K, S>>> = std::thread::scope(|sc_| {
        let hs: Vec<_> = (0..threads)
            .map(|_| {
                let (per_thread, pnext, groups) = (&per_thread, &pnext, &groups);
                sc_.spawn(move || {
                    let mut tops = Vec::new();
                    let mut table: Vec<Row<K, S>> = Vec::new();
                    let mut used: Vec<u32> = Vec::new();
                    loop {
                        let p = pnext.fetch_add(1, Ordering::Relaxed);
                        if p >= parts {
                            break;
                        }
                        let n: usize = per_thread.iter().map(|t| t[p].len()).sum();
                        let cap = (n * 2).next_power_of_two().max(16);
                        if table.len() < cap {
                            table.resize(cap, Row::default());
                        }
                        let mask = cap - 1;
                        used.clear();
                        let mut g = 0usize;
                        for t in per_thread.iter() {
                            for row in &t[p] {
                                let mut i = (row.k.hash() as usize) & mask;
                                loop {
                                    let slot = &mut table[i];
                                    if slot.n == 0 {
                                        *slot = *row;
                                        used.push(i as u32);
                                        g += 1;
                                        break;
                                    }
                                    if slot.k == row.k {
                                        slot.n += row.n;
                                        for j in 0..S {
                                            slot.s[j] += row.s[j];
                                        }
                                        break;
                                    }
                                    i = (i + 1) & mask;
                                }
                            }
                        }
                        groups.fetch_add(g, Ordering::Relaxed);
                        // this partition's top 10 by count
                        let mut top: Vec<Row<K, S>> = Vec::with_capacity(11);
                        for &i in &used {
                            let slot = &mut table[i as usize];
                            if top.len() < 10 || slot.n > top[top.len() - 1].n {
                                let at = top.partition_point(|t| t.n >= slot.n);
                                top.insert(at, *slot);
                                top.truncate(10);
                            }
                            slot.n = 0;
                        }
                        tops.extend(top);
                    }
                    tops
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let mut all: Vec<Row<K, S>> = tops.into_iter().flatten().collect();
    all.sort_by(|a, b| b.n.cmp(&a.n));
    all.truncate(10);
    let t_agg = t2.elapsed();
    let first = all.first().map(|r| format!("{:?} c={} sums={:?}", r.k.unpack(bits), r.n, &r.s[..])).unwrap_or_default();
    Ok(format!(
        "total {:.1} ms (scan+partition {:.1}, aggregate+top {:.1}); rows kept {kept}, entries {entries}, groups {}; top: {first}",
        (t_scan + t_agg).as_secs_f64() * 1e3,
        t_scan.as_secs_f64() * 1e3,
        t_agg.as_secs_f64() * 1e3,
        groups.load(Ordering::Relaxed)
    ))
}
