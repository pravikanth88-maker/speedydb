// Phase 2: which text compression for SPB (feature `probe`; nothing in the engine calls it).
//
//   speedydb probe-text <table dir> --cols a,b [--rows 5242880]
//
// For each text column, the first `rows` rows (in the table's order) are compressed by each
// method below, and decoded back to plain bytes on one thread (checked equal). Sizes count all
// that a method stores: tables, dictionaries, codes, lengths (lengths and counts through our
// integer blocks, as SPB stores them).
//   spb        SPB's text blocks as they are (text::encode, 65,536 rows a block)
//   fsst       FSST per 65,536-row block, trained on rows spread over the block
//   dict+fsst  a block dictionary when it saves 20%, its values FSST-compressed; else fsst
//   onpair12   OnPair (arXiv 2508.02280) per block, 2^12 tokens, codes packed to 12 bits
//   onpair16   the same with 2^16 tokens, 16-bit codes
//   onpair16c  OnPair16 over chunks of 1,048,576 rows (16 blocks share one dictionary)
//   dict+op16  a block dictionary when it saves 20%, its values OnPair16-compressed; else onpair16
//   zstd3      zstd level 3 over each block's bytes (ClickHouse's kind of codec; no row access)
//   lz4        LZ4 over each block's bytes

use datafusion::arrow::array::{Array, AsArray};
use futures::StreamExt;
use onpair::Dictionary as _;
use std::collections::HashMap;
use std::time::Instant;

const BLOCK: usize = 65_536;

/// One block's values: bytes one after the other and their ends.
struct Vals {
    bytes: Vec<u8>,
    offs: Vec<u32>,
}

impl Vals {
    fn rows(&self) -> usize {
        self.offs.len() - 1
    }
    fn get(&self, i: usize) -> &[u8] {
        &self.bytes[self.offs[i] as usize..self.offs[i + 1] as usize]
    }
    fn of(rows: &[&[u8]]) -> Vals {
        let mut v = Vals { bytes: Vec::new(), offs: vec![0] };
        for r in rows {
            v.bytes.extend_from_slice(r);
            v.offs.push(v.bytes.len() as u32);
        }
        v
    }
}

fn ints_bytes(v: &[i64]) -> usize {
    crate::spb::ints::encode(v).payload.len() + 24
}

fn lens_bytes(v: &Vals) -> usize {
    ints_bytes(&v.offs.windows(2).map(|w| (w[1] - w[0]) as i64).collect::<Vec<_>>())
}

/// A block dictionary when it saves 20% (SPB's rule): (distinct values, code per row).
fn dict_of(v: &Vals) -> Option<(Vals, Vec<i64>)> {
    let mut ids: HashMap<&[u8], i64> = HashMap::new();
    let mut distinct: Vec<&[u8]> = Vec::new();
    let mut codes = Vec::with_capacity(v.rows());
    for i in 0..v.rows() {
        let x = v.get(i);
        let n = ids.len() as i64;
        codes.push(*ids.entry(x).or_insert_with(|| {
            distinct.push(x);
            n
        }));
    }
    let dbytes: usize = distinct.iter().map(|d| d.len()).sum();
    let bits = 64 - (distinct.len().max(2) as u64 - 1).leading_zeros() as usize;
    ((dbytes + v.rows() * bits / 8) * 5 <= v.bytes.len() * 4).then(|| (Vals::of(&distinct), codes))
}

// ---- FSST ------------------------------------------------------------------------------

struct Fsst {
    c: fsst::Compressor,
}

impl Fsst {
    /// Trained on up to 16,384 rows spread evenly over `v`.
    fn train(v: &Vals) -> Fsst {
        let n = v.rows();
        let step = (n / 16_384).max(1);
        let sample: Vec<&[u8]> = (0..n).step_by(step).map(|i| v.get(i)).collect();
        Fsst { c: fsst::Compressor::train(&sample) }
    }
    fn compress(&self, v: &Vals) -> Vec<u8> {
        let mut out = Vec::with_capacity(v.bytes.len() / 2);
        for i in 0..v.rows() {
            out.extend_from_slice(&self.c.compress(v.get(i)));
        }
        out
    }
    fn decompress(&self, codes: &[u8], n: usize, out: &mut Vec<u8>) {
        let d = self.c.decompressor();
        let cap = d.max_decompression_capacity(codes).max(n + 8);
        out.clear();
        out.reserve(cap);
        let got = d.decompress_into(codes, &mut out.spare_capacity_mut()[..cap]);
        unsafe { out.set_len(got) };
    }
}

// ---- OnPair ----------------------------------------------------------------------------

struct OnPair {
    dict: onpair::CompactDictionary,
    codes: Vec<u16>,
    row_offs: Vec<u32>,
}

impl OnPair {
    fn new(v: &Vals, bits: u8) -> OnPair {
        let cfg = onpair::Config { max_dict_bits: onpair::MaxDictBits::new(bits).unwrap(), ..onpair::DEFAULT_CONFIG };
        let (dict, codes, row_offs) = onpair::Column::compress(&v.bytes, &v.offs, cfg).unwrap().into_raw();
        OnPair { dict, codes, row_offs }
    }
    fn bytes(&self, bits: usize) -> usize {
        let d = self.dict.bytes().len() + ints_bytes(&self.dict.offsets().windows(2).map(|w| (w[1] - w[0]) as i64).collect::<Vec<_>>());
        let per_row: Vec<i64> = self.row_offs.windows(2).map(|w| (w[1] - w[0]) as i64).collect();
        d + self.codes.len() * bits / 8 + ints_bytes(&per_row)
    }
    fn decompress(&self, n: usize, out: &mut Vec<u8>) {
        let view = onpair::CompactDictionaryView::validate(self.dict.bytes(), self.dict.offsets()).unwrap();
        let wide = view.to_wide();
        out.clear();
        out.reserve(self.codes.len() * onpair::MAX_TOKEN_SIZE + onpair::DECOMPRESS_PADDING);
        let got = onpair::decompress_into(&self.codes, wide.as_view(), out.spare_capacity_mut()).unwrap().len();
        unsafe { out.set_len(got) };
        assert_eq!(got, n);
    }
}

// ---- the methods -----------------------------------------------------------------------

/// One method's result over a column: stored bytes, decode seconds, encode seconds.
#[derive(Default, Clone, Copy)]
struct Res {
    bytes: usize,
    dec: f64,
    enc: f64,
}

/// Expands dictionary codes into rows' bytes (as a decoder must).
fn expand(dict: &[u8], dends: &[usize], codes: &[i64], out: &mut Vec<u8>) {
    out.clear();
    for &c in codes {
        let c = c as usize;
        let s = if c == 0 { 0 } else { dends[c - 1] };
        out.extend_from_slice(&dict[s..dends[c]]);
    }
}

fn ends(v: &Vals) -> Vec<usize> {
    v.offs[1..].iter().map(|&x| x as usize).collect()
}

fn run_method(m: &str, blocks: &[Vals]) -> Res {
    let mut r = Res::default();
    let mut out = Vec::new();
    let t = Instant::now();
    match m {
        "spb" => {
            let enc: Vec<Vec<u8>> = blocks.iter().map(|b| crate::spb::text::encode(&(0..b.rows()).map(|i| b.get(i)).collect::<Vec<_>>())).collect();
            r.enc = t.elapsed().as_secs_f64();
            r.bytes = enc.iter().map(|e| e.len()).sum();
            let t = Instant::now();
            for (e, b) in enc.iter().zip(blocks) {
                let a = crate::spb::text::aligned(e);
                // as a scan reads it: a dictionary's rows are not copied out (string views)
                let d = crate::spb::text::decode(a.bytes(), b.rows()).unwrap();
                assert!((0..b.rows()).all(|i| { let x = d.value_of(i); &d.bytes[if x == 0 { 0 } else { d.ends[x - 1] }..d.ends[x]] == b.get(i) }));
            }
            r.dec = t.elapsed().as_secs_f64();
        }
        "fsst" | "dict+fsst" => {
            let enc: Vec<_> = blocks
                .iter()
                .map(|b| {
                    let d = if m == "dict+fsst" { dict_of(b) } else { None };
                    let vals = d.as_ref().map_or(b, |d| &d.0);
                    let f = Fsst::train(vals);
                    let c = f.compress(vals);
                    (f, c, d)
                })
                .collect();
            r.enc = t.elapsed().as_secs_f64();
            r.bytes = enc.iter().zip(blocks).map(|((_, c, d), b)| 255 * 9 + c.len() + match d { Some((dv, codes)) => lens_bytes(dv) + ints_bytes(codes), None => lens_bytes(b) }).sum();
            let t = Instant::now();
            let mut tmp = Vec::new();
            for ((f, c, d), b) in enc.iter().zip(blocks) {
                match d {
                    Some((dv, codes)) => {
                        f.decompress(c, dv.bytes.len(), &mut tmp);
                        expand(&tmp, &ends(dv), codes, &mut out);
                    }
                    None => f.decompress(c, b.bytes.len(), &mut out),
                }
                assert_eq!(out, b.bytes);
            }
            r.dec = t.elapsed().as_secs_f64();
        }
        "onpair12" | "onpair16" | "onpair16c" | "dict+op16" => {
            let bits = if m == "onpair12" { 12 } else { 16 };
            // chunks: 16 blocks under one dictionary
            let chunks: Vec<Vals>;
            let units: &[Vals] = if m == "onpair16c" {
                chunks = blocks.chunks(16).map(|c| Vals::of(&c.iter().flat_map(|b| (0..b.rows()).map(move |i| b.get(i))).collect::<Vec<_>>())).collect();
                &chunks
            } else {
                blocks
            };
            let enc: Vec<_> = units
                .iter()
                .map(|b| {
                    let d = if m == "dict+op16" { dict_of(b) } else { None };
                    let vals = d.as_ref().map_or(b, |d| &d.0);
                    (OnPair::new(vals, bits as u8), d)
                })
                .collect();
            r.enc = t.elapsed().as_secs_f64();
            r.bytes = enc.iter().zip(units).map(|((o, d), b)| o.bytes(bits) + match d { Some((dv, codes)) => lens_bytes(dv) + ints_bytes(codes), None => lens_bytes(b) }).sum();
            let t = Instant::now();
            let mut tmp = Vec::new();
            for ((o, d), b) in enc.iter().zip(units) {
                match d {
                    Some((dv, codes)) => {
                        o.decompress(dv.bytes.len(), &mut tmp);
                        expand(&tmp, &ends(dv), codes, &mut out);
                    }
                    None => o.decompress(b.bytes.len(), &mut out),
                }
                assert_eq!(out, b.bytes);
            }
            r.dec = t.elapsed().as_secs_f64();
        }
        "zstd3" => {
            let enc: Vec<Vec<u8>> = blocks.iter().map(|b| zstd::bulk::compress(&b.bytes, 3).unwrap()).collect();
            r.enc = t.elapsed().as_secs_f64();
            r.bytes = enc.iter().zip(blocks).map(|(e, b)| e.len() + lens_bytes(b)).sum();
            let t = Instant::now();
            for (e, b) in enc.iter().zip(blocks) {
                let d = zstd::bulk::decompress(e, b.bytes.len()).unwrap();
                assert_eq!(d, b.bytes);
            }
            r.dec = t.elapsed().as_secs_f64();
        }
        "lz4" => {
            let enc: Vec<Vec<u8>> = blocks.iter().map(|b| lz4_flex::block::compress(&b.bytes)).collect();
            r.enc = t.elapsed().as_secs_f64();
            r.bytes = enc.iter().zip(blocks).map(|(e, b)| e.len() + lens_bytes(b)).sum();
            let t = Instant::now();
            for (e, b) in enc.iter().zip(blocks) {
                let d = lz4_flex::block::decompress(e, b.bytes.len()).unwrap();
                assert_eq!(d, b.bytes);
            }
            r.dec = t.elapsed().as_secs_f64();
        }
        _ => unreachable!(),
    }
    r
}

const METHODS: [&str; 9] = ["spb", "fsst", "dict+fsst", "onpair12", "onpair16", "onpair16c", "dict+op16", "zstd3", "lz4"];

fn dir_bytes(d: &std::path::Path) -> u64 {
    std::fs::read_dir(d).map(|r| r.flatten().filter_map(|e| e.metadata().ok()).map(|m| m.len()).sum()).unwrap_or(0)
}

/// `--sizes`: each column alone, the first `rows` rows, as Vortex parts and as SPB parts.
fn sizes(ctx: &datafusion::prelude::SessionContext, rt: &tokio::runtime::Runtime, rows: usize, out: &std::path::Path) -> Result<(), String> {
    let schema = rt.block_on(ctx.table("t")).map_err(|e| e.to_string())?.schema().as_arrow().clone();
    println!("{:<24} {:>10} {:>10} {:>7}", "column", "vortex MB", "spb MB", "spb/vx");
    let (mut tv, mut ts) = (0u64, 0u64);
    let mut lines = Vec::new();
    for f in schema.fields() {
        let col = f.name();
        let (dv, ds) = (out.join("vx"), out.join("spb"));
        for d in [&dv, &ds] {
            let _ = std::fs::remove_dir_all(d);
            std::fs::create_dir_all(d).map_err(|e| e.to_string())?;
        }
        rt.block_on(async {
            let q = format!("SELECT \"{col}\" FROM t LIMIT {rows}");
            super::files::write_parts(ctx.sql(&q).await.map_err(|e| e.to_string())?, &dv, 256 << 20, 0).await?;
            super::files::write_spb_parts(ctx.sql(&q).await.map_err(|e| e.to_string())?, &ds, 256 << 20).await
        })?;
        let (v, s) = (dir_bytes(&dv), dir_bytes(&ds));
        tv += v;
        ts += s;
        lines.push((s as i64 - v as i64, format!("{col:<24} {:>10.2} {:>10.2} {:>7.2}", v as f64 / 1e6, s as f64 / 1e6, s as f64 / v as f64)));
    }
    // the columns that cost the most extra bytes first
    lines.sort_by_key(|l| std::cmp::Reverse(l.0));
    lines.iter().for_each(|l| println!("{}", l.1));
    println!("{:<24} {:>10.2} {:>10.2} {:>7.2}", "all", tv as f64 / 1e6, ts as f64 / 1e6, ts as f64 / tv as f64);
    Ok(())
}

pub fn run(args: &[String]) -> Result<(), String> {
    const USAGE: &str = "usage: speedydb probe-text <table dir> (--cols a,b | --sizes <scratch dir>) [--rows 5242880]";
    let table = args.first().filter(|t| !t.starts_with("--")).ok_or(USAGE)?;
    let opt = |name: &str| args.windows(2).find(|w| w[0] == name).map(|w| w[1].clone());
    let rows: usize = opt("--rows").and_then(|s| s.parse().ok()).unwrap_or(5_242_880);
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| e.to_string())?;
    let config = datafusion::prelude::SessionConfig::new().with_target_partitions(1);
    let ctx = datafusion::prelude::SessionContext::new_with_state(super::files::session_state(config, std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default())));
    rt.block_on(super::files::register(&ctx, "t", std::path::Path::new(table)))?;
    if let Some(out) = opt("--sizes") {
        return sizes(&ctx, &rt, rows, std::path::Path::new(&out));
    }
    let cols: Vec<String> = opt("--cols").ok_or(USAGE)?.split(',').map(str::to_string).collect();
    println!("{rows} rows; MB stored (x smaller than plain), decode MB/s of plain bytes on one thread, encode s");
    print!("{:<16} {:>9}", "column", "plain MB");
    METHODS.iter().for_each(|m| print!(" {m:>22}"));
    println!();
    let mut totals = vec![Res::default(); METHODS.len()];
    let mut plain_total = 0usize;
    for col in &cols {
        // the column in the table's order, cut into blocks
        let mut blocks: Vec<Vals> = Vec::new();
        let mut cur: Vec<Vec<u8>> = Vec::new();
        rt.block_on(async {
            let df = ctx.sql(&format!("SELECT \"{col}\" FROM t LIMIT {rows}")).await.map_err(|e| e.to_string())?;
            let mut s = df.execute_stream().await.map_err(|e| e.to_string())?;
            while let Some(b) = s.next().await {
                let b = b.map_err(|e| e.to_string())?;
                let a = datafusion::arrow::compute::cast(b.column(0), &datafusion::arrow::datatypes::DataType::Utf8).map_err(|e| e.to_string())?;
                let a = a.as_string::<i32>();
                for i in 0..a.len() {
                    cur.push(if a.is_valid(i) { a.value(i).as_bytes().to_vec() } else { Vec::new() });
                    if cur.len() == BLOCK {
                        blocks.push(Vals::of(&cur.iter().map(|v| v.as_slice()).collect::<Vec<_>>()));
                        cur.clear();
                    }
                }
            }
            Ok::<(), String>(())
        })?;
        if !cur.is_empty() {
            blocks.push(Vals::of(&cur.iter().map(|v| v.as_slice()).collect::<Vec<_>>()));
        }
        let plain: usize = blocks.iter().map(|b| b.bytes.len()).sum();
        plain_total += plain;
        print!("{col:<16} {:>9.1}", plain as f64 / 1e6);
        for (k, m) in METHODS.iter().enumerate() {
            let r = run_method(m, &blocks);
            totals[k].bytes += r.bytes;
            totals[k].dec += r.dec;
            totals[k].enc += r.enc;
            print!(" {:>7.1} ({:>4.1}x) {:>5.0} {:>4.1}", r.bytes as f64 / 1e6, plain as f64 / r.bytes as f64, plain as f64 / 1e6 / r.dec, r.enc);
        }
        println!();
    }
    print!("{:<16} {:>9.1}", "all", plain_total as f64 / 1e6);
    for r in &totals {
        print!(" {:>7.1} ({:>4.1}x) {:>5.0} {:>4.1}", r.bytes as f64 / 1e6, plain_total as f64 / r.bytes as f64, plain_total as f64 / 1e6 / r.dec, r.enc);
    }
    println!();
    Ok(())
}
