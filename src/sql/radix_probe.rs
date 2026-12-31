//! Go/no-go experiment for a native GROUP BY (docs/ARCHITECTURE.md §10.1): a radix-partitioned
//! COUNT(*) GROUP BY on one 64-bit key, against DataFusion on the same in-memory column.
//!
//! Run: `SPEEDYDB_RADIX_DATA=<hits table dir> cargo test --release -- radix_probe --ignored --nocapture`
//! (optional SPEEDYDB_RADIX_COL, default UserID).
//!
//! Radix: (1) each thread takes a contiguous slice of the rows, collapses runs of equal keys
//! (sorted data repeats keys), and scatters (key, run length) into 256 partitions by the top
//! bits of a 64-bit mix hash; (2) each partition is aggregated alone, in parallel, in a table
//! sized from its row count (about 1/256 of the groups, so it stays in cache), and written out
//! as dense key and count arrays.

#[cfg(test)]
mod tests {
    use crate::catalog::Role;
    use datafusion::arrow::array::{Array, Int64Array, RecordBatch};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::DataType;
    use rayon::prelude::*;
    use std::sync::Arc;
    use std::time::Instant;

    const BITS: u32 = 8;
    const PARTS: usize = 1 << BITS;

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

    /// (keys, counts) of every group, and the number of runs scattered.
    fn radix_count(cols: &[&[i64]]) -> (Vec<i64>, Vec<i64>, usize) {
        let threads = rayon::current_num_threads();
        // contiguous row ranges per thread (runs stay within one range, except at its edges)
        let total: usize = cols.iter().map(|c| c.len()).sum();
        let all: Vec<&[i64]> = cols.to_vec();
        let per = total.div_ceil(threads);
        let mut ranges: Vec<Vec<&[i64]>> = vec![Vec::new(); threads];
        {
            let (mut t, mut room) = (0usize, per);
            for c in &all {
                let mut c: &[i64] = c;
                while !c.is_empty() {
                    let take = c.len().min(room);
                    ranges[t].push(&c[..take]);
                    c = &c[take..];
                    room -= take;
                    if room == 0 && t + 1 < threads {
                        t += 1;
                        room = per;
                    }
                }
            }
        }
        // 1. collapse runs, scatter
        let scattered: Vec<Vec<Vec<(i64, u32)>>> = ranges
            .par_iter()
            .map(|slices| {
                let n: usize = slices.iter().map(|s| s.len()).sum();
                let mut out: Vec<Vec<(i64, u32)>> = (0..PARTS).map(|_| Vec::with_capacity(n / PARTS / 2 + 16)).collect();
                for s in slices {
                    let mut i = 0;
                    while i < s.len() {
                        let k = s[i];
                        let mut j = i + 1;
                        while j < s.len() && s[j] == k {
                            j += 1;
                        }
                        let p = (mix(k as u64) >> (64 - BITS)) as usize;
                        out[p].push((k, (j - i) as u32));
                        i = j;
                    }
                }
                out
            })
            .collect();
        let runs: usize = scattered.iter().flat_map(|t| t.iter().map(|p| p.len())).sum();
        // 2. aggregate each partition alone
        let parts: Vec<(Vec<i64>, Vec<i64>)> = (0..PARTS)
            .into_par_iter()
            .map(|p| {
                let n: usize = scattered.iter().map(|t| t[p].len()).sum();
                let mut table: hashbrown::HashTable<(i64, u32)> = hashbrown::HashTable::with_capacity(n / 2 + 16);
                let mut keys: Vec<i64> = Vec::with_capacity(n / 2 + 16);
                let mut counts: Vec<i64> = Vec::with_capacity(n / 2 + 16);
                for t in &scattered {
                    for &(k, c) in &t[p] {
                        let h = mix(k as u64);
                        match table.entry(h, |e| e.0 == k, |e| mix(e.0 as u64)) {
                            hashbrown::hash_table::Entry::Occupied(e) => counts[e.get().1 as usize] += c as i64,
                            hashbrown::hash_table::Entry::Vacant(v) => {
                                v.insert((k, keys.len() as u32));
                                keys.push(k);
                                counts.push(c as i64);
                            }
                        }
                    }
                }
                (keys, counts)
            })
            .collect();
        let mut keys = Vec::new();
        let mut counts = Vec::new();
        for (k, c) in parts {
            keys.extend(k);
            counts.extend(c);
        }
        (keys, counts, runs)
    }

    fn i64_col(b: &RecordBatch) -> Int64Array {
        cast(b.column(0), &DataType::Int64).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().clone()
    }

    #[test]
    #[ignore]
    fn radix_probe() {
        let Ok(dir) = std::env::var("SPEEDYDB_RADIX_DATA") else {
            eprintln!("set SPEEDYDB_RADIX_DATA to the hits table directory");
            return;
        };
        let col = std::env::var("SPEEDYDB_RADIX_COL").unwrap_or_else(|_| "UserID".into());
        let e = crate::sql::SqlEngine::new(None).unwrap();
        e.register_files("hits", std::path::Path::new(&dir)).unwrap();
        let t = Instant::now();
        let out = e.execute(&format!("SELECT \"{col}\" FROM hits"), Role::Admin).unwrap();
        let batches: Vec<RecordBatch> = out.batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        let arrays: Vec<Int64Array> = batches.iter().map(i64_col).collect();
        let n: usize = arrays.iter().map(|a| a.len()).sum();
        assert!(arrays.iter().all(|a| a.null_count() == 0), "NULL keys: not in this probe");
        eprintln!("loaded {n} rows of {col} in {} batches, {:.0} ms", arrays.len(), t.elapsed().as_secs_f64() * 1e3);

        // DataFusion on the same in-memory column, spread over the threads like a scan
        let threads = rayon::current_num_threads();
        let schema = batches[0].schema();
        let mut by: Vec<Vec<RecordBatch>> = vec![Vec::new(); threads];
        for (i, b) in batches.iter().enumerate() {
            by[i % threads].push(b.clone());
        }
        e.register_provider("u", Arc::new(datafusion::datasource::MemTable::try_new(schema, by).unwrap())).unwrap();
        let q_all = format!("SELECT \"{col}\", COUNT(*) FROM u GROUP BY \"{col}\"");
        let q_top = format!("SELECT \"{col}\", COUNT(*) AS c FROM u GROUP BY \"{col}\" ORDER BY c DESC, \"{col}\" LIMIT 10");
        let mut df_all = Vec::new();
        let mut df_top = Vec::new();
        let mut df_groups = Vec::new();
        for _ in 0..3 {
            let t = Instant::now();
            let o = e.execute(&q_all, Role::Admin).unwrap();
            df_all.push(t.elapsed().as_secs_f64() * 1e3);
            df_groups = o.batches;
            let t = Instant::now();
            let _ = e.execute(&q_top, Role::Admin).unwrap();
            df_top.push(t.elapsed().as_secs_f64() * 1e3);
        }
        // radix
        let slices: Vec<&[i64]> = arrays.iter().map(|a| a.values().as_ref()).collect();
        let mut rx = Vec::new();
        let mut res = (Vec::new(), Vec::new(), 0);
        for _ in 0..3 {
            let t = Instant::now();
            res = radix_count(&slices);
            rx.push(t.elapsed().as_secs_f64() * 1e3);
        }
        let (keys, counts, runs) = res;
        // same answer: every group and count
        let mut want: Vec<(i64, i64)> = Vec::new();
        for b in &df_groups {
            let k = i64_col(b);
            let c = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap().clone();
            for i in 0..b.num_rows() {
                want.push((k.value(i), c.value(i)));
            }
        }
        let mut got: Vec<(i64, i64)> = keys.into_iter().zip(counts).collect();
        want.par_sort_unstable();
        got.par_sort_unstable();
        assert_eq!(got.len(), want.len(), "group count");
        assert!(got == want, "radix groups differ from DataFusion's");
        let min = |v: &[f64]| v.iter().cloned().fold(f64::MAX, f64::min);
        eprintln!("{} groups, {runs} runs after collapsing ({:.2} rows per run), {threads} threads", got.len(), n as f64 / runs as f64);
        eprintln!("DataFusion GROUP BY (all groups): {:?} ms, best {:.0}", df_all.iter().map(|x| x.round()).collect::<Vec<_>>(), min(&df_all));
        eprintln!("DataFusion GROUP BY .. top 10:    {:?} ms, best {:.0}", df_top.iter().map(|x| x.round()).collect::<Vec<_>>(), min(&df_top));
        eprintln!("radix (all groups):               {:?} ms, best {:.0}", rx.iter().map(|x| x.round()).collect::<Vec<_>>(), min(&rx));
    }
}
