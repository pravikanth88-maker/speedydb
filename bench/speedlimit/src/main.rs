//! `speedlimit hw`         what this machine can do, and the settings that follow (generated data)
//! `speedlimit ops <dir>`  how fast basic operations can run on real columns
mod hw;
mod kit;
mod ops;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    kit::AVX2.store(kit::has_avx2() && std::env::var("PLAIN").is_err(), std::sync::atomic::Ordering::Relaxed);
    match a.get(1).map(|s| s.as_str()) {
        Some("hw") => hw::run(),
        Some("ops") if a.len() > 2 => ops::run(std::path::Path::new(&a[2])),
        _ => eprintln!("usage: speedlimit hw | speedlimit ops <dir>"),
    }
}

#[cfg(test)]
mod tests {
    use super::kit::*;
    use std::collections::HashMap;
    use std::sync::atomic::Ordering::Relaxed;

    #[test]
    fn loops_equal_the_simple_answer() {
        let mut r = Rng(1);
        for n in [0usize, 1, 7, 31, 255, 256, 40_000, 100_003] {
            let v: Vec<i64> = (0..n).map(|_| r.next() as i64).collect();
            let edge: Vec<i64> = (0..n).map(|i| if i % 2 == 0 { i64::MIN } else { i64::MAX }).collect();
            let s: Vec<i16> = v.iter().map(|&x| x as i16).collect();
            for wide in [false, has_avx2()] {
                AVX2.store(wide, Relaxed);
                assert_eq!(sum_i64(&v), v.iter().map(|&x| x as i128).sum::<i128>());
                assert_eq!(sum_i64(&edge), edge.iter().map(|&x| x as i128).sum::<i128>());
                assert_eq!(sum_i16(&s), s.iter().map(|&x| x as i64).sum::<i64>());
                assert_eq!(sum_i16(&vec![i16::MIN; n]), i16::MIN as i64 * n as i64);
                assert_eq!(count_ne_i16(&s, 3), s.iter().filter(|&&x| x != 3).count() as u64);
                assert_eq!(count_ne_i16(&vec![1; n], 3), n as u64);
                for shift in [64u32, 56, 48, 32, 8, 0] {
                    let w: Vec<i64> = v.iter().map(|&x| if shift == 64 { -5 } else { ((x as u64) >> shift) as i64 - 100 }).collect();
                    if n > 0 {
                        let b = encode(&w);
                        assert_eq!(b.sum(), w.iter().map(|&x| x as i128).sum::<i128>(), "shift {shift} n {n}");
                        for k in [w[0], w[n / 2], -5, 0] {
                            assert_eq!(b.count_eq(k), w.iter().filter(|&&x| x == k).count() as u64);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn groups_equal_a_hash_map() {
        let mut r = Rng(2);
        for distinct in [1u64, 10, 5_000, 300_000] {
            let v: Vec<u64> = (0..400_000).map(|_| { let x = r.next() % distinct; x * x / distinct.max(1) }).collect();
            let mut m = HashMap::new();
            v.iter().filter(|&&x| x != 3).for_each(|&x| *m.entry(x).or_insert(0u32) += 1);
            let mut c: Vec<u32> = m.values().copied().collect();
            c.sort_unstable_by(|a, b| b.cmp(a));
            c.truncate(10);
            for (t, bits, runs) in [(1, 6, false), (5, 9, true), (3, 11, false)] {
                let (g, top) = group_top(t, v.len(), bits, runs, &mut bufs::<u64>(t, bits), |i| (v[i] != 3).then_some(v[i]));
                assert_eq!(g, m.len() as u64);
                assert_eq!(top.iter().map(|x| x.0).collect::<Vec<_>>(), c);
                assert!(top.iter().all(|x| m[&x.1] == x.0));
                let (g2, _) = group_top(t, v.len(), bits, runs, &mut bufs::<Pair>(t, bits), |i| (v[i] != 3).then_some(Pair(v[i], (v[i] % 7) as u32)));
                assert_eq!(g2, m.len() as u64);
            }
        }
    }
}
