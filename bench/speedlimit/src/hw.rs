use crate::kit::*;
use std::sync::atomic::Ordering::Relaxed;

#[cfg(windows)]
mod os {
    #[repr(C)]
    #[derive(Default)]
    struct Mem { len: u32, load: u32, total: u64, avail: u64, rest: [u64; 5] }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentThread() -> isize;
        fn SetThreadAffinityMask(h: isize, m: usize) -> usize;
        fn GlobalMemoryStatusEx(m: *mut Mem) -> i32;
    }
    pub fn pin(cpu: usize) -> bool {
        cpu < 64 && unsafe { SetThreadAffinityMask(GetCurrentThread(), 1usize << cpu) != 0 }
    }
    pub fn memory() -> (u64, u64) {
        let mut m = Mem { len: 64, ..Default::default() };
        unsafe { GlobalMemoryStatusEx(&mut m) };
        (m.total, m.avail)
    }
}
#[cfg(target_os = "linux")]
mod os {
    unsafe extern "C" {
        fn sched_setaffinity(pid: i32, len: usize, mask: *const u64) -> i32;
    }
    pub fn pin(cpu: usize) -> bool {
        let mut m = [0u64; 16];
        cpu < 1024 && { m[cpu / 64] = 1 << (cpu % 64); unsafe { sched_setaffinity(0, 128, m.as_ptr()) == 0 } }
    }
    pub fn memory() -> (u64, u64) {
        let s = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let g = |k: &str| s.lines().find(|l| l.starts_with(k)).and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok()).unwrap_or(0) << 10;
        let cg = |f: &str| std::fs::read_to_string(format!("/sys/fs/cgroup/{f}")).ok().and_then(|x| x.trim().parse::<u64>().ok());
        // a container may be allowed far less than the machine has
        let limit = cg("memory.max").unwrap_or(u64::MAX);
        let free = limit.saturating_sub(if limit == u64::MAX { 0 } else { cg("memory.current").unwrap_or(0) });
        (g("MemTotal:").min(limit), g("MemAvailable:").min(free))
    }
}
#[cfg(not(any(windows, target_os = "linux")))]
mod os {
    pub fn pin(_: usize) -> bool { false }
    pub fn memory() -> (u64, u64) { (0, 0) }
}

fn work(n: usize, seed: u64) -> u64 {
    let mut r = Rng(seed);
    (0..n).fold(0, |a, _| a ^ r.next().rotate_left(7))
}

pub fn run() {
    let start = std::time::Instant::now();
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let (total, avail) = os::memory();
    let gb = |b: u64| b as f64 / (1u64 << 30) as f64;
    println!("{} logical CPUs, {:.1} GB memory ({:.1} free), AVX2 {}", cpus, gb(total), gb(avail), has_avx2());
    let mut rec: Vec<(&str, String)> = vec![];

    // 1. each logical CPU alone: a pure compute loop
    let mut solo = vec![];
    for c in 0..cpus {
        let ms = std::thread::spawn(move || os::pin(c).then(|| { work(4_000_000, 1); best(3, || work(12_000_000, 1)).0 })).join().unwrap();
        solo.push(ms.unwrap_or(f64::NAN));
    }
    let fast = solo.iter().copied().fold(f64::MAX, f64::min);
    println!("\n1. Speed of each CPU alone (fastest = 100%)\n   {}", solo.iter().map(|m| format!("{:.0}%", fast / m * 100.0)).collect::<Vec<_>>().join(" "));

    // 2. memory bandwidth
    let mem = ((avail / 8).clamp(128 << 20, 1 << 30) / 8) as usize;
    let mut big = vec![0i64; mem];
    let p = big.as_mut_ptr() as usize;
    par(cpus, mem, Split::Queue(1 << 18), |_, next| while let Some(r) = next() {
        let mut g = Rng(r.start as u64);
        for i in r { unsafe { *(p as *mut i64).add(i) = g.next() as i64 } }
    });
    let mut counts: Vec<usize> = [1, 2, 4, 6, 8, 12, 16, 24, 32, 48, 64].into_iter().filter(|&t| t < cpus).collect();
    counts.push(cpus);
    let sum = |t: usize, split| best(5, || par(t, mem, split, |_, next| { let mut s = 0i128; while let Some(r) = next() { s += sum_i64(&big[r]) } s }).into_iter().sum::<i128>()).0;
    println!("\n2. Reading memory ({} MB, summing 8-byte numbers)", mem >> 17);
    let bw: Vec<(usize, f64)> = counts.iter().map(|&t| (t, (mem * 8) as f64 / sum(t, Split::Queue(1 << 16)) / 1e6)).collect();
    println!("   {}", bw.iter().map(|(t, b)| format!("{t} thr {b:.1} GB/s")).collect::<Vec<_>>().join(" | "));
    let top = bw.iter().map(|x| x.1).fold(0.0, f64::max);
    let scan = bw.iter().find(|x| x.1 >= 0.95 * top).unwrap().0;
    rec.push(("scan_threads", scan.to_string()));

    // 3. compute scaling, equal shares against a shared queue
    let units = 14 * 64;
    let cpu = |t: usize, split| best(3, || par(t, units, split, |_, next| { let mut s = 0; while let Some(r) = next() { for i in r { s ^= work(100_000, i as u64) } } s }).into_iter().fold(0, |a, b| a ^ b)).0;
    let one = cpu(1, Split::Queue(1));
    println!("\n3. Pure compute: speedup over 1 thread");
    println!("   {}", counts.iter().map(|&t| format!("{t} thr {:.1}x", one / cpu(t, Split::Queue(1)))).collect::<Vec<_>>().join(" | "));
    let (eq, qu) = (cpu(cpus, Split::Equal), cpu(cpus, Split::Queue(1)));
    let (eqm, qum) = (sum(cpus, Split::Equal), sum(cpus, Split::Queue(1 << 16)));
    println!("   all threads, equal shares against shared queue: compute {eq:.0} / {qu:.0} ms, memory {eqm:.1} / {qum:.1} ms");
    rec.push(("work_split", if qu < eq * 0.97 { "queue" } else { "either" }.into()));
    let ch: Vec<(usize, f64)> = [12, 14, 16, 18, 20, 22].iter().map(|&b| (1usize << b, sum(cpus, Split::Queue(1 << b)))).collect();
    println!("   piece size (rows): {}", ch.iter().map(|(c, m)| format!("{}K {m:.1} ms", c >> 10)).collect::<Vec<_>>().join(" | "));
    let bc = ch.iter().map(|x| x.1).fold(f64::MAX, f64::min);
    rec.push(("piece_rows", ch.iter().find(|x| x.1 <= bc * 1.05).unwrap().0.to_string()));

    // 4. wide instructions
    println!("\n4. AVX2 against the plain build (one thread)");
    let small = &big[..(96 << 10) / 8];
    let s16: Vec<i16> = small.iter().map(|&x| x as i16).collect();
    let avx = AVX2.load(Relaxed);
    let mut gain = 1f64;
    for (name, f) in [("sum 2-byte numbers", &(|| (0..4000).map(|_| sum_i16(std::hint::black_box(&s16))).sum::<i64>()) as &dyn Fn() -> i64), ("sum 8-byte numbers", &(|| (0..1000).map(|_| sum_i64(std::hint::black_box(small)) as i64).fold(0, i64::wrapping_add))), ("find a value", &(|| (0..1000).map(|_| count_eq_i64(std::hint::black_box(small), 5) as i64).sum()))] {
        AVX2.store(false, Relaxed);
        let a = best(3, f);
        AVX2.store(avx, Relaxed);
        let b = best(3, f);
        assert_eq!(a.2, b.2);
        gain = gain.max(a.0 / b.0);
        println!("   {name}: {:.2}x", a.0 / b.0);
    }
    rec.push(("instructions", if avx && gain > 1.1 { "avx2" } else { "plain" }.into()));

    // 5. cost of a random lookup by table size, every thread busy with its own table
    println!("\n5. Adding to a hash table, all threads busy (ns per row, by number of groups)");
    let mut costs = vec![];
    for b in [10u32, 12, 13, 14, 15, 16, 17, 18, 20] {
        let per = 4_000_000usize;
        let ms = best(3, || par(cpus, cpus, Split::Equal, |t, _| {
            let (mut tab, mut g) = (Table::<u64>::new(2 << b, 0), Rng(t as u64));
            (0..1u64 << b).for_each(|k| tab.add(k, 1));
            let at = std::time::Instant::now();
            for _ in 0..per { tab.add(g.next() >> (64 - b), 1) }
            std::hint::black_box(&tab);
            at.elapsed().as_secs_f64()
        }).into_iter().sum::<f64>() / cpus as f64).2 / per as f64 * 1e9;
        costs.push((1usize << b, ms));
    }
    println!("   {}", costs.iter().map(|(g, n)| format!("{}K: {n:.1}", g >> 10)).collect::<Vec<_>>().join(" | "));
    let base = costs[0].1;
    rec.push(("local_groups", costs.iter().rev().find(|x| x.1 <= base * 1.5).unwrap().0.to_string()));

    // 6. partitions for a GROUP BY with many groups
    let n = mem.min(((avail / 12) / 16) as usize).min(32 << 20);
    println!("\n6. GROUP BY with {:.0}M rows and up to {:.0}M groups, by number of partitions", n as f64 / 1e6, n as f64 / 5e6);
    let keys: Vec<u64> = big[..n].iter().map(|&x| (x as u64) % (n as u64 / 5)).collect();
    let mut parts = vec![];
    for bits in 5..=12u32 {
        let mut b = bufs::<u64>(cpus, bits);
        let (ms, _, _) = best(4, || group_top(cpus, n, bits, false, &mut b, |i| Some(keys[i])).0);
        parts.push((1usize << bits, ms));
    }
    println!("   {}", parts.iter().map(|(p, m)| format!("{p}: {m:.0} ms")).collect::<Vec<_>>().join(" | "));
    let bp = parts.iter().map(|x| x.1).fold(f64::MAX, f64::min);
    rec.push(("partitions", parts.iter().find(|x| x.1 <= bp * 1.03).unwrap().0.to_string()));
    rec.push(("group_memory_mb", (total / 4 >> 20).to_string()));

    println!("\nSuggested settings for this machine (measured in {:.0} s)", start.elapsed().as_secs_f64());
    println!("{{{}}}", rec.iter().map(|(k, v)| if v.parse::<u64>().is_ok() { format!("\"{k}\":{v}") } else { format!("\"{k}\":\"{v}\"") }).collect::<Vec<_>>().join(","));
}
