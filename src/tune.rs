// `speedydb tune`: measures this machine and saves the engine settings that are faster on it.
//
// Settings change speed, never answers. Without a file the defaults below apply, and a measured
// value replaces a default only if it is clearly faster twice (`GAIN`) and slows none of the
// test queries (`LOSS`). The queries run through the engine itself on generated data; user data
// is not read. The file is plain `name = value` lines, may be edited, and is ignored when the
// CPU or its core count is not the one it was made on.
//
// File: SPEEDYDB_SETTINGS (a path, or `off`), else `.speedydb/settings.conf` in the home
// directory. Single values: SPEEDYDB_LOCAL_GROUPS, SPEEDYDB_PARTITIONS, SPEEDYDB_THREADS.

use crate::catalog::Role;
use crate::sql::SqlEngine;
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::MemTable;
use rayon::prelude::*;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

/// Bytes of one core's own cache (L2), from the system (Linux sysfs); 512 KB when it does not
/// say. Tables meant to stay in that cache are sized from it, so a laptop core with 2 MB of L2
/// gets bigger pieces than this PC's 512 KB.
pub fn l2_bytes() -> usize {
    static B: OnceLock<usize> = OnceLock::new();
    *B.get_or_init(|| {
        let read = || -> Option<usize> {
            for i in 0..8 {
                let d = format!("/sys/devices/system/cpu/cpu0/cache/index{i}");
                let level = std::fs::read_to_string(format!("{d}/level")).ok()?;
                let kind = std::fs::read_to_string(format!("{d}/type")).unwrap_or_default();
                if level.trim() == "2" && kind.trim() != "Instruction" {
                    let s = std::fs::read_to_string(format!("{d}/size")).ok()?;
                    let s = s.trim();
                    let (n, mul) = match s.strip_suffix('K') {
                        Some(n) => (n, 1 << 10),
                        None => match s.strip_suffix('M') {
                            Some(n) => (n, 1 << 20),
                            None => (s, 1),
                        },
                    };
                    return n.parse::<usize>().ok().map(|v| v * mul);
                }
            }
            None
        };
        read().filter(|&b| (128 << 10..=64 << 20).contains(&b)).unwrap_or(512 << 10)
    })
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Settings {
    /// Groups a thread keeps in its own table before it spreads them over partitions.
    pub local_groups: usize,
    /// Partitions of a GROUP BY with many groups (a power of two).
    pub partitions: usize,
    /// Threads one query uses (None: every logical CPU).
    pub threads: Option<usize>,
}

pub const DEFAULTS: Settings = Settings { local_groups: 16 * 1024, partitions: 512, threads: None };

impl Settings {
    /// Sets `name`; false for an unknown name or a value out of range (the old value stays).
    fn set(&mut self, name: &str, value: &str) -> bool {
        let Ok(v) = value.trim().parse::<usize>() else { return false };
        match name.trim() {
            "local_groups" if (1024..=1 << 22).contains(&v) => self.local_groups = v,
            "partitions" if v.is_power_of_two() && (2..=8192).contains(&v) => self.partitions = v,
            "threads" if (1..=1024).contains(&v) => self.threads = Some(v),
            _ => return false,
        }
        true
    }
    fn lines(&self) -> String {
        let mut s = format!("local_groups = {}\npartitions = {}\n", self.local_groups, self.partitions);
        if let Some(t) = self.threads {
            s += &format!("threads = {t}\n");
        }
        s
    }
}

fn cpus() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

fn cpu_name() -> String {
    #[cfg(target_os = "linux")]
    if let Some(n) = std::fs::read_to_string("/proc/cpuinfo").ok().and_then(|s| s.lines().find(|l| l.starts_with("model name")).and_then(|l| Some(l.split_once(':')?.1.trim().to_string()))) {
        return n;
    }
    std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_else(|_| std::env::consts::ARCH.into())
}

pub fn path() -> Option<PathBuf> {
    match std::env::var("SPEEDYDB_SETTINGS") {
        Ok(p) if p.eq_ignore_ascii_case("off") => None,
        Ok(p) if !p.is_empty() => Some(p.into()),
        _ => Some(PathBuf::from(std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"))?).join(".speedydb").join("settings.conf")),
    }
}

/// Reads a settings file's text for a machine; Err: why it is not used at all.
fn parse(text: &str, cpus: usize, cpu: &str) -> Result<(Settings, Vec<String>), String> {
    let (mut s, mut bad, mut made) = (DEFAULTS, Vec::new(), HashMap::new());
    for l in text.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with('#')) {
        match l.split_once('=') {
            Some((k, v)) if matches!(k.trim(), "cpu" | "cpus") => {
                made.insert(k.trim().to_string(), v.trim().to_string());
            }
            Some((k, v)) if s.set(k, v) => {}
            _ => bad.push(l.to_string()),
        }
    }
    let same = made.get("cpus").is_none_or(|v| *v == cpus.to_string()) && made.get("cpu").is_none_or(|v| v == cpu);
    if same { Ok((s, bad)) } else { Err("made on another CPU or core count".into()) }
}

struct Loaded {
    settings: Settings,
    /// For the user, at server start.
    note: Option<String>,
}

fn loaded() -> &'static Loaded {
    static L: OnceLock<Loaded> = OnceLock::new();
    L.get_or_init(|| {
        let (mut s, mut note) = (DEFAULTS, None);
        if let Some(p) = path() {
            match std::fs::read_to_string(&p).map(|t| parse(&t, cpus(), &cpu_name())) {
                Ok(Ok((x, bad))) => {
                    s = x;
                    if !bad.is_empty() {
                        note = Some(format!("{}: ignored {}", p.display(), bad.join("; ")));
                    }
                }
                Ok(Err(why)) => note = Some(format!("{} was {why}; using the defaults. Run `speedydb tune` again.", p.display())),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => note = Some("Not tuned for this machine yet: `speedydb tune` tests it in about a minute.".into()),
                Err(e) => note = Some(format!("{}: {e}; using the defaults.", p.display())),
            }
        }
        for (var, name) in [("SPEEDYDB_LOCAL_GROUPS", "local_groups"), ("SPEEDYDB_PARTITIONS", "partitions"), ("SPEEDYDB_THREADS", "threads")] {
            if let Ok(v) = std::env::var(var)
                && !s.set(name, &v)
            {
                note = Some(format!("{var}={v} is out of range and was ignored"));
            }
        }
        Loaded { settings: s, note }
    })
}

pub fn settings() -> Settings {
    loaded().settings
}

/// One line for the server's start, if there is something to say.
pub fn note() -> Option<&'static str> {
    loaded().note.as_deref()
}

// ---- the machine ----------------------------------------------------------------------------

/// Some(false): running on battery.
fn on_mains() -> Option<bool> {
    #[cfg(windows)]
    {
        // SYSTEM_POWER_STATUS from winbase.h
        #[repr(C)]
        #[derive(Default)]
        struct Power {
            ac: u8,
            rest: [u8; 3],
            life: [u32; 2],
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetSystemPowerStatus(p: *mut Power) -> i32;
        }
        let mut p = Power::default();
        // SAFETY: `p` is a writable SYSTEM_POWER_STATUS (12 bytes).
        let ok = unsafe { GetSystemPowerStatus(&mut p) };
        return (ok != 0 && p.ac < 2).then_some(p.ac == 1);
    }
    #[cfg(not(windows))]
    {
        let read = |p: PathBuf| std::fs::read_to_string(p).map(|s| s.trim().to_string()).unwrap_or_default();
        let mains: Vec<bool> = std::fs::read_dir("/sys/class/power_supply").ok()?.flatten().filter(|d| read(d.path().join("type")) == "Mains").map(|d| read(d.path().join("online")) == "1").collect();
        (!mains.is_empty()).then(|| mains.contains(&true))
    }
}

/// Reading memory, GB/s, with `threads` threads.
fn memory_speed(data: &[i64], threads: usize) -> f64 {
    let ms = (0..4)
        .map(|_| {
            let (t, at) = (Instant::now(), AtomicUsize::new(0));
            std::thread::scope(|s| {
                for _ in 0..threads {
                    s.spawn(|| {
                        let mut x = 0i64;
                        while let Some(c) = data.chunks(1 << 16).nth(at.fetch_add(1, Ordering::Relaxed)) {
                            x = c.iter().fold(x, |a, &b| a.wrapping_add(b));
                        }
                        std::hint::black_box(x)
                    });
                }
            });
            t.elapsed().as_secs_f64()
        })
        .fold(f64::MAX, f64::min);
    std::mem::size_of_val(data) as f64 / ms / 1e9
}

/// Reading a 256 MB file in `dir` past the system's cache, MB/s. The file is removed.
fn disk_speed(dir: &Path) -> std::io::Result<f64> {
    use std::io::{Read, Write};
    const PIECE: usize = 4 << 20;
    #[repr(C, align(4096))]
    #[derive(Clone, Copy)]
    struct Page([u8; 4096]);
    struct Remove(PathBuf);
    impl Drop for Remove {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let mut buf = vec![Page([0x5a; 4096]); PIECE / 4096];
    // SAFETY: Page is plain bytes; the slice covers exactly the vector's memory.
    let bytes = unsafe { std::slice::from_raw_parts_mut(buf.as_mut_ptr() as *mut u8, PIECE) };
    // not all zeros or one value: some drives compress
    let mut x = 88172645463325252u64;
    for b in bytes.chunks_exact_mut(8) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        b.copy_from_slice(&x.to_le_bytes());
    }
    let f = Remove(dir.join(format!("speedydb-tune-{}.tmp", std::process::id())));
    let mut w = std::fs::OpenOptions::new().write(true).create_new(true).open(&f.0)?;
    for _ in 0..64 {
        w.write_all(bytes)?;
    }
    w.sync_all()?;
    drop(w);
    let mut o = std::fs::OpenOptions::new();
    o.read(true);
    #[cfg(windows)]
    std::os::windows::fs::OpenOptionsExt::custom_flags(&mut o, 0x2000_0000); // FILE_FLAG_NO_BUFFERING
    #[cfg(target_os = "linux")]
    std::os::unix::fs::OpenOptionsExt::custom_flags(&mut o, libc::O_DIRECT);
    let mut r = o.open(&f.0)?;
    let (t, mut n) = (Instant::now(), 0usize);
    loop {
        match r.read(bytes)? {
            0 => break,
            k => n += k,
        }
    }
    Ok(n as f64 / t.elapsed().as_secs_f64() / 1e6)
}

// ---- choosing settings ----------------------------------------------------------------------

/// How much faster a value must be, over all test queries, to replace the default.
const GAIN: f64 = 1.10;
/// No single test query may get slower than this.
const LOSS: f64 = 1.05;

const QUERIES: [(&str, &str); 3] = [
    ("many groups", "SELECT many, COUNT(*) AS c FROM t GROUP BY many ORDER BY c DESC, many LIMIT 10"),
    ("50,000 groups", "SELECT mid, COUNT(*) AS c, SUM(v) AS s FROM t GROUP BY mid ORDER BY c DESC, mid LIMIT 10"),
    ("3,000 groups", "SELECT few, COUNT(*) AS c, SUM(v) AS s FROM t GROUP BY few ORDER BY c DESC, few LIMIT 10"),
];

struct Bench {
    engine: SqlEngine,
    answers: Vec<Option<String>>,
}

impl Bench {
    fn new(rows: usize) -> Result<Self, String> {
        let engine = SqlEngine::new(None)?;
        let schema = Arc::new(Schema::new(["many", "mid", "few", "v"].map(|n| Field::new(n, DataType::Int64, false)).to_vec()));
        let mix = |i: usize, salt: u64| {
            let mut z = (i as u64 ^ salt).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB) >> 8
        };
        let batches: Vec<RecordBatch> = (0..rows.div_ceil(8192))
            .into_par_iter()
            .map(|b| {
                let col = |salt: u64, of: u64| Arc::new(Int64Array::from_iter_values((b * 8192..((b + 1) * 8192).min(rows)).map(|i| (mix(i, salt) % of) as i64))) as _;
                RecordBatch::try_new(schema.clone(), vec![col(1, (rows as u64 / 5).max(1)), col(2, 50_000), col(3, 3_000), col(4, 1000)]).map_err(|e| e.to_string())
            })
            .collect::<Result<_, _>>()?;
        // one table per thread count: an input thread per partition of the table
        for t in thread_choices() {
            let per = batches.len().div_ceil(t).max(1);
            engine.register_provider(&format!("t{t}"), Arc::new(MemTable::try_new(schema.clone(), batches.chunks(per).map(|c| c.to_vec()).collect()).map_err(|e| e.to_string())?))?;
        }
        Ok(Bench { engine, answers: vec![None; QUERIES.len()] })
    }

    /// Each query once, in ms.
    fn round(&mut self, s: Settings) -> Result<Vec<f64>, String> {
        self.engine.intgroup.local_groups.store(s.local_groups, Ordering::Relaxed);
        self.engine.intgroup.partitions.store(s.partitions, Ordering::Relaxed);
        let t = s.threads.unwrap_or_else(cpus);
        self.engine.set_threads(t);
        let mut ms = Vec::new();
        for (i, (_, q)) in QUERIES.iter().enumerate() {
            let q = q.replace(" t ", &format!(" t{t} "));
            let at = Instant::now();
            let out = self.engine.execute(&q, Role::Reader).map_err(|e| e.to_string())?;
            ms.push(at.elapsed().as_secs_f64() * 1e3);
            // settings must never change an answer
            let mut j = crate::sql::to_json(&out)?;
            j.truncate(j.find("\"fast_path").unwrap_or(j.len()));
            if self.answers[i].get_or_insert_with(|| j.clone()) != &j {
                return Err(format!("internal error: settings changed the answer of {q}"));
            }
        }
        Ok(ms)
    }

    /// Best time of each query for each choice; choices take turns, so a slow moment hits all,
    /// and each round starts at the next choice, so going first (or right after another
    /// setting) favours none of them.
    fn compare(&mut self, choices: &[Settings], rounds: usize) -> Result<Vec<Vec<f64>>, String> {
        let mut best = vec![vec![f64::MAX; QUERIES.len()]; choices.len()];
        for r in 0..rounds {
            for k in 0..choices.len() {
                let i = (r + k) % choices.len();
                for (x, y) in best[i].iter_mut().zip(self.round(choices[i])?) {
                    *x = x.min(y);
                }
            }
        }
        Ok(best)
    }
}

/// Speed of `new` against `old`: the geometric mean over the queries, and the worst query.
fn speedup(old: &[f64], new: &[f64]) -> (f64, f64) {
    let r: Vec<f64> = old.iter().zip(new).map(|(a, b)| a / b).collect();
    ((r.iter().map(|x| x.ln()).sum::<f64>() / r.len() as f64).exp(), r.iter().copied().fold(f64::MAX, f64::min))
}

fn better(old: &[f64], new: &[f64]) -> bool {
    let (mean, worst) = speedup(old, new);
    mean >= GAIN && worst >= 1.0 / LOSS
}

fn thread_choices() -> Vec<usize> {
    let n = cpus();
    let mut v = vec![n, (n * 3).div_ceil(4), n.div_ceil(2)];
    v.dedup();
    v
}

pub fn run(args: &[String]) -> Result<(), String> {
    const USAGE: &str = "usage: speedydb tune [--dry-run] [--data-dir <dir>]   (--dry-run: measure, save nothing; --data-dir: where to test the disk)";
    let (mut dry, mut dir) = (false, std::env::temp_dir());
    let mut a = args.iter();
    while let Some(x) = a.next() {
        match x.as_str() {
            "--dry-run" => dry = true,
            "--data-dir" => dir = a.next().ok_or(USAGE)?.into(),
            _ => return Err(USAGE.into()),
        }
    }
    let start = Instant::now();
    let mem = crate::gtable::budget::ram_bytes();
    println!("{} ({} threads), {:.1} GB memory", cpu_name(), cpus(), mem as f64 / (1u64 << 30) as f64);
    if on_mains() == Some(false) {
        println!("Warning: running on battery. Plug in and run this again for reliable results.");
    }
    let data: Vec<i64> = (0..(mem / 64).clamp(16 << 20, 512 << 20) / 8).map(|i| i as i64).collect();
    println!("Memory: {:.0} GB/s with one thread, {:.0} GB/s with all", memory_speed(&data, 1), memory_speed(&data, cpus()));
    drop(data);
    match disk_speed(&dir) {
        Ok(s) => println!("Disk ({}): reads {s:.0} MB/s", dir.display()),
        Err(e) => println!("Disk ({}): not measured ({e})", dir.display()),
    }

    // 32 bytes a row in the table, up to ~70 more while grouping
    let rows = (crate::gtable::budget::budget().cap() / 160).clamp(1 << 20, 16 << 20);
    println!("\nTrying settings on {:.0}M generated rows...", rows as f64 / 1e6);
    let mut b = Bench::new(rows)?;
    b.round(DEFAULTS)?; // warm up
    let noise = {
        let (x, y) = (b.compare(&[DEFAULTS], 2)?, b.compare(&[DEFAULTS], 2)?);
        speedup(&x[0], &y[0]).0
    };
    let steady = (0.8..1.25).contains(&noise);
    let mut now = DEFAULTS;
    let knobs: [(&str, Vec<usize>, fn(&mut Settings, usize)); 3] = [
        ("local_groups", vec![4096, 8192, 16384, 32768, 65536, 131072], |s, v| s.local_groups = v),
        ("partitions", vec![64, 128, 256, 512, 1024, 2048], |s, v| s.partitions = v),
        ("threads", thread_choices(), |s, v| s.threads = (v != cpus()).then_some(v)),
    ];
    for (name, values, set) in knobs {
        let mut choices = vec![now];
        for v in &values {
            let mut s = now;
            set(&mut s, *v);
            if s != now {
                choices.push(s);
            }
        }
        let ms = b.compare(&choices, 4)?;
        let mut line = Vec::new();
        let mut pick = 0;
        for i in 1..choices.len() {
            let (mean, _) = speedup(&ms[0], &ms[i]);
            let c = choices[i];
            let v = match name { "local_groups" => c.local_groups, "partitions" => c.partitions, _ => c.threads.unwrap_or_else(cpus) };
            line.push(format!("{v}: {:+.0}%", (mean - 1.0) * 100.0));
            if better(&ms[0], &ms[i]) && speedup(&ms[0], &ms[i]).0 > speedup(&ms[0], &ms[pick]).0 {
                pick = i;
            }
        }
        println!("  {name:13} speed against the current choice: {}", line.join(", "));
        // say why the fastest on average was not taken
        let top = (1..choices.len()).max_by(|&a, &b| speedup(&ms[0], &ms[a]).0.total_cmp(&speedup(&ms[0], &ms[b]).0));
        if let Some(t) = top.filter(|&t| t != pick && speedup(&ms[0], &ms[t]).0 >= GAIN) {
            let (_, worst) = speedup(&ms[0], &ms[t]);
            println!("  {:13} (the fastest on average made one query {:.0}% slower: more than {:.0}% is not taken)", "", (1.0 / worst - 1.0) * 100.0, (LOSS - 1.0) * 100.0);
        }
        // the winner has to win again
        if pick > 0 {
            let again = b.compare(&[now, choices[pick]], 5)?;
            let (mean, worst) = speedup(&again[0], &again[1]);
            if better(&again[0], &again[1]) {
                now = choices[pick];
            } else {
                println!("  {:13} (the winner did not win again: {:+.0}% on average, worst query {:+.0}%; kept)", "", (mean - 1.0) * 100.0, (worst - 1.0) * 100.0);
            }
        }
    }
    if !steady {
        println!("\nThe same work took {:.0}% more or less time from one moment to the next: the machine is busy. Keeping the defaults; try again when it is idle.", (noise.max(1.0 / noise) - 1.0) * 100.0);
        now = DEFAULTS;
    } else if now == DEFAULTS {
        println!("\nThe defaults are right for this machine: nothing was at least {:.0}% faster without making a query more than {:.0}% slower.", (GAIN - 1.0) * 100.0, (LOSS - 1.0) * 100.0);
    } else {
        let ms = b.compare(&[DEFAULTS, now], 4)?;
        println!("\nChosen settings against the defaults:");
        for (i, (q, _)) in QUERIES.iter().enumerate() {
            println!("  {q:14} {:7.0} -> {:.0} ms", ms[0][i], ms[1][i]);
        }
        if !better(&ms[0], &ms[1]) {
            println!("  Not clearly faster together; keeping the defaults.");
            now = DEFAULTS;
        }
    }
    let text = format!("# Written by `speedydb tune`. Changes speed only, never answers. Edit or delete freely.\ncpu = {}\ncpus = {}\n{}", cpu_name(), cpus(), now.lines());
    println!("\n{}", now.lines().trim_end());
    match path() {
        Some(p) if !dry => {
            if let Some(d) = p.parent() {
                std::fs::create_dir_all(d).map_err(|e| format!("{}: {e}", d.display()))?;
            }
            std::fs::write(&p, text).map_err(|e| format!("{}: {e}", p.display()))?;
            println!("Saved to {} in {:.0} s. Restart a running server to use it.", p.display(), start.elapsed().as_secs_f64());
        }
        _ => println!("Not saved ({:.0} s).", start.elapsed().as_secs_f64()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_file_is_checked() {
        let (s, bad) = parse("# x\ncpu = A b\ncpus = 4\nlocal_groups = 65536\npartitions = 128\nthreads = 3\n", 4, "A b").unwrap();
        assert_eq!((s, bad.len()), (Settings { local_groups: 65536, partitions: 128, threads: Some(3) }, 0));
        // out of range, not a number, unknown: the default stays and the line is reported
        let (s, bad) = parse("partitions = 100\nlocal_groups = -5\nthreads = 0\nfoo = 1\nnonsense", 4, "A").unwrap();
        assert_eq!((s, bad.len()), (DEFAULTS, 5));
        // another machine
        assert!(parse("cpu = A\ncpus = 8\npartitions = 128", 4, "A").is_err());
        assert!(parse("cpu = B\ncpus = 4\npartitions = 128", 4, "A").is_err());
        // what is written is read back
        let s = Settings { local_groups: 4096, partitions: 1024, threads: Some(7) };
        assert_eq!(parse(&s.lines(), 1, "").unwrap().0, s);
    }

    #[test]
    fn a_setting_must_win_clearly_and_hurt_nothing() {
        let old = [100.0, 50.0, 20.0];
        assert!(better(&old, &[80.0, 40.0, 16.0]));
        assert!(!better(&old, &[95.0, 48.0, 19.0]));
        assert!(!better(&old, &[40.0, 25.0, 22.0]), "one query 10% slower");
    }

    #[test]
    fn every_setting_gives_the_same_answers() {
        let _alone = crate::sql::intgroup::TESTING.lock().unwrap_or_else(|e| e.into_inner());
        let mut b = Bench::new(300_000).unwrap();
        b.engine.intgroup.min_rows.store(0, Ordering::Relaxed);
        for (local_groups, partitions, threads) in [(16384, 512, None), (1024, 2, None), (1024, 8192, Some(thread_choices()[0])), (1 << 22, 64, thread_choices().last().copied())] {
            b.round(Settings { local_groups, partitions, threads }).unwrap();
        }
    }
}
