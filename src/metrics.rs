// SpeedyDB — request metrics for `GET /metrics` and the dashboard's debug panel.
//
// Per endpoint: request count, errors (status >= 400), and a latency histogram with four
// buckets per power of two of microseconds (percentiles within ~19%). Kept since the server
// started, plus a ring of the slowest recent requests, so a recorded demo can be reviewed after
// the fact. Recording is one short mutex section per request.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const BUCKETS: usize = 256;
/// Requests at least this slow are kept in the slow-request ring.
pub const SLOW_MS: f64 = 100.0;
const SLOW_RING: usize = 32;
/// Endpoints reported by name; anything else is counted as "other".
const ENDPOINTS: &[&str] = &["/", "/dashboard", "/health", "/viewport", "/find", "/brush", "/sql", "/ingest", "/metrics"];

#[inline]
fn bucket(us: u64) -> usize {
    if us < 4 {
        return us as usize;
    }
    let b = 63 - us.leading_zeros() as u64; // floor(log2)
    let sub = (us >> (b - 2)) & 3;
    (((b - 1) * 4 + sub) as usize).min(BUCKETS - 1)
}

/// Smallest microsecond value that falls in bucket `i`.
fn bucket_floor(i: usize) -> u64 {
    if i < 4 {
        return i as u64;
    }
    let b = (i / 4 + 1) as u64;
    (4 + (i % 4) as u64) << (b - 2)
}

#[derive(Clone)]
struct Stats {
    count: u64,
    errors: u64,
    sum_us: u64,
    max_us: u64,
    hist: [u32; BUCKETS],
}

impl Default for Stats {
    fn default() -> Self {
        Self { count: 0, errors: 0, sum_us: 0, max_us: 0, hist: [0; BUCKETS] }
    }
}

impl Stats {
    /// Upper edge of the bucket holding the q-quantile, in ms (capped at the observed max).
    fn quantile_ms(&self, q: f64) -> f64 {
        if self.count == 0 {
            return 0.0;
        }
        let rank = ((self.count as f64) * q).ceil().max(1.0) as u64;
        let mut seen = 0u64;
        for (i, &c) in self.hist.iter().enumerate() {
            seen += c as u64;
            if seen >= rank {
                let upper = if i + 1 < BUCKETS { bucket_floor(i + 1) } else { u64::MAX };
                return upper.min(self.max_us) as f64 / 1000.0;
            }
        }
        self.max_us as f64 / 1000.0
    }
}

struct Slow {
    at_s: f64,
    endpoint: String,
    query: String,
    status: u16,
    ms: f64,
}

pub struct Metrics {
    started: Instant,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    by_endpoint: HashMap<&'static str, Stats>,
    slow: Vec<Slow>, // ring, oldest overwritten
    slow_next: usize,
    ingest_rows: u64,
    ingest_batches: u64,
}

impl Default for Metrics {
    fn default() -> Self {
        Self { started: Instant::now(), inner: Mutex::new(Inner::default()) }
    }
}

impl Metrics {
    pub fn record(&self, path: &str, query: &str, status: u16, took: Duration) {
        let endpoint = ENDPOINTS.iter().copied().find(|e| *e == path).unwrap_or("other");
        let us = took.as_micros().min(u64::MAX as u128) as u64;
        let at_s = self.started.elapsed().as_secs_f64();
        let mut g = self.inner.lock().unwrap();
        let st = g.by_endpoint.entry(endpoint).or_default();
        st.count += 1;
        st.errors += (status >= 400) as u64;
        st.sum_us += us;
        st.max_us = st.max_us.max(us);
        st.hist[bucket(us)] += 1;
        let ms = us as f64 / 1000.0;
        if ms >= SLOW_MS {
            // Query strings carry no secrets here (tokens travel in headers), but keep them short.
            let entry = Slow { at_s, endpoint: endpoint.to_string(), query: query.chars().take(120).collect(), status, ms };
            if g.slow.len() < SLOW_RING {
                g.slow.push(entry);
            } else {
                let i = g.slow_next;
                g.slow[i] = entry;
            }
            g.slow_next = (g.slow_next + 1) % SLOW_RING;
        }
    }

    pub fn record_ingest(&self, rows: usize) {
        let mut g = self.inner.lock().unwrap();
        g.ingest_rows += rows as u64;
        g.ingest_batches += 1;
    }

    /// The `/metrics` body. `extra` is spliced in as additional top-level fields.
    pub fn to_json(&self, extra: &str) -> String {
        let g = self.inner.lock().unwrap();
        let up = self.started.elapsed().as_secs_f64();
        let mut eps: Vec<(&&str, &Stats)> = g.by_endpoint.iter().collect();
        eps.sort_by(|a, b| b.1.count.cmp(&a.1.count));
        let eps: Vec<String> = eps
            .iter()
            .map(|(name, st)| {
                format!(
                    "{{\"endpoint\":\"{name}\",\"count\":{},\"errors\":{},\"mean_ms\":{:.3},\"p50_ms\":{:.3},\"p95_ms\":{:.3},\"p99_ms\":{:.3},\"max_ms\":{:.3}}}",
                    st.count,
                    st.errors,
                    st.sum_us as f64 / st.count.max(1) as f64 / 1000.0,
                    st.quantile_ms(0.50),
                    st.quantile_ms(0.95),
                    st.quantile_ms(0.99),
                    st.max_us as f64 / 1000.0
                )
            })
            .collect();
        let mut slow: Vec<&Slow> = g.slow.iter().collect();
        slow.sort_by(|a, b| b.at_s.total_cmp(&a.at_s)); // newest first
        let slow: Vec<String> = slow
            .iter()
            .map(|s| {
                format!(
                    "{{\"at_s\":{:.1},\"endpoint\":\"{}\",\"query\":\"{}\",\"status\":{},\"ms\":{:.1}}}",
                    s.at_s,
                    s.endpoint,
                    crate::server::json_escape(&s.query),
                    s.status,
                    s.ms
                )
            })
            .collect();
        #[cfg(feature = "gpu")]
        let extra = &format!("\"gpu\":{},{extra}", crate::gpu::metrics_json());
        format!(
            "{{\"uptime_s\":{up:.1},\"slow_threshold_ms\":{SLOW_MS},\"ingest\":{{\"rows\":{},\"batches\":{},\"mean_rows_per_s\":{:.0}}},{extra}\"endpoints\":[{}],\"slow_requests\":[{}]}}",
            g.ingest_rows,
            g.ingest_batches,
            g.ingest_rows as f64 / up.max(1e-9),
            eps.join(","),
            slow.join(",")
        )
    }
}

/// Resident and peak memory of this process in MB: `/proc/self/status` (VmRSS, VmHWM) on
/// Linux, the working set and its peak on Windows; `None` elsewhere.
#[cfg(target_os = "linux")]
pub fn process_memory_mb() -> Option<(u64, u64)> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    let kb = |name: &str| {
        s.lines()
            .find(|l| l.starts_with(name))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse::<u64>().ok())
    };
    Some((kb("VmRSS:")? / 1024, kb("VmHWM:")? / 1024))
}

#[cfg(windows)]
pub fn process_memory_mb() -> Option<(u64, u64)> {
    // PROCESS_MEMORY_COUNTERS from psapi.h; K32GetProcessMemoryInfo lives in kernel32 (Windows 7+).
    #[repr(C)]
    #[derive(Default)]
    struct Counters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut std::ffi::c_void;
        fn K32GetProcessMemoryInfo(process: *mut std::ffi::c_void, counters: *mut Counters, cb: u32) -> i32;
    }
    let mut c = Counters { cb: std::mem::size_of::<Counters>() as u32, ..Default::default() };
    // SAFETY: GetCurrentProcess returns a pseudo-handle; `c` is a correctly sized, writable struct.
    let ok = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut c, c.cb) };
    (ok != 0).then(|| ((c.working_set_size >> 20) as u64, (c.peak_working_set_size >> 20) as u64))
}

#[cfg(not(any(target_os = "linux", windows)))]
pub fn process_memory_mb() -> Option<(u64, u64)> {
    None
}

/// Memory this process can count on, in MB (Linux: MemTotal or the container's limit; Windows:
/// GlobalMemoryStatusEx).
#[cfg(target_os = "linux")]
pub fn total_memory_mb() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kb: u64 = s.lines().find(|l| l.starts_with("MemTotal:"))?.split_whitespace().nth(1)?.parse().ok()?;
    // a container may be allowed far less than the machine has (cgroup v2, then v1)
    let limit = ["/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"].iter().find_map(|p| std::fs::read_to_string(p).ok()?.trim().parse::<u64>().ok());
    Some((kb / 1024).min(limit.map_or(u64::MAX, |b| b >> 20)))
}

#[cfg(windows)]
pub fn total_memory_mb() -> Option<u64> {
    // MEMORYSTATUSEX from sysinfoapi.h.
    #[repr(C)]
    #[derive(Default)]
    struct Status {
        length: u32,
        memory_load: u32,
        total_phys: u64,
        avail_phys: u64,
        total_page_file: u64,
        avail_page_file: u64,
        total_virtual: u64,
        avail_virtual: u64,
        avail_extended_virtual: u64,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GlobalMemoryStatusEx(status: *mut Status) -> i32;
    }
    let mut st = Status { length: std::mem::size_of::<Status>() as u32, ..Default::default() };
    // SAFETY: `st` is a correctly sized, writable MEMORYSTATUSEX with `length` set.
    let ok = unsafe { GlobalMemoryStatusEx(&mut st) };
    (ok != 0).then(|| st.total_phys >> 20)
}

#[cfg(not(any(target_os = "linux", windows)))]
pub fn total_memory_mb() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn total_memory_is_detected() {
        if cfg!(any(target_os = "linux", windows)) {
            let mb = total_memory_mb().expect("total memory");
            assert!(mb > 256, "{mb} MB");
        }
    }

    #[test]
    fn buckets_are_monotonic_and_bounded() {
        let mut last = 0;
        for us in [0u64, 1, 3, 4, 5, 7, 8, 15, 16, 100, 1_000, 65_537, 10_000_000, u64::MAX] {
            let b = bucket(us);
            assert!(b >= last && b < BUCKETS, "{us} -> {b}");
            if us < 1 << 40 {
                assert!(bucket_floor(b) <= us && us < bucket_floor(b + 1), "{us} in [{}, {})", bucket_floor(b), bucket_floor(b + 1));
            }
            last = b;
        }
    }

    #[test]
    fn percentiles_and_slow_ring() {
        let m = Metrics::default();
        for i in 1..=100u64 {
            m.record("/viewport", "offset=0", 200, Duration::from_micros(i * 1000)); // 1..100 ms
        }
        m.record("/viewport", "x", 404, Duration::from_millis(1));
        m.record("/nope", "", 404, Duration::from_millis(1));
        let j = m.to_json("");
        assert!(j.contains("\"endpoint\":\"/viewport\",\"count\":101,\"errors\":1"), "{j}");
        assert!(j.contains("\"endpoint\":\"other\",\"count\":1,\"errors\":1"), "{j}");
        // p50 of 1..100 ms (plus one 1 ms) is ~50 ms; buckets are within ~19%.
        let p50: f64 = j.split("\"p50_ms\":").nth(1).unwrap().split(',').next().unwrap().parse().unwrap();
        assert!((45.0..=62.0).contains(&p50), "{p50}");
        // Exactly one request reached 100 ms.
        assert_eq!(j.matches("\"ms\":").count(), 1, "{j}");
    }
}
