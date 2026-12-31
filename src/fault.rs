// Fault injection for the durability tests (tests/fault_test.py). Off unless set:
//
//   SPEEDYDB_CRASH_AT=point[:n][,point[:n]..]  abort the process the n-th time (default 1st)
//                                              execution reaches `crash(point)`
//   SPEEDYDB_FAIL_AT=point[:n][,..]            `fail(point)` returns true the n-th time, as
//                                              if that I/O step had failed (EIO, ENOSPC)
//
// An abort skips destructors and buffered output, like SIGKILL, but at an exact step: between
// writing a part and its MANIFEST, between the MANIFEST and pruning the WAL, and so on.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

fn parse(var: &str) -> HashMap<String, u64> {
    std::env::var(var)
        .unwrap_or_default()
        .split(',')
        .filter(|s| !s.trim().is_empty())
        .map(|s| match s.trim().split_once(':') {
            Some((p, n)) => (p.to_string(), n.parse().unwrap_or(1)),
            None => (s.trim().to_string(), 1),
        })
        .collect()
}

struct Faults {
    crash: HashMap<String, u64>,
    fail: HashMap<String, u64>,
    hits: Mutex<HashMap<String, u64>>,
}

fn faults() -> &'static Faults {
    static F: OnceLock<Faults> = OnceLock::new();
    F.get_or_init(|| Faults { crash: parse("SPEEDYDB_CRASH_AT"), fail: parse("SPEEDYDB_FAIL_AT"), hits: Mutex::new(HashMap::new()) })
}

fn hit(point: &str) -> u64 {
    let mut h = faults().hits.lock().unwrap();
    let n = h.entry(point.to_string()).or_insert(0);
    *n += 1;
    *n
}

/// Ends the process at once. On Windows not by `abort`: that waits for the system's error report,
/// up to 40 s in which the process still holds its files and ports.
fn die() -> ! {
    #[cfg(windows)]
    {
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetCurrentProcess() -> *mut std::ffi::c_void;
            fn TerminateProcess(process: *mut std::ffi::c_void, code: u32) -> i32;
        }
        // SAFETY: the pseudo handle of this process is always valid
        unsafe { TerminateProcess(GetCurrentProcess(), 3) };
    }
    std::process::abort()
}

/// Aborts the process here if SPEEDYDB_CRASH_AT names this point (on its n-th visit).
#[inline]
pub fn crash(point: &str) {
    let f = faults();
    if f.crash.is_empty() {
        return;
    }
    if let Some(&n) = f.crash.get(point) {
        if hit(point) == n {
            eprintln!("fault: crash at {point}");
            die();
        }
    }
}

/// Tests: points that fail every time until cleared (process-wide; use names only one test uses).
#[cfg(test)]
fn forced() -> &'static Mutex<std::collections::HashSet<String>> {
    static F: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    F.get_or_init(|| Mutex::new(Default::default()))
}

#[cfg(test)]
pub fn set_failing(point: &str, on: bool) {
    let mut f = forced().lock().unwrap();
    if on {
        f.insert(point.to_string());
    } else {
        f.remove(point);
    }
}

/// Whether this I/O step should fail now (SPEEDYDB_FAIL_AT, on its n-th visit).
#[inline]
pub fn fail(point: &str) -> bool {
    #[cfg(test)]
    if forced().lock().unwrap().contains(point) {
        return true;
    }
    let f = faults();
    if f.fail.is_empty() {
        return false;
    }
    match f.fail.get(point) {
        Some(&n) if hit(point) == n => {
            eprintln!("fault: injected failure at {point}");
            true
        }
        _ => false,
    }
}
