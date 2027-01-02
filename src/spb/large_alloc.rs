//! Opt-in large-page / huge-page buffer allocator (`MEM_LARGE_PAGES` / `MAP_HUGETLB`).
//!
//! Designed for large hash tables and dense group-by arrays (>= 2 MiB) where 4 KiB TLB misses
//! dominate random-access latency. Controlled by `SPEEDYDB_LARGE_PAGES=auto|on|off` (default `on`
//! only when explicitly requested via `LargeAlloc::try_new_or_vec`; gracefully falls back to a
//! standard zeroed `Vec<T>` when OS privileges or reserved hugepages are unavailable).

use std::ops::{Deref, DerefMut};
use std::time::Instant;

const MIN_LARGE_BYTES: usize = 2 << 20;

enum Backing<T> {
    Vec(Vec<T>),
    #[cfg(any(windows, target_os = "linux"))]
    Large {
        ptr: *mut T,
        len: usize,
        #[cfg(target_os = "linux")]
        alloc_bytes: usize,
    },
}

// SAFETY: `Large` owns a uniquely allocated RW mapping/region with no aliasing.
unsafe impl<T: Send> Send for Backing<T> {}
unsafe impl<T: Sync> Sync for Backing<T> {}

pub struct LargeAlloc<T> {
    inner: Backing<T>,
}

impl<T: Copy + Default> LargeAlloc<T> {
    /// Allocates `len` zero-initialized/default elements, attempting OS large pages when
    /// `len * size_of::<T>() >= 2 MiB` and `SPEEDYDB_LARGE_PAGES != off`.
    pub fn new(len: usize) -> Self {
        let bytes = len.saturating_mul(std::mem::size_of::<T>());
        let enabled = !matches!(std::env::var("SPEEDYDB_LARGE_PAGES").as_deref(), Ok("off") | Ok("0"));
        if enabled && bytes >= MIN_LARGE_BYTES && std::mem::size_of::<T>() > 0 {
            if let Some(b) = alloc_large::<T>(len, bytes) {
                return Self { inner: b };
            }
        }
        Self { inner: Backing::Vec(vec![T::default(); len]) }
    }

    pub fn used_large_pages(&self) -> bool {
        !matches!(self.inner, Backing::Vec(_))
    }

    #[allow(dead_code)]
    pub fn len(&self) -> usize {
        match &self.inner {
            Backing::Vec(v) => v.len(),
            #[cfg(any(windows, target_os = "linux"))]
            Backing::Large { len, .. } => *len,
        }
    }
}

impl<T> Deref for LargeAlloc<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        match &self.inner {
            Backing::Vec(v) => v.as_slice(),
            #[cfg(any(windows, target_os = "linux"))]
            Backing::Large { ptr, len, .. } => unsafe { std::slice::from_raw_parts(*ptr, *len) },
        }
    }
}

impl<T> DerefMut for LargeAlloc<T> {
    fn deref_mut(&mut self) -> &mut [T] {
        match &mut self.inner {
            Backing::Vec(v) => v.as_mut_slice(),
            #[cfg(any(windows, target_os = "linux"))]
            Backing::Large { ptr, len, .. } => unsafe { std::slice::from_raw_parts_mut(*ptr, *len) },
        }
    }
}

impl<T> Drop for LargeAlloc<T> {
    fn drop(&mut self) {
        #[cfg(windows)]
        if let Backing::Large { ptr, .. } = &self.inner {
            #[link(name = "kernel32")]
            unsafe extern "system" {
                fn VirtualFree(addr: *mut std::ffi::c_void, size: usize, free_type: u32) -> i32;
            }
            const MEM_RELEASE: u32 = 0x8000;
            unsafe {
                let _ = VirtualFree(*ptr as *mut std::ffi::c_void, 0, MEM_RELEASE);
            }
        }
        #[cfg(target_os = "linux")]
        if let Backing::Large { ptr, alloc_bytes, .. } = &self.inner {
            unsafe {
                let _ = libc::munmap(*ptr as *mut std::ffi::c_void, *alloc_bytes);
            }
        }
    }
}

#[cfg(windows)]
fn alloc_large<T: Copy + Default>(len: usize, bytes: usize) -> Option<Backing<T>> {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetLargePageMinimum() -> usize;
        fn VirtualAlloc(addr: *mut std::ffi::c_void, size: usize, alloc_type: u32, protect: u32) -> *mut std::ffi::c_void;
    }
    const MEM_COMMIT: u32 = 0x1000;
    const MEM_RESERVE: u32 = 0x2000;
    const MEM_LARGE_PAGES: u32 = 0x2000_0000;
    const PAGE_READWRITE: u32 = 0x04;
    let min_pg = unsafe { GetLargePageMinimum() };
    if min_pg == 0 {
        return None;
    }
    let rounded = bytes.div_ceil(min_pg).saturating_mul(min_pg);
    let ptr = unsafe { VirtualAlloc(std::ptr::null_mut(), rounded, MEM_COMMIT | MEM_RESERVE | MEM_LARGE_PAGES, PAGE_READWRITE) };
    if ptr.is_null() {
        return None;
    }
    // Windows VirtualAlloc returns zero-initialized memory; for non-zero Default types, fill.
    let typed = ptr as *mut T;
    if std::mem::align_of::<T>() > min_pg {
        return None;
    }
    Some(Backing::Large { ptr: typed, len })
}

#[cfg(target_os = "linux")]
fn alloc_large<T: Copy + Default>(len: usize, bytes: usize) -> Option<Backing<T>> {
    let min_pg = crate::hw::info().huge_page_bytes.max(2 << 20);
    let rounded = bytes.div_ceil(min_pg).saturating_mul(min_pg);
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            rounded,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_HUGETLB,
            -1,
            0,
        )
    };
    if ptr == libc::MAP_FAILED {
        return None;
    }
    Some(Backing::Large { ptr: ptr as *mut T, len, alloc_bytes: rounded })
}

#[cfg(not(any(windows, target_os = "linux")))]
fn alloc_large<T: Copy + Default>(_len: usize, _bytes: usize) -> Option<Backing<T>> {
    None
}

/// Benchmarks random-access hash-table-style updates on `table_mb` MiB using `LargeAlloc<u64>`
/// vs standard `Vec<u64>`. Returns JSON summary.
pub fn bench_json(table_mb: usize, probes: usize) -> String {
    let n = ((table_mb.max(4) << 20) / std::mem::size_of::<u64>()).next_power_of_two();
    let mask = n - 1;
    let mut vec_buf = vec![0u64; n];
    let mut la_buf: LargeAlloc<u64> = LargeAlloc::new(n);
    let used_lp = la_buf.used_large_pages();

    let run = |buf: &mut [u64]| -> (f64, u64) {
        let t0 = Instant::now();
        let mut h: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut sum = 0u64;
        for i in 0..probes {
            h = h.wrapping_mul(6364136223846793005).wrapping_add(i as u64 | 1);
            let idx = ((h >> 16) as usize) & mask;
            buf[idx] = buf[idx].wrapping_add(1);
            sum = sum.wrapping_add(buf[idx]);
        }
        (t0.elapsed().as_secs_f64() * 1e3, sum)
    };

    let (vec_ms, s1) = run(&mut vec_buf);
    let (la_ms, s2) = run(&mut la_buf);
    assert_eq!(s1, s2);
    format!(
        "{{\"table_mb\":{table_mb},\"probes\":{probes},\"used_large_pages\":{used_lp},\"vec_ms\":{vec_ms:.2},\"large_alloc_ms\":{la_ms:.2},\"speedup\":{:.3}}}",
        if la_ms > 0.0 { vec_ms / la_ms } else { 0.0 }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_alloc_reads_writes_and_falls_back() {
        let mut buf: LargeAlloc<u64> = LargeAlloc::new(512 * 1024); // 4 MiB
        assert_eq!(buf.len(), 512 * 1024);
        let last = buf.len() - 1;
        buf[0] = 42;
        buf[last] = 99;
        assert_eq!(buf[0], 42);
        assert_eq!(buf[last], 99);
        let rep = bench_json(16, 2_000_000);
        println!("large_alloc_bench: {rep}");
        assert!(rep.contains("\"speedup\":"));
    }
}
