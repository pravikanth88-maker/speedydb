//! Async batched I/O capability probe and portable range reader (`src/spb/aio.rs`).
//!
//! Detects OS async-ring support at runtime with zero extra crates:
//!   - Linux: probes `SYS_io_uring_setup` (may be disabled by container seccomp policies).
//!   - Windows: dynamically loads `CreateIoRing` / `BuildIoRingReadFile` / `SubmitIoRing` /
//!     `PopIoRingCompletion` / `CloseIoRing` from `kernelbase.dll` (Windows 11 / Server 2022+).
//!
//! `read_ranges` dispatches to the real Windows `IoRing` submission/completion queue when
//! available and `SPEEDYDB_AIO != off`, falling back seamlessly to parallel positioned reads
//! (`read_at` / `seek_read`) everywhere else.

use std::fs::File;
use std::sync::OnceLock;
use std::time::Instant;

/// Returns the detected async I/O capability label for this host/container.
pub fn backend_name() -> &'static str {
    static NAME: OnceLock<&'static str> = OnceLock::new();
    *NAME.get_or_init(probe_backend)
}

#[cfg(target_os = "linux")]
fn probe_backend() -> &'static str {
    // Minimal 120-byte zeroed io_uring_params struct for SYS_io_uring_setup (425 on x86_64/aarch64).
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    unsafe {
        let mut params = [0u8; 120];
        let fd = libc::syscall(libc::SYS_io_uring_setup, 8u32, params.as_mut_ptr());
        if fd >= 0 {
            libc::close(fd as i32);
            return "io_uring";
        }
    }
    "pread"
}

#[cfg(windows)]
mod win_ioring {
    use std::ffi::c_void;
    use std::fs::File;
    use std::os::windows::io::AsRawHandle;
    use std::sync::OnceLock;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct IoRingCreateFlags {
        pub required: u32,
        pub advisory: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub union HandleUnion {
        pub handle: *mut c_void,
        pub index: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct IoRingHandleRef {
        pub kind: u32, // 0 = IORING_REF_RAW
        pub u: HandleUnion,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub union BufferUnion {
        pub address: *mut c_void,
        pub index_and_offset: [u32; 2],
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct IoRingBufferRef {
        pub kind: u32, // 0 = IORING_REF_RAW
        pub u: BufferUnion,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct IoRingCqe {
        pub user_data: usize,
        pub result_code: i32,
        pub information: usize,
    }

    pub struct Api {
        create: unsafe extern "system" fn(u32, IoRingCreateFlags, u32, u32, *mut *mut c_void) -> i32,
        close: unsafe extern "system" fn(*mut c_void) -> i32,
        build_read: unsafe extern "system" fn(*mut c_void, IoRingHandleRef, IoRingBufferRef, u32, u64, usize, u32) -> i32,
        submit: unsafe extern "system" fn(*mut c_void, u32, u32, *mut u32) -> i32,
        pop: unsafe extern "system" fn(*mut c_void, *mut IoRingCqe) -> i32,
    }

    unsafe impl Send for Api {}
    unsafe impl Sync for Api {}

    pub fn api() -> Option<&'static Api> {
        static API: OnceLock<Option<Api>> = OnceLock::new();
        API.get_or_init(|| {
            #[link(name = "kernel32")]
            unsafe extern "system" {
                fn GetModuleHandleW(name: *const u16) -> *mut c_void;
                fn LoadLibraryW(name: *const u16) -> *mut c_void;
                fn GetProcAddress(module: *mut c_void, proc_name: *const u8) -> *const c_void;
            }
            let dll: Vec<u16> = "kernelbase.dll\0".encode_utf16().collect();
            unsafe {
                let mut h = GetModuleHandleW(dll.as_ptr());
                if h.is_null() {
                    h = LoadLibraryW(dll.as_ptr());
                }
                if h.is_null() {
                    return None;
                }
                let p_create = GetProcAddress(h, b"CreateIoRing\0".as_ptr());
                let p_close = GetProcAddress(h, b"CloseIoRing\0".as_ptr());
                let p_build = GetProcAddress(h, b"BuildIoRingReadFile\0".as_ptr());
                let p_submit = GetProcAddress(h, b"SubmitIoRing\0".as_ptr());
                let p_pop = GetProcAddress(h, b"PopIoRingCompletion\0".as_ptr());
                if p_create.is_null() || p_close.is_null() || p_build.is_null() || p_submit.is_null() || p_pop.is_null() {
                    return None;
                }
                Some(Api {
                    create: std::mem::transmute(p_create),
                    close: std::mem::transmute(p_close),
                    build_read: std::mem::transmute(p_build),
                    submit: std::mem::transmute(p_submit),
                    pop: std::mem::transmute(p_pop),
                })
            }
        })
        .as_ref()
    }

    pub fn read_ranges(file: &File, ranges: &[(u64, usize)]) -> Result<Vec<Vec<u8>>, String> {
        let a = api().ok_or_else(|| "Windows IoRing unavailable".to_string())?;
        let sq = ranges.len().next_power_of_two().clamp(8, 256) as u32;
        let cq = (sq * 2).max(16);
        let mut ring: *mut c_void = std::ptr::null_mut();
        let flags = IoRingCreateFlags { required: 0, advisory: 0 };
        // Try IORING_VERSION_3 (300), then IORING_VERSION_2 (200), then IORING_VERSION_1 (1).
        let mut hr = -1i32;
        for ver in [300u32, 200u32, 1u32] {
            hr = unsafe { (a.create)(ver, flags, sq, cq, &mut ring) };
            if hr >= 0 && !ring.is_null() {
                break;
            }
        }
        if hr < 0 || ring.is_null() {
            return Err(format!("CreateIoRing failed: 0x{:08x}", hr as u32));
        }

        let mut bufs: Vec<Vec<u8>> = ranges.iter().map(|&(_, len)| vec![0u8; len]).collect();
        let file_ref = IoRingHandleRef {
            kind: 0,
            u: HandleUnion { handle: file.as_raw_handle() as *mut c_void },
        };

        let mut res = Ok(());
        let batch = sq as usize;
        for base in (0..ranges.len()).step_by(batch) {
            let end = (base + batch).min(ranges.len());
            let count = end - base;
            for i in base..end {
                let (off, len) = ranges[i];
                let buf_ref = IoRingBufferRef {
                    kind: 0,
                    u: BufferUnion { address: bufs[i].as_mut_ptr() as *mut c_void },
                };
                let bhr = unsafe { (a.build_read)(ring, file_ref, buf_ref, len as u32, off, i, 0) };
                if bhr < 0 {
                    res = Err(format!("BuildIoRingReadFile failed: 0x{:08x}", bhr as u32));
                    break;
                }
            }
            if res.is_err() {
                break;
            }
            let mut submitted = 0u32;
            let shr = unsafe { (a.submit)(ring, count as u32, 30_000, &mut submitted) };
            if shr < 0 {
                res = Err(format!("SubmitIoRing failed: 0x{:08x}", shr as u32));
                break;
            }
            for _ in 0..count {
                let mut cqe = IoRingCqe::default();
                let phr = unsafe { (a.pop)(ring, &mut cqe) };
                if phr < 0 {
                    res = Err(format!("PopIoRingCompletion failed: 0x{:08x}", phr as u32));
                    break;
                }
                if cqe.result_code < 0 {
                    res = Err(format!("IoRing read failed: 0x{:08x}", cqe.result_code as u32));
                    break;
                }
                if cqe.user_data < bufs.len() && cqe.information < bufs[cqe.user_data].len() {
                    res = Err(format!("IoRing short read at index {}: {} < {}", cqe.user_data, cqe.information, bufs[cqe.user_data].len()));
                    break;
                }
            }
            if res.is_err() {
                break;
            }
        }
        unsafe {
            let _ = (a.close)(ring);
        }
        res?;
        Ok(bufs)
    }
}

#[cfg(windows)]
fn probe_backend() -> &'static str {
    if win_ioring::api().is_some() { "ioring" } else { "seek_read" }
}

#[cfg(not(any(target_os = "linux", windows)))]
fn probe_backend() -> &'static str {
    "pread"
}

/// Reads multiple `(offset, len)` ranges from `file` (preserving exact slice order).
/// Uses Windows `IoRing` SQE/CQE batches when available and `SPEEDYDB_AIO != off`, else parallel
/// positioned reads (`read_at` / `seek_read`).
#[allow(dead_code)]
pub fn read_ranges(file: &File, ranges: &[(u64, usize)]) -> Result<Vec<Vec<u8>>, String> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    #[cfg(windows)]
    {
        let on = !matches!(std::env::var("SPEEDYDB_AIO").as_deref(), Ok("off") | Ok("0"));
        if on && ranges.len() >= 4 && win_ioring::api().is_some() {
            if let Ok(bufs) = win_ioring::read_ranges(file, ranges) {
                return Ok(bufs);
            }
        }
    }
    read_ranges_fallback(file, ranges)
}

pub fn read_ranges_fallback(file: &File, ranges: &[(u64, usize)]) -> Result<Vec<Vec<u8>>, String> {
    use rayon::prelude::*;
    if ranges.len() <= 2 {
        return ranges.iter().map(|&(off, len)| read_one(file, off, len)).collect();
    }
    ranges.par_iter().map(|&(off, len)| read_one(file, off, len)).collect()
}

fn read_one(file: &File, mut off: u64, len: usize) -> Result<Vec<u8>, String> {
    let mut buf = vec![0u8; len];
    let mut done = 0usize;
    while done < len {
        #[cfg(unix)]
        let n = std::os::unix::fs::FileExt::read_at(file, &mut buf[done..], off).map_err(|e| e.to_string())?;
        #[cfg(windows)]
        let n = std::os::windows::fs::FileExt::seek_read(file, &mut buf[done..], off).map_err(|e| e.to_string())?;
        if n == 0 {
            return Err(format!("unexpected EOF reading {len} bytes at offset {off}"));
        }
        done += n;
        off += n as u64;
    }
    Ok(buf)
}

/// Tiny, self-cleaning microbenchmark comparing batched async-ring reads vs parallel positioned
/// reads against a temporary `file_mb` MiB file inside `dir` (deleted before returning).
pub fn bench_json(dir: &std::path::Path, file_mb: usize, chunk_kb: usize) -> String {
    use std::io::Write;
    let total = file_mb.clamp(4, 128) << 20;
    let chunk = chunk_kb.clamp(4, 1024) << 10;
    let path = dir.join(format!("speedydb-aio-bench-{}.tmp", std::process::id()));
    let res = (|| -> Result<String, String> {
        {
            let mut f = File::create(&path).map_err(|e| e.to_string())?;
            let block = vec![0x5au8; 1 << 20];
            for _ in 0..(total >> 20) {
                f.write_all(&block).map_err(|e| e.to_string())?;
            }
            f.sync_all().map_err(|e| e.to_string())?;
        }
        let n_chunks = total / chunk;
        // Strided pseudo-random order across chunks to stress queue depth.
        let mut ranges = Vec::with_capacity(n_chunks);
        let mut idx = 0usize;
        let step = 7919usize.max(1);
        let mut seen = vec![false; n_chunks];
        for _ in 0..n_chunks {
            while seen[idx % n_chunks] {
                idx += 1;
            }
            let c = idx % n_chunks;
            seen[c] = true;
            ranges.push(((c * chunk) as u64, chunk));
            idx += step;
        }
        let f = File::open(&path).map_err(|e| e.to_string())?;
        let fb_warm = read_ranges_fallback(&f, &ranges)?;
        let t0 = Instant::now();
        let fb = read_ranges_fallback(&f, &ranges)?;
        let fb_ms = t0.elapsed().as_secs_f64() * 1e3;
        let fb_sum: u64 = fb_warm.iter().map(|b| b.len() as u64).sum();
        assert_eq!(fb_sum, fb.iter().map(|b| b.len() as u64).sum::<u64>());

        #[cfg(windows)]
        let (ring_ok, ring_ms, ring_err) = match win_ioring::read_ranges(&f, &ranges) {
            Ok(rb) => {
                let t1 = Instant::now();
                let rb2 = win_ioring::read_ranges(&f, &ranges)?;
                let ms = t1.elapsed().as_secs_f64() * 1e3;
                let rs: u64 = rb.iter().map(|b| b.len() as u64).sum();
                let rs2: u64 = rb2.iter().map(|b| b.len() as u64).sum();
                assert_eq!(fb_sum, rs);
                assert_eq!(fb_sum, rs2);
                (true, ms, String::new())
            }
            Err(e) => (false, 0.0, e),
        };
        #[cfg(not(windows))]
        let (ring_ok, ring_ms, ring_err) = (false, 0.0, "not windows".to_string());

        let mb_s = |ms: f64| if ms > 0.0 { (total as f64 / (1 << 20) as f64) / (ms / 1e3) } else { 0.0 };
        Ok(format!(
            "{{\"backend\":{},\"path\":{},\"file_mb\":{},\"chunk_kb\":{},\"ops\":{},\"fallback_ms\":{fb_ms:.2},\"fallback_mb_s\":{:.1},\"ring_ok\":{ring_ok},\"ring_ms\":{ring_ms:.2},\"ring_mb_s\":{:.1},\"ring_err\":{}}}",
            crate::json_str(backend_name()),
            crate::json_str(&dir.display().to_string()),
            total >> 20,
            chunk >> 10,
            ranges.len(),
            mb_s(fb_ms),
            mb_s(ring_ms),
            crate::json_str(&ring_err),
        ))
    })();
    let _ = std::fs::remove_file(&path);
    match res {
        Ok(s) => s,
        Err(e) => format!("{{\"error\":{}}}", crate::json_str(&e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn probes_backend_and_reads_ranges() {
        let name = backend_name();
        assert!(!name.is_empty());
        let p = std::env::temp_dir().join(format!("speedydb-aio-{}.tmp", std::process::id()));
        {
            let mut f = File::create(&p).unwrap();
            f.write_all(b"0123456789abcdefghijklmnopqrstuvwxyz").unwrap();
        }
        let f = File::open(&p).unwrap();
        let got = read_ranges(&f, &[(0, 4), (10, 5), (20, 4), (30, 6)]).unwrap();
        assert_eq!(got, vec![b"0123".to_vec(), b"abcde".to_vec(), b"klmn".to_vec(), b"uvwxyz".to_vec()]);
        let _ = std::fs::remove_file(&p);
    }
}
