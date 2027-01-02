//! Cross-platform hardware capability probe (`speedydb hw [path] [--json]`).
//!
//! One portable binary detects CPU SIMD extensions, real cache sizes (L1d/L2/L3),
//! physical vs. logical cores, hybrid P/E-core layout, NUMA topology, memory/huge-page
//! support, and storage class (NVMe / SSD / HDD / Memory) on BOTH Windows and Linux.
//!
//! Never compiles with `-C target-cpu=native`: hot loops in `src/spb/simd.rs` dispatch at
//! runtime using `is_x86_feature_detected!` / `is_aarch64_feature_detected!` with a safe
//! portable scalar fallback.

use std::path::Path;
use std::sync::OnceLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SimdTier {
    Scalar,
    Sse42,
    Avx2,
    Avx512,
    Neon,
    Sve,
}

impl SimdTier {
    pub fn as_str(self) -> &'static str {
        match self {
            SimdTier::Scalar => "scalar",
            SimdTier::Sse42 => "sse4.2",
            SimdTier::Avx2 => "avx2",
            SimdTier::Avx512 => "avx-512",
            SimdTier::Neon => "neon",
            SimdTier::Sve => "sve",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageKind {
    Nvme,
    Ssd,
    Hdd,
    Memory,
    Unknown,
}

impl StorageKind {
    pub fn as_str(self) -> &'static str {
        match self {
            StorageKind::Nvme => "nvme",
            StorageKind::Ssd => "ssd",
            StorageKind::Hdd => "hdd",
            StorageKind::Memory => "memory",
            StorageKind::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Debug)]
pub struct SimdCaps {
    pub tier: SimdTier,
    pub sse42: bool,
    pub avx2: bool,
    pub fma: bool,
    pub bmi2: bool,
    pub avx512f: bool,
    pub avx512bw: bool,
    pub avx512vl: bool,
    pub avx512vbmi: bool,
    pub avx512vbmi2: bool,
    pub vpclmulqdq: bool,
    pub vaes: bool,
    pub sha: bool,
    pub neon: bool,
    pub sve: bool,
    pub crc: bool,
}

#[derive(Clone, Debug)]
pub struct HwInfo {
    pub arch: &'static str,
    pub os: &'static str,
    pub cpu_name: String,
    pub logical_cores: usize,
    pub physical_cores: usize,
    pub p_cores: usize,
    pub e_cores: usize,
    pub numa_nodes: usize,
    pub cache_line_bytes: usize,
    pub l1d_bytes: usize,
    pub l2_bytes: usize,
    pub l3_bytes: usize,
    pub l2_detected: bool,
    pub total_ram_bytes: u64,
    pub huge_page_bytes: usize,
    pub dsa_devices: usize,
    pub iaa_devices: usize,
    pub p_core_ids: Vec<usize>,
    pub p_core_mask_win: u64,
    pub async_io: &'static str,
    pub simd: SimdCaps,
}

#[derive(Clone, Debug)]
pub struct StorageInfo {
    pub kind: StorageKind,
    pub detail: String,
    pub zoned_or_smr: bool,
}

pub fn info() -> &'static HwInfo {
    static INFO: OnceLock<HwInfo> = OnceLock::new();
    INFO.get_or_init(detect)
}

pub fn simd_tier() -> SimdTier {
    info().simd.tier
}

pub fn l2_bytes() -> usize {
    info().l2_bytes
}

pub fn l3_bytes() -> usize {
    info().l3_bytes
}

fn detect_simd() -> SimdCaps {
    let mut c = SimdCaps {
        tier: SimdTier::Scalar,
        sse42: false,
        avx2: false,
        fma: false,
        bmi2: false,
        avx512f: false,
        avx512bw: false,
        avx512vl: false,
        avx512vbmi: false,
        avx512vbmi2: false,
        vpclmulqdq: false,
        vaes: false,
        sha: false,
        neon: false,
        sve: false,
        crc: false,
    };
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        c.sse42 = std::arch::is_x86_feature_detected!("sse4.2");
        c.avx2 = std::arch::is_x86_feature_detected!("avx2");
        c.fma = std::arch::is_x86_feature_detected!("fma");
        c.bmi2 = std::arch::is_x86_feature_detected!("bmi2");
        c.avx512f = std::arch::is_x86_feature_detected!("avx512f");
        c.avx512bw = std::arch::is_x86_feature_detected!("avx512bw");
        c.avx512vl = std::arch::is_x86_feature_detected!("avx512vl");
        c.avx512vbmi = std::arch::is_x86_feature_detected!("avx512vbmi");
        c.avx512vbmi2 = std::arch::is_x86_feature_detected!("avx512vbmi2");
        c.vpclmulqdq = std::arch::is_x86_feature_detected!("vpclmulqdq");
        c.vaes = std::arch::is_x86_feature_detected!("vaes");
        c.sha = std::arch::is_x86_feature_detected!("sha");
        c.tier = if c.avx512f && c.avx512bw && c.avx512vl {
            SimdTier::Avx512
        } else if c.avx2 {
            SimdTier::Avx2
        } else if c.sse42 {
            SimdTier::Sse42
        } else {
            SimdTier::Scalar
        };
    }
    #[cfg(target_arch = "aarch64")]
    {
        c.neon = std::arch::is_aarch64_feature_detected!("neon");
        c.sve = std::arch::is_aarch64_feature_detected!("sve");
        c.crc = std::arch::is_aarch64_feature_detected!("crc");
        c.sha = std::arch::is_aarch64_feature_detected!("sha2");
        c.tier = if c.sve {
            SimdTier::Sve
        } else if c.neon {
            SimdTier::Neon
        } else {
            SimdTier::Scalar
        };
    }
    c
}

fn detect() -> HwInfo {
    let logical = std::thread::available_parallelism().map_or(1, |n| n.get());
    let mut h = HwInfo {
        arch: std::env::consts::ARCH,
        os: std::env::consts::OS,
        cpu_name: cpu_name(),
        logical_cores: logical,
        physical_cores: logical,
        p_cores: logical,
        e_cores: 0,
        numa_nodes: 1,
        cache_line_bytes: 64,
        l1d_bytes: 32 << 10,
        l2_bytes: 512 << 10,
        l3_bytes: 0,
        l2_detected: false,
        total_ram_bytes: 0,
        huge_page_bytes: 0,
        dsa_devices: 0,
        iaa_devices: 0,
        p_core_ids: Vec::new(),
        p_core_mask_win: 0,
        async_io: crate::spb::aio::backend_name(),
        simd: detect_simd(),
    };
    #[cfg(target_os = "linux")]
    detect_linux(&mut h);
    #[cfg(windows)]
    detect_windows(&mut h);
    h
}

pub fn cpu_name() -> String {
    #[cfg(target_os = "linux")]
    if let Some(n) = std::fs::read_to_string("/proc/cpuinfo").ok().and_then(|s| {
        s.lines()
            .find(|l| l.starts_with("model name"))
            .and_then(|l| l.split_once(':').map(|x| x.1.trim().to_string()))
    }) {
        return n;
    }
    #[cfg(windows)]
    if let Some(n) = windows_cpu_brand() {
        return n;
    }
    std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_else(|_| std::env::consts::ARCH.into())
}

#[cfg(windows)]
fn windows_cpu_brand() -> Option<String> {
    // Query CPUID brand string directly (works in user mode on all x86/x86_64 Windows CPUs).
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    unsafe {
        #[cfg(target_arch = "x86")]
        use std::arch::x86::__cpuid;
        #[cfg(target_arch = "x86_64")]
        use std::arch::x86_64::__cpuid;
        if __cpuid(0x8000_0000).eax < 0x8000_0004 {
            return None;
        }
        let mut bytes = [0u8; 48];
        for (i, leaf) in [0x8000_0002u32, 0x8000_0003, 0x8000_0004].into_iter().enumerate() {
            let r = __cpuid(leaf);
            bytes[i * 16..i * 16 + 4].copy_from_slice(&r.eax.to_le_bytes());
            bytes[i * 16 + 4..i * 16 + 8].copy_from_slice(&r.ebx.to_le_bytes());
            bytes[i * 16 + 8..i * 16 + 12].copy_from_slice(&r.ecx.to_le_bytes());
            bytes[i * 16 + 12..i * 16 + 16].copy_from_slice(&r.edx.to_le_bytes());
        }
        let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
        let s = String::from_utf8_lossy(&bytes[..end]).trim().to_string();
        return (!s.is_empty()).then_some(s);
    }
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    None
}

#[cfg(target_os = "linux")]
fn parse_size(s: &str) -> Option<usize> {
    let s = s.trim();
    if let Some(n) = s.strip_suffix('K') {
        n.parse::<usize>().ok().map(|v| v * (1 << 10))
    } else if let Some(n) = s.strip_suffix('M') {
        n.parse::<usize>().ok().map(|v| v * (1 << 20))
    } else if let Some(n) = s.strip_suffix('G') {
        n.parse::<usize>().ok().map(|v| v * (1 << 30))
    } else {
        s.parse::<usize>().ok()
    }
}

#[cfg(target_os = "linux")]
fn detect_linux(h: &mut HwInfo) {
    // 1. Caches from cpu0
    for i in 0..16 {
        let d = format!("/sys/devices/system/cpu/cpu0/cache/index{i}");
        let Ok(level) = std::fs::read_to_string(format!("{d}/level")) else { break };
        let kind = std::fs::read_to_string(format!("{d}/type")).unwrap_or_default();
        if let Ok(ls) = std::fs::read_to_string(format!("{d}/coherency_line_size"))
            && let Ok(v) = ls.trim().parse::<usize>()
            && v >= 32
        {
            h.cache_line_bytes = v;
        }
        let Ok(sz_s) = std::fs::read_to_string(format!("{d}/size")) else { continue };
        let Some(sz) = parse_size(&sz_s) else { continue };
        let is_inst = kind.trim().eq_ignore_ascii_case("Instruction");
        match (level.trim(), is_inst) {
            ("1", false) => h.l1d_bytes = sz,
            ("2", false) if (64 << 10..=64 << 20).contains(&sz) => {
                h.l2_bytes = sz;
                h.l2_detected = true;
            }
            ("3", false) if sz > h.l3_bytes => h.l3_bytes = sz,
            _ => {}
        }
    }

    // 2. Physical cores & hybrid P/E detection
    let mut phys = std::collections::BTreeSet::new();
    let mut caps = std::collections::BTreeMap::<(String, String), usize>::new();
    let mut cpu_caps: Vec<(usize, usize)> = Vec::new();
    if let Ok(rd) = std::fs::read_dir("/sys/devices/system/cpu") {
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            let Some(rest) = name.strip_prefix("cpu") else { continue };
            if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let Ok(cpu_id) = rest.parse::<usize>() else { continue };
            let base = e.path();
            let pkg = std::fs::read_to_string(base.join("topology/physical_package_id")).unwrap_or_default().trim().to_string();
            let core = std::fs::read_to_string(base.join("topology/core_id")).unwrap_or_default().trim().to_string();
            if !core.is_empty() {
                let key = (pkg, core);
                phys.insert(key.clone());
                if let Ok(cap_s) = std::fs::read_to_string(base.join("cpu_capacity"))
                    && let Ok(cap) = cap_s.trim().parse::<usize>()
                {
                    caps.entry(key).and_modify(|v| *v = (*v).max(cap)).or_insert(cap);
                    cpu_caps.push((cpu_id, cap));
                }
            }
        }
    }
    if !phys.is_empty() {
        h.physical_cores = phys.len();
        if let Some(&max_cap) = caps.values().max()
            && let Some(&min_cap) = caps.values().min()
            && max_cap > min_cap
        {
            h.p_cores = caps.values().filter(|&&c| c == max_cap).count();
            h.e_cores = phys.len().saturating_sub(h.p_cores);
            h.p_core_ids = cpu_caps.into_iter().filter_map(|(id, c)| (c == max_cap).then_some(id)).collect();
            h.p_core_ids.sort_unstable();
        } else {
            h.p_cores = h.physical_cores;
            h.e_cores = 0;
        }
    }

    // 3. NUMA nodes
    if let Ok(rd) = std::fs::read_dir("/sys/devices/system/node") {
        let n = rd
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .strip_prefix("node")
                    .is_some_and(|r| !r.is_empty() && r.bytes().all(|b| b.is_ascii_digit()))
            })
            .count();
        if n > 0 {
            h.numa_nodes = n;
        }
    }

    // 4. RAM & Hugepages
    if let Ok(mem) = std::fs::read_to_string("/proc/meminfo") {
        for l in mem.lines() {
            if let Some(rest) = l.strip_prefix("MemTotal:") {
                if let Some(kb) = rest.split_whitespace().next().and_then(|v| v.parse::<u64>().ok()) {
                    h.total_ram_bytes = kb * 1024;
                }
            } else if let Some(rest) = l.strip_prefix("Hugepagesize:") {
                if let Some(kb) = rest.split_whitespace().next().and_then(|v| v.parse::<usize>().ok()) {
                    h.huge_page_bytes = kb * 1024;
                }
            }
        }
    }

    // 5. Intel DSA / IAA server accelerator device nodes (Sapphire/Emerald/Granite Rapids Xeon).
    if let Ok(rd) = std::fs::read_dir("/dev/dsa") {
        h.dsa_devices = rd.flatten().filter(|e| e.file_name().to_string_lossy().starts_with("wq")).count();
    }
    if let Ok(rd) = std::fs::read_dir("/dev/iax") {
        h.iaa_devices = rd.flatten().filter(|e| e.file_name().to_string_lossy().starts_with("wq")).count();
    }
}

#[cfg(windows)]
fn detect_windows(h: &mut HwInfo) {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetLogicalProcessorInformationEx(rel: u32, buf: *mut u8, len: *mut u32) -> i32;
        fn GetLargePageMinimum() -> usize;
    }

    const RELATION_PROCESSOR_CORE: u32 = 0;
    const RELATION_NUMA_NODE: u32 = 1;
    const RELATION_CACHE: u32 = 2;
    const RELATION_ALL: u32 = 0xffff;

    // 1. Caches, physical cores, hybrid EfficiencyClass (P vs E cores), NUMA nodes.
    let mut len: u32 = 0;
    unsafe {
        let _ = GetLogicalProcessorInformationEx(RELATION_ALL, std::ptr::null_mut(), &mut len);
    }
    if len > 0 && len < 16 * 1024 * 1024 {
        let mut buf = vec![0u8; len as usize];
        let ok = unsafe { GetLogicalProcessorInformationEx(RELATION_ALL, buf.as_mut_ptr(), &mut len) };
        if ok != 0 {
            let mut off = 0usize;
            let mut classes: Vec<(u8, u64)> = Vec::new();
            let mut numa = 0usize;
            let mut got_l1d = false;
            let mut got_l2 = false;
            while off + 8 <= len as usize {
                let rel = u32::from_le_bytes(buf[off..off + 4].try_into().unwrap());
                let size = u32::from_le_bytes(buf[off + 4..off + 8].try_into().unwrap()) as usize;
                if size < 8 || off + size > len as usize {
                    break;
                }
                match rel {
                    RELATION_PROCESSOR_CORE if off + 10 <= off + size => {
                        let eff = buf[off + 9]; // EfficiencyClass
                        // GroupMask[0] starts after Flags(1)+Eff(1)+Reserved(20)+GroupCount(2) = offset 8+24 = 32
                        let mask = if size >= 42 {
                            u64::from_le_bytes(buf[off + 32..off + 40].try_into().unwrap())
                        } else {
                            0
                        };
                        classes.push((eff, mask));
                    }
                    RELATION_NUMA_NODE => {
                        numa += 1;
                    }
                    RELATION_CACHE if off + 20 <= off + size => {
                        let level = buf[off + 8];
                        let line_size = u16::from_le_bytes(buf[off + 10..off + 12].try_into().unwrap()) as usize;
                        let cache_size = u32::from_le_bytes(buf[off + 12..off + 16].try_into().unwrap()) as usize;
                        let ctype = u32::from_le_bytes(buf[off + 16..off + 20].try_into().unwrap());
                        // CacheUnified = 0, CacheInstruction = 1, CacheData = 2
                        if line_size >= 32 {
                            h.cache_line_bytes = line_size;
                        }
                        if ctype != 1 {
                            match level {
                                1 if !got_l1d && cache_size > 0 => {
                                    h.l1d_bytes = cache_size;
                                    got_l1d = true;
                                }
                                2 if !got_l2 && (64 << 10..=64 << 20).contains(&cache_size) => {
                                    h.l2_bytes = cache_size;
                                    h.l2_detected = true;
                                    got_l2 = true;
                                }
                                3 if cache_size > h.l3_bytes => {
                                    h.l3_bytes = cache_size;
                                }
                                _ => {}
                            }
                        }
                    }
                    _ => {}
                }
                off += size;
            }
            if !classes.is_empty() {
                h.physical_cores = classes.len();
                let max_c = classes.iter().map(|c| c.0).max().unwrap();
                let min_c = classes.iter().map(|c| c.0).min().unwrap();
                if max_c > min_c {
                    h.p_cores = classes.iter().filter(|c| c.0 == max_c).count();
                    h.e_cores = h.physical_cores.saturating_sub(h.p_cores);
                    h.p_core_mask_win = classes.iter().filter(|c| c.0 == max_c).fold(0u64, |acc, c| acc | c.1);
                } else {
                    h.p_cores = h.physical_cores;
                    h.e_cores = 0;
                    h.p_core_mask_win = classes.iter().fold(0u64, |acc, c| acc | c.1);
                }
            }
            if numa > 0 {
                h.numa_nodes = numa;
            }
        }
    }

    // 2. Total physical RAM (reuses metrics::total_memory_mb to avoid clashing externs).
    if let Some(mb) = crate::metrics::total_memory_mb() {
        h.total_ram_bytes = mb << 20;
    }

    // 3. Large-page support.
    h.huge_page_bytes = unsafe { GetLargePageMinimum() };
}

/// Detects storage class (NVMe / SSD / HDD / Memory) for the filesystem backing `path`.
pub fn storage_of(path: &Path) -> StorageInfo {
    #[cfg(target_os = "linux")]
    return storage_linux(path);
    #[cfg(windows)]
    return storage_windows(path);
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = path;
        StorageInfo { kind: StorageKind::Unknown, detail: "unsupported OS".into(), zoned_or_smr: false }
    }
}

#[cfg(target_os = "linux")]
fn base_block_dev(dev_name: &str) -> String {
    if dev_name.starts_with("nvme") {
        // nvme0n1p1 -> nvme0n1
        if let Some(p) = dev_name.rfind('p')
            && dev_name[p + 1..].bytes().all(|b| b.is_ascii_digit())
            && !dev_name[p + 1..].is_empty()
        {
            return dev_name[..p].to_string();
        }
        return dev_name.to_string();
    }
    dev_name.trim_end_matches(|c: char| c.is_ascii_digit()).to_string()
}

#[cfg(target_os = "linux")]
fn storage_linux(path: &Path) -> StorageInfo {
    let target = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let target_s = target.to_string_lossy();
    let Ok(mounts) = std::fs::read_to_string("/proc/mounts") else {
        return StorageInfo { kind: StorageKind::Unknown, detail: "no /proc/mounts".into(), zoned_or_smr: false };
    };
    let mut best: Option<(usize, String, String)> = None;
    for l in mounts.lines() {
        let mut p = l.split_whitespace();
        let (Some(dev), Some(mp), Some(fs)) = (p.next(), p.next(), p.next()) else { continue };
        let mp_match = target_s == mp || (mp == "/" && target_s.starts_with('/')) || (target_s.starts_with(mp) && target_s.as_bytes().get(mp.len()) == Some(&b'/'));
        if mp_match && best.as_ref().is_none_or(|b| mp.len() >= b.0) {
            best = Some((mp.len(), dev.to_string(), fs.to_string()));
        }
    }
    let Some((_, dev, fs)) = best else {
        return StorageInfo { kind: StorageKind::Unknown, detail: "mount not found".into(), zoned_or_smr: false };
    };
    if matches!(fs.as_str(), "tmpfs" | "ramfs") {
        return StorageInfo { kind: StorageKind::Memory, detail: fs, zoned_or_smr: false };
    }
    let Some(dev_name) = dev.strip_prefix("/dev/") else {
        return StorageInfo { kind: StorageKind::Unknown, detail: format!("{dev} ({fs})"), zoned_or_smr: false };
    };
    let base = base_block_dev(dev_name);
    let rot = std::fs::read_to_string(format!("/sys/block/{base}/queue/rotational")).ok().map(|s| s.trim().to_string());
    let zoned = std::fs::read_to_string(format!("/sys/block/{base}/queue/zoned")).ok().is_some_and(|s| s.trim() != "none" && !s.trim().is_empty());
    let model = std::fs::read_to_string(format!("/sys/block/{base}/device/model")).ok().map(|s| s.trim().to_string()).unwrap_or_default();
    let kind = match rot.as_deref() {
        Some("1") => StorageKind::Hdd,
        Some("0") if base.starts_with("nvme") => StorageKind::Nvme,
        Some("0") => StorageKind::Ssd,
        _ => StorageKind::Unknown,
    };
    let detail = if model.is_empty() { format!("{base} ({fs})") } else { format!("{base}: {model} ({fs})") };
    StorageInfo { kind, detail, zoned_or_smr: zoned }
}

#[cfg(windows)]
fn storage_windows(path: &Path) -> StorageInfo {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateFileW(
            name: *const u16,
            access: u32,
            share: u32,
            sec: *const std::ffi::c_void,
            disp: u32,
            flags: u32,
            tpl: *const std::ffi::c_void,
        ) -> isize;
        fn DeviceIoControl(
            h: isize,
            code: u32,
            in_buf: *const u8,
            in_len: u32,
            out_buf: *mut u8,
            out_len: u32,
            ret: *mut u32,
            ovl: *mut std::ffi::c_void,
        ) -> i32;
        fn CloseHandle(h: *mut std::ffi::c_void) -> i32;
    }

    const OPEN_EXISTING: u32 = 3;
    const FILE_SHARE_RW: u32 = 3;
    const INVALID_HANDLE: isize = -1;
    const IOCTL_STORAGE_QUERY_PROPERTY: u32 = 0x002D_1400;

    let abs = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let s = abs.to_string_lossy();
    let stripped = s.strip_prefix(r"\\?\").unwrap_or(&s);
    let drive = stripped.as_bytes().first().copied().filter(|b| b.is_ascii_alphabetic());
    let Some(letter) = drive else {
        return StorageInfo { kind: StorageKind::Unknown, detail: "no drive letter".into(), zoned_or_smr: false };
    };
    let dev_path = format!(r"\\.\{}:", (letter as char).to_ascii_uppercase());
    let wide: Vec<u16> = std::ffi::OsStr::new(&dev_path).encode_wide().chain(Some(0)).collect();
    // dwDesiredAccess = 0: metadata-only query (works without Administrator elevation).
    let h = unsafe { CreateFileW(wide.as_ptr(), 0, FILE_SHARE_RW, std::ptr::null(), OPEN_EXISTING, 0, std::ptr::null()) };
    if h == INVALID_HANDLE {
        return StorageInfo { kind: StorageKind::Unknown, detail: format!("{}: query refused", (letter as char).to_ascii_uppercase()), zoned_or_smr: false };
    }

    let mut kind = StorageKind::Unknown;
    let mut detail = format!("{}:", (letter as char).to_ascii_uppercase());

    // 1. StorageDeviceSeekPenaltyProperty (7) -> HDD vs solid-state.
    let q_seek: [u32; 3] = [7, 0, 0];
    let mut out_seek = [0u8; 16];
    let mut ret = 0u32;
    let ok_seek = unsafe {
        DeviceIoControl(h, IOCTL_STORAGE_QUERY_PROPERTY, q_seek.as_ptr() as *const u8, 12, out_seek.as_mut_ptr(), out_seek.len() as u32, &mut ret, std::ptr::null_mut())
    };
    let incurs_seek = if ok_seek != 0 && ret >= 9 { Some(out_seek[8] != 0) } else { None };

    // 2. StorageDeviceProperty (0) -> BusType (offset 28) & product ID string.
    let q_dev: [u32; 3] = [0, 0, 0];
    let mut out_dev = [0u8; 1024];
    ret = 0;
    let ok_dev = unsafe {
        DeviceIoControl(h, IOCTL_STORAGE_QUERY_PROPERTY, q_dev.as_ptr() as *const u8, 12, out_dev.as_mut_ptr(), out_dev.len() as u32, &mut ret, std::ptr::null_mut())
    };
    let mut bus_type = 0u32;
    if ok_dev != 0 && ret >= 32 {
        bus_type = u32::from_le_bytes(out_dev[28..32].try_into().unwrap());
        let prod_off = u32::from_le_bytes(out_dev[16..20].try_into().unwrap()) as usize;
        if prod_off > 0 && prod_off < ret as usize {
            let end = out_dev[prod_off..ret as usize].iter().position(|&b| b == 0).map_or(ret as usize, |p| prod_off + p);
            let prod = String::from_utf8_lossy(&out_dev[prod_off..end]).trim().to_string();
            if !prod.is_empty() {
                detail = format!("{}: {prod}", (letter as char).to_ascii_uppercase());
            }
        }
    }
    unsafe { CloseHandle(h as *mut std::ffi::c_void) };

    // BusTypeNvme = 17
    kind = match (incurs_seek, bus_type) {
        (Some(true), _) => StorageKind::Hdd,
        (_, 17) => StorageKind::Nvme,
        (Some(false), _) => StorageKind::Ssd,
        _ => StorageKind::Unknown,
    };
    StorageInfo { kind, detail, zoned_or_smr: false }
}

/// Hints the OS to back a mapped region (>= 2 MiB) with transparent huge pages on Linux.
/// Off unless `SPEEDYDB_HUGEPAGE=on`: on a file mapping the hint makes the kernel read 2-4 MB
/// around each page fault instead of about 128 KB, which can cost cold reads on a hard disk, and
/// it has not been measured to help. Safe no-op on other OSes.
#[cfg(target_os = "linux")]
pub fn advise_hugepage(ptr: *mut std::ffi::c_void, len: usize) {
    static MODE: OnceLock<bool> = OnceLock::new();
    let on = *MODE.get_or_init(|| matches!(std::env::var("SPEEDYDB_HUGEPAGE").as_deref(), Ok("on") | Ok("1")));
    if on && len >= (2 << 20) {
        // SAFETY: caller passes a valid mmap'd range `[ptr, ptr + len)`.
        unsafe {
            let _ = libc::madvise(ptr, len, libc::MADV_HUGEPAGE);
        }
    }
}

#[cfg(not(target_os = "linux"))]
#[allow(dead_code)]
pub fn advise_hugepage(_ptr: *mut std::ffi::c_void, _len: usize) {}

/// Pins the current thread to P-cores on hybrid CPUs (Intel 12th+/Core Ultra, AMD Zen 5/5c).
/// Controlled by `SPEEDYDB_PIN_PCORES=auto|on|off` (default `auto`: no-op when `e_cores == 0`).
#[allow(dead_code)]
pub fn pin_current_to_p_cores() -> bool {
    let mode = std::env::var("SPEEDYDB_PIN_PCORES").unwrap_or_else(|_| "auto".into());
    if mode.eq_ignore_ascii_case("off") || mode == "0" {
        return false;
    }
    let h = info();
    if h.e_cores == 0 && !mode.eq_ignore_ascii_case("on") {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        if h.p_core_ids.is_empty() {
            return false;
        }
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            for &id in &h.p_core_ids {
                if id < libc::CPU_SETSIZE as usize {
                    libc::CPU_SET(id, &mut set);
                }
            }
            return libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) == 0;
        }
    }
    #[cfg(windows)]
    {
        if h.p_core_mask_win == 0 {
            return false;
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetCurrentThread() -> *mut std::ffi::c_void;
            fn SetThreadAffinityMask(thread: *mut std::ffi::c_void, mask: usize) -> usize;
        }
        unsafe { SetThreadAffinityMask(GetCurrentThread(), h.p_core_mask_win as usize) != 0 }
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    false
}

/// Storage-class-aware I/O defaults (read-ahead size and whether random seek penalty applies).
#[derive(Clone, Copy, Debug)]
#[allow(dead_code)]
pub struct StorageProfile {
    pub kind: StorageKind,
    pub read_ahead_kb: usize,
    pub seek_penalty: bool,
}

#[allow(dead_code)]
pub fn storage_profile(path: &Path) -> StorageProfile {
    let st = storage_of(path);
    match st.kind {
        StorageKind::Nvme => StorageProfile { kind: st.kind, read_ahead_kb: 512, seek_penalty: false },
        StorageKind::Ssd => StorageProfile { kind: st.kind, read_ahead_kb: 256, seek_penalty: false },
        StorageKind::Memory => StorageProfile { kind: st.kind, read_ahead_kb: 64, seek_penalty: false },
        StorageKind::Hdd => StorageProfile { kind: st.kind, read_ahead_kb: 2048, seek_penalty: true },
        StorageKind::Unknown => StorageProfile { kind: st.kind, read_ahead_kb: 256, seek_penalty: false },
    }
}

/// Auto-tuned defaults derived from real hardware before `speedydb tune` runs.
#[derive(Clone, Copy, Debug)]
pub struct Recommended {
    pub local_groups: usize,
    pub partitions: usize,
    pub prefer_p_cores: usize,
    pub wal_seq_ahead_hint: usize,
}

pub fn recommended() -> Recommended {
    let h = info();
    // Scale local_groups from real L2 cache size (clamped to sane bounds).
    let lg = (h.l2_bytes / 32).clamp(8 * 1024, 256 * 1024);
    // Scale radix partitions cleanly with physical cores & L3.
    let raw_p = (h.physical_cores * 64).next_power_of_two();
    let partitions = raw_p.clamp(64, 2048);
    let prefer_p = if h.p_cores > 0 { h.p_cores } else { h.logical_cores };
    Recommended {
        local_groups: lg,
        partitions,
        prefer_p_cores: prefer_p,
        wal_seq_ahead_hint: 4096,
    }
}

pub fn format_text(path: Option<&Path>) -> String {
    let h = info();
    let rec = recommended();
    let mut s = format!(
        "CPU:      {} ({}/{})\n\
         Cores:    {} logical, {} physical ({} P / {} E), {} NUMA node(s)\n\
         Cache:    line {} B, L1d {} KB, L2 {} KB ({}), L3 {} MB\n\
         RAM:      {:.1} GiB, huge/large page {} KB\n\
         Accel:    async_io={}, dsa_wq={}, iaa_wq={}\n\
         SIMD:     {} [sse4.2={} avx2={} fma={} bmi2={} avx512={}/{}/{} vbmi={} vpclmul={} vaes={} sha={} neon={} sve={}]\n\
         Defaults: local_groups={}, partitions={}, p_cores={}\n",
        h.cpu_name, h.arch, h.os,
        h.logical_cores, h.physical_cores, h.p_cores, h.e_cores, h.numa_nodes,
        h.cache_line_bytes,
        h.l1d_bytes / 1024,
        h.l2_bytes / 1024,
        if h.l2_detected { "detected" } else { "fallback" },
        h.l3_bytes / (1024 * 1024),
        h.total_ram_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
        h.huge_page_bytes / 1024,
        h.async_io, h.dsa_devices, h.iaa_devices,
        h.simd.tier.as_str(),
        h.simd.sse42 as u8, h.simd.avx2 as u8, h.simd.fma as u8, h.simd.bmi2 as u8,
        h.simd.avx512f as u8, h.simd.avx512bw as u8, h.simd.avx512vl as u8,
        h.simd.avx512vbmi as u8, h.simd.vpclmulqdq as u8, h.simd.vaes as u8, h.simd.sha as u8,
        h.simd.neon as u8, h.simd.sve as u8,
        rec.local_groups, rec.partitions, rec.prefer_p_cores,
    );
    if let Some(p) = path {
        let st = storage_of(p);
        s += &format!("Storage:  {} ({}) [path={}]\n", st.kind.as_str(), st.detail, p.display());
    }
    s
}

pub fn format_json(path: Option<&Path>) -> String {
    let h = info();
    let rec = recommended();
    let storage_field = match path {
        Some(p) => {
            let st = storage_of(p);
            format!(
                ",\"storage\":{{\"kind\":{},\"detail\":{},\"zoned_or_smr\":{}}}",
                crate::json_str(st.kind.as_str()),
                crate::json_str(&st.detail),
                st.zoned_or_smr
            )
        }
        None => String::new(),
    };
    format!(
        "{{\"arch\":{},\"os\":{},\"cpu\":{},\"logical_cores\":{},\"physical_cores\":{},\"p_cores\":{},\"e_cores\":{},\"numa_nodes\":{},\"cache_line_bytes\":{},\"l1d_bytes\":{},\"l2_bytes\":{},\"l3_bytes\":{},\"l2_detected\":{},\"total_ram_bytes\":{},\"huge_page_bytes\":{},\"async_io\":{},\"dsa_devices\":{},\"iaa_devices\":{},\"simd_tier\":{},\"avx2\":{},\"avx512f\":{},\"avx512bw\":{},\"avx512vl\":{},\"vpclmulqdq\":{},\"vaes\":{},\"sha\":{},\"neon\":{},\"sve\":{},\"recommended_local_groups\":{},\"recommended_partitions\":{}{}}}",
        crate::json_str(h.arch),
        crate::json_str(h.os),
        crate::json_str(&h.cpu_name),
        h.logical_cores, h.physical_cores, h.p_cores, h.e_cores, h.numa_nodes,
        h.cache_line_bytes, h.l1d_bytes, h.l2_bytes, h.l3_bytes, h.l2_detected,
        h.total_ram_bytes, h.huge_page_bytes,
        crate::json_str(h.async_io), h.dsa_devices, h.iaa_devices,
        crate::json_str(h.simd.tier.as_str()),
        h.simd.avx2, h.simd.avx512f, h.simd.avx512bw, h.simd.avx512vl,
        h.simd.vpclmulqdq, h.simd.vaes, h.simd.sha, h.simd.neon, h.simd.sve,
        rec.local_groups, rec.partitions, storage_field
    )
}

pub fn run(args: &[String]) -> Result<(), String> {
    let as_json = args.iter().any(|a| a == "--json");
    let do_bench = args.iter().any(|a| a == "--bench");
    let do_lp = args.iter().any(|a| a == "--bench-large-pages");
    let do_ring = args.iter().any(|a| a == "--bench-ioring");
    let path = args.iter().find(|a| !a.starts_with("--")).map(Path::new);
    if as_json {
        println!("{}", format_json(path));
    } else {
        print!("{}", format_text(path));
    }
    if do_bench {
        println!("{}", crate::spb::simd::bench_report());
    }
    if do_lp {
        println!("{}", crate::spb::large_alloc::bench_json(32, 4_000_000));
    }
    if do_ring {
        let dir = path.unwrap_or_else(|| Path::new("."));
        println!("{}", crate::spb::aio::bench_json(dir, 32, 64));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_real_hardware_and_cache() {
        let h = info();
        assert!(h.logical_cores >= 1);
        assert!(h.physical_cores >= 1 && h.physical_cores <= h.logical_cores);
        assert!(h.l2_bytes >= (64 << 10) && h.l2_bytes <= (64 << 20));
        assert!(h.cache_line_bytes >= 32);
        assert!(h.numa_nodes >= 1);
        // On both Linux and Windows x86_64 desktop/server, real L2 must be detected (not fallback).
        assert!(h.l2_detected, "L2 cache must be detected on {}, got fallback", h.os);
        let j = format_json(Some(Path::new(".")));
        let v: serde_json::Value = serde_json::from_str(&j).expect("valid hw json");
        assert!(v["l2_detected"].as_bool().unwrap());
    }
}
