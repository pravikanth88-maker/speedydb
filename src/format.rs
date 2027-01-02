// SpeedyDB — GPU-friendly, immutable columnar segment format (.spdb, SPDB0001)
//
// Layout (all little-endian):
//   [0..8)    magic "SPDB0001"
//   [8..16)   row_count  u64
//   [16..20)  series_count u32
//   [20..24)  zone_count u32   (must equal ceil(row_count / 8192))
//   zones     zone_count * 32 bytes (GranuleZone)
//   columns   timestamp u32[n] | series_id u32[n] | region_id u32[n] | value f32[n]
//   footer    (optional, 16 bytes) "SPDBCRC1" | crc32(all preceding bytes) u32 | 0u32
//
// Files without the footer (written by v0.1–v0.3) still load; files with it are verified.
// Readers that only use offsets/counts (NumPy, the browser page) ignore the footer.
//
// Writes go to `<path>.tmp`, are fsync'd, then atomically renamed over the target, so a
// crash mid-write never destroys the previous copy.

use std::fs::File;
use std::io::{BufReader, Read};
#[cfg(test)]
use std::io::{BufWriter, Write};
use std::path::Path;

#[cfg(target_endian = "big")]
compile_error!("SPDB columns are stored in native byte order and require a little-endian target");

pub const MAGIC: &[u8; 8] = b"SPDB0001";
pub const FOOTER_MAGIC: &[u8; 8] = b"SPDBCRC1";
pub const HEADER_LEN: u64 = 24;
pub const FOOTER_LEN: u64 = 16;
pub const GRANULE_SIZE: usize = 8192;
/// GROUP BY region uses fixed 64 bins in this version; larger ids are rejected, not aliased.
pub const MAX_REGIONS: u32 = 64;

/// Save points (QuestDB's way, docs/PLAN_PHASE3_FASTEST.md section 5): a general table's folds
/// publish their part files without fsyncing them and leave the MANIFEST and the WAL as they
/// are; at most every SPEEDYDB_SAVE_POINT_MS (default 10 s) a save point fsyncs every such file
/// at once, then writes the MANIFEST and prunes the WAL. Until then the WAL holds those rows, so
/// recovery is the last MANIFEST plus the WAL after it (the unsaved parts' files are orphans and
/// go). Every MANIFEST write, wherever it comes from, first syncs what is pending
/// (`sync_pending`), so a durable MANIFEST never names a file that is not. 0: every fold fsyncs
/// its files and writes the MANIFEST at once.
pub fn save_point_ms() -> u64 {
    static MS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *MS.get_or_init(|| std::env::var("SPEEDYDB_SAVE_POINT_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(10_000))
}

static PENDING: std::sync::Mutex<Vec<std::path::PathBuf>> = std::sync::Mutex::new(Vec::new());

/// fsyncs `f` now, or (with save points) remembers `path` (where `f` is, or is about to be
/// renamed to) for the next `sync_pending`.
pub fn sync_or_defer(f: &File, path: &Path) -> std::io::Result<()> {
    if save_point_ms() == 0 {
        f.sync_all()?;
        crate::storage::disk::synced(path);
        return Ok(());
    }
    PENDING.lock().unwrap().push(path.to_path_buf());
    Ok(())
}

/// fsyncs every file `sync_or_defer` put off (those since deleted are skipped), then their
/// directories.
pub fn sync_pending() -> std::io::Result<()> {
    // One at a time: the list is shared by all tables, and who finds it empty must know that the
    // files are on the disk, not that another table's save point is just syncing them.
    static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    let files = std::mem::take(&mut *PENDING.lock().unwrap());
    if files.is_empty() {
        return Ok(());
    }
    // Linux: one syncfs per filesystem instead of an fsync per file and directory. Each fsync
    // ends in its own journal commit and disk-cache flush; syncfs writes everything dirty and
    // flushes once (PostgreSQL's recovery_init_sync_method=syncfs, for the same reason). It
    // also flushes other dirty files there, which only costs their write-back.
    // SPEEDYDB_SYNCFS=off: per-file fsyncs.
    #[cfg(target_os = "linux")]
    if std::env::var("SPEEDYDB_SYNCFS").as_deref() != Ok("off") {
        use std::os::unix::fs::MetadataExt;
        use std::os::unix::io::AsRawFd;
        let mut seen = std::collections::BTreeSet::new();
        let r = (|| {
            for p in &files {
                let Some(d) = p.parent() else { continue };
                let Ok(m) = std::fs::metadata(d) else { continue };
                if seen.insert(m.dev()) {
                    let h = File::open(d)?;
                    // SAFETY: a valid open descriptor
                    if unsafe { libc::syncfs(h.as_raw_fd()) } != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
            }
            Ok(())
        })();
        if r.is_err() {
            PENDING.lock().unwrap().extend(files);
        } else {
            files.iter().for_each(|p| crate::storage::disk::synced(p));
            files.iter().filter_map(|p| p.parent()).for_each(crate::storage::disk::dir_synced);
        }
        return r;
    }
    let mut dirs = std::collections::BTreeSet::new();
    let r = (|| {
        for p in &files {
            // (write access: Windows flushes a file only through a handle that can write it)
            match std::fs::OpenOptions::new().write(true).open(p) {
                Ok(h) => {
                    h.sync_all()?;
                    crate::storage::disk::synced(p);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            }
            if let Some(d) = p.parent() {
                dirs.insert(d.to_path_buf());
            }
        }
        for d in &dirs {
            // a table dropped meanwhile (the list is shared by all tables)
            match fsync_dir(d) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                r => r?,
            }
        }
        Ok(())
    })();
    if r.is_err() {
        // tried again by the next save point
        PENDING.lock().unwrap().extend(files);
    }
    r
}

/// Make a rename or a newly created file in `dir` durable. On Linux/macOS a renamed or
/// created file can vanish after a power cut unless its directory is fsync'd too.
/// Windows (NTFS) journals the rename itself and cannot open directories as files: no-op.
pub fn fsync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let d = if dir.as_os_str().is_empty() { Path::new(".") } else { dir };
        File::open(d)?.sync_all()?;
    }
    crate::storage::disk::dir_synced(dir);
    Ok(())
}

/// `std::fs::rename`, retried for up to 10 s while Windows refuses it ("access denied"): a
/// directory cannot be renamed there while any file inside is open, and background work (an
/// index builder finishing, a virus scanner, the search indexer) holds files for a moment.
pub fn rename_retry(from: &Path, to: &Path) -> std::io::Result<()> {
    let mut tries = 0;
    loop {
        match crate::storage::disk::rename(from, to) {
            Err(e) if cfg!(windows) && e.kind() == std::io::ErrorKind::PermissionDenied && tries < 100 => {
                tries += 1;
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            r => return r,
        }
    }
}

/// fsync the directory that contains `path`.
pub fn fsync_parent(path: &Path) -> std::io::Result<()> {
    fsync_dir(path.parent().unwrap_or(Path::new("")))
}

#[repr(C)]
#[derive(Clone, Copy, Debug, bytemuck::Pod, bytemuck::Zeroable)]
pub struct GranuleZone {
    pub ts_min: u32,
    pub ts_max: u32,
    pub val_min: f32,
    pub val_max: f32,
    pub row_start: u32,
    pub row_count: u32,
    pub series_min: u32,
    pub series_max: u32,
}

#[allow(dead_code)]
/// Per-granule exact aggregates over **non-NaN rows only** (A1: "statistics as aggregates").
/// A granule whose actual `[ts_min, ts_max]` lies inside `[ts_lo, ts_hi]` and whose non-NaN
/// `val_min >= query_val_min` can answer the query without touching any of its 8,192 rows.
/// An all-NaN granule stores `val_min = f32::NAN`, so `is_covered` is always `false`.
///
/// NOTE: Safe today because `ColumnTable` is immutable after load and parts with deletion
/// vectors take the row-by-row path in `storage::Table::query_snapshot`. When deletion
/// vectors are wired into the fast path, aggregates MUST be adjusted or the granule treated
/// as not covered.
#[derive(Clone, Debug)]
pub struct GranuleAggs {
    pub counts: [u32; MAX_REGIONS as usize],
    pub sums: [f64; MAX_REGIONS as usize],
    pub ts_min: u32,
    pub ts_max: u32,
    /// Minimum over non-NaN values in this granule, or `f32::NAN` if no non-NaN rows exist.
    pub val_min: f32,
}

impl GranuleAggs {
    #[inline]
    #[cfg(test)]
    pub fn is_covered(&self, ts_lo: u32, ts_hi: u32, val_min: f32) -> bool {
        // Note: `val_min <= f32::NAN` and `f32::NAN <= x` are both false under IEEE-754.
        ts_lo <= self.ts_min && self.ts_max <= ts_hi && val_min <= self.val_min
    }
}

#[allow(dead_code)]
pub struct ColumnTable {
    pub row_count: usize,
    pub series_count: u32,
    /// Dictionary-encoded series ID (e.g., BLS series / ticker ID)
    pub series_id: Vec<u32>,
    /// Days since epoch (sortable, 32-bit GPU-native)
    pub timestamp: Vec<u32>,
    /// Region / group ID (0..64) for fast GROUP BY / pivots
    pub region_id: Vec<u32>,
    /// Metric value (f32)
    pub value: Vec<f32>,
    /// Sparse granule index (1 entry per 8,192 rows)
    pub zones: Vec<GranuleZone>,
    /// Per-granule non-NaN counts/sums and exact coverage bounds (built in parallel on load).
    pub aggs: Vec<GranuleAggs>,
}

fn invalid(msg: impl Into<String>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, msg.into())
}

/// Byte length of header + zones + columns for `row_count` rows, or None on overflow.
fn body_len(row_count: u64, zone_count: u64) -> Option<u64> {
    let zones = zone_count.checked_mul(std::mem::size_of::<GranuleZone>() as u64)?;
    let cols = row_count.checked_mul(16)?;
    HEADER_LEN.checked_add(zones)?.checked_add(cols)
}

impl ColumnTable {
    #[cfg(test)]
    /// Build a table from raw columns (any order); zone maps are computed here.
    pub fn from_columns(
        series_count: u32,
        timestamp: Vec<u32>,
        series_id: Vec<u32>,
        region_id: Vec<u32>,
        value: Vec<f32>,
    ) -> Self {
        let n = timestamp.len();
        assert!(
            series_id.len() == n && region_id.len() == n && value.len() == n,
            "column lengths differ"
        );
        assert!(n <= u32::MAX as usize, "row_start is u32: at most 4,294,967,295 rows per part");
        assert!(
            region_id.iter().all(|&r| r < MAX_REGIONS),
            "region ids must be < {MAX_REGIONS} in this version"
        );
        let zones = build_zones(&timestamp, &series_id, &value);
        let aggs = build_granule_aggs(&timestamp, &region_id, &value);
        Self { row_count: n, series_count, series_id, timestamp, region_id, value, zones, aggs }
    }

    /// Memory consumed by the per-granule aggregate table (bytes).
    #[allow(dead_code)]
    pub fn aggs_memory_bytes(&self) -> usize {
        self.aggs.len() * std::mem::size_of::<GranuleAggs>()
    }

    #[cfg(test)]
    /// Generate a deterministic BLS-style time-series dataset, ordered by timestamp_day
    /// (series interleaved within each day), like an append-only MergeTree part.
    pub fn generate_bls(row_count: usize, series_count: u32) -> Self {
        let mut series_id = Vec::with_capacity(row_count);
        let mut timestamp = Vec::with_capacity(row_count);
        let mut region_id = Vec::with_capacity(row_count);
        let mut value = Vec::with_capacity(row_count);

        let mut rng: u64 = 0x5EED_CAFE_BABE_1234;
        let mut next_u32 = || -> u32 {
            rng ^= rng >> 12;
            rng ^= rng << 25;
            rng ^= rng >> 27;
            (rng.wrapping_mul(0x2545F4914F6CDD1D) >> 32) as u32
        };

        let start_day: u32 = 10_000;
        let num_days: u32 = 10_000;

        for i in 0..row_count {
            let day = start_day + ((i as u64 * num_days as u64) / row_count.max(1) as u64) as u32;
            let s = (i as u32) % series_count;
            let r = s % 64;
            let noise = (next_u32() as f32) / (u32::MAX as f32);
            let trend = (day - start_day) as f32 * 0.005;
            let v = 100.0 + (r as f32) * 1.5 + trend + (noise - 0.5) * 40.0;

            timestamp.push(day);
            series_id.push(s);
            region_id.push(r);
            value.push(v);
        }

        Self::from_columns(series_count, timestamp, series_id, region_id, value)
    }

    #[cfg(test)]
    /// Smallest and largest timestamp in the table (from zone maps), or None if empty.
    pub fn ts_range(&self) -> Option<(u32, u32)> {
        let lo = self.zones.iter().map(|z| z.ts_min).min()?;
        let hi = self.zones.iter().map(|z| z.ts_max).max()?;
        Some((lo, hi))
    }

    #[cfg(test)]
    /// Write the part atomically (tmp file + fsync + rename) with a CRC32 footer.
    pub fn save_spdb(&self, path: &Path) -> std::io::Result<u64> {
        let tmp = path.with_extension("spdb.tmp");
        {
            let file = File::create(&tmp)?;
            let mut w = CrcWriter {
                inner: BufWriter::with_capacity(8 * 1024 * 1024, file),
                crc: crc32fast::Hasher::new(),
            };

            w.write_all(MAGIC)?;
            w.write_all(&(self.row_count as u64).to_le_bytes())?;
            w.write_all(&self.series_count.to_le_bytes())?;
            w.write_all(&(self.zones.len() as u32).to_le_bytes())?;
            w.write_all(bytemuck::cast_slice(&self.zones))?;
            w.write_all(bytemuck::cast_slice(&self.timestamp))?;
            w.write_all(bytemuck::cast_slice(&self.series_id))?;
            w.write_all(bytemuck::cast_slice(&self.region_id))?;
            w.write_all(bytemuck::cast_slice(&self.value))?;

            let crc = w.crc.clone().finalize();
            let mut inner = w.inner;
            inner.write_all(FOOTER_MAGIC)?;
            inner.write_all(&crc.to_le_bytes())?;
            inner.write_all(&0u32.to_le_bytes())?;
            let file = inner.into_inner().map_err(|e| e.into_error())?;
            file.sync_all()?;
        }
        std::fs::rename(&tmp, path)?;
        fsync_parent(path)?;
        Ok(std::fs::metadata(path)?.len())
    }

    /// Load a part, validating the header against the file size BEFORE allocating, and
    /// verifying the CRC32 footer when present.
    pub fn load_spdb(path: &Path) -> std::io::Result<Self> {
        let file = File::open(path)?;
        let file_len = file.metadata()?.len();
        let mut r = CrcReader {
            inner: BufReader::with_capacity(8 * 1024 * 1024, file),
            crc: crc32fast::Hasher::new(),
        };

        if file_len < HEADER_LEN {
            return Err(invalid("file too small for an SPDB header"));
        }
        let mut header = [0u8; HEADER_LEN as usize];
        r.read_exact(&mut header)?;
        if &header[0..8] != MAGIC {
            return Err(invalid("invalid SpeedyDB file magic"));
        }
        let row_count = u64::from_le_bytes(header[8..16].try_into().unwrap());
        let series_count = u32::from_le_bytes(header[16..20].try_into().unwrap());
        let zone_count = u32::from_le_bytes(header[20..24].try_into().unwrap()) as u64;

        if row_count > u32::MAX as u64 {
            return Err(invalid(format!("row_count {row_count} exceeds the u32 row index limit")));
        }
        let expected_zones = row_count.div_ceil(GRANULE_SIZE as u64);
        if zone_count != expected_zones {
            return Err(invalid(format!(
                "zone_count {zone_count} does not match row_count {row_count} (expected {expected_zones})"
            )));
        }
        let body = body_len(row_count, zone_count).ok_or_else(|| invalid("header sizes overflow"))?;
        let has_footer = if file_len == body {
            false
        } else if file_len == body + FOOTER_LEN {
            true
        } else {
            return Err(invalid(format!(
                "file is {file_len} bytes but the header describes {body} (+{FOOTER_LEN} footer): truncated or corrupt"
            )));
        };

        let n = row_count as usize;
        let mut zones = vec![GranuleZone::zeroed(); zone_count as usize];
        r.read_exact(bytemuck::cast_slice_mut(&mut zones))?;
        let mut timestamp = vec![0u32; n];
        r.read_exact(bytemuck::cast_slice_mut(&mut timestamp))?;
        let mut series_id = vec![0u32; n];
        r.read_exact(bytemuck::cast_slice_mut(&mut series_id))?;
        let mut region_id = vec![0u32; n];
        r.read_exact(bytemuck::cast_slice_mut(&mut region_id))?;
        let mut value = vec![0.0f32; n];
        r.read_exact(bytemuck::cast_slice_mut(&mut value))?;

        if has_footer {
            let computed = r.crc.clone().finalize();
            let mut footer = [0u8; FOOTER_LEN as usize];
            r.inner.read_exact(&mut footer)?;
            if &footer[0..8] != FOOTER_MAGIC {
                return Err(invalid("bad footer magic"));
            }
            let stored = u32::from_le_bytes(footer[8..12].try_into().unwrap());
            if stored != computed {
                return Err(invalid(format!(
                    "CRC mismatch: stored {stored:#010x}, computed {computed:#010x} — file is corrupt"
                )));
            }
        }

        if let Some(bad) = region_id.iter().find(|&&r| r >= MAX_REGIONS) {
            return Err(invalid(format!(
                "region_id {bad} found: this version supports region ids 0..{MAX_REGIONS} (would silently alias)"
            )));
        }

        for (i, z) in zones.iter().enumerate() {
            let start = (i * GRANULE_SIZE) as u64;
            let count = (row_count - start).min(GRANULE_SIZE as u64);
            if z.row_start as u64 != start || z.row_count as u64 != count {
                return Err(invalid(format!("zone {i} has row_start/row_count inconsistent with the granule size")));
            }
        }

        let aggs = build_granule_aggs(&timestamp, &region_id, &value);
        Ok(Self { row_count: n, series_count, series_id, timestamp, region_id, value, zones, aggs })
    }
}

use bytemuck::Zeroable;

#[cfg(test)]
struct CrcWriter<W: Write> {
    inner: W,
    crc: crc32fast::Hasher,
}
#[cfg(test)]
impl<W: Write> Write for CrcWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.crc.update(&buf[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

struct CrcReader<R: Read> {
    inner: R,
    crc: crc32fast::Hasher,
}
impl<R: Read> Read for CrcReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.crc.update(&buf[..n]);
        Ok(n)
    }
}

#[cfg(test)]
/// Read the whole file bypassing the OS page cache, to measure real disk throughput.
/// Returns (bytes, milliseconds). On non-Windows platforms this is a normal (possibly
/// cached) read and says so via the returned flag.
pub fn cold_read_throughput(path: &Path) -> std::io::Result<(u64, f64, bool)> {
    let t0 = std::time::Instant::now();
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_NO_BUFFERING: u32 = 0x2000_0000;
        const FILE_FLAG_SEQUENTIAL_SCAN: u32 = 0x0800_0000;
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_NO_BUFFERING | FILE_FLAG_SEQUENTIAL_SCAN)
            .open(path)?;
        // Unbuffered I/O needs sector-aligned buffers and sizes: use a 4 KiB-aligned 8 MiB buffer.
        const CHUNK: usize = 8 * 1024 * 1024;
        let layout = std::alloc::Layout::from_size_align(CHUNK, 4096).unwrap();
        // SAFETY: layout has non-zero size; buffer is freed below and never aliased.
        let ptr = unsafe { std::alloc::alloc(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        let buf = unsafe { std::slice::from_raw_parts_mut(ptr, CHUNK) };
        let mut total = 0u64;
        let res = loop {
            match f.read(buf) {
                Ok(0) => break Ok(()),
                Ok(n) => total += n as u64,
                Err(e) => break Err(e),
            }
        };
        unsafe { std::alloc::dealloc(ptr, layout) };
        res?;
        Ok((total, t0.elapsed().as_secs_f64() * 1000.0, true))
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let mut f = File::open(path)?;
        let len = f.metadata()?.len() as libc::off_t;
        // SAFETY: fd is valid for the lifetime of `f`; posix_fadvise takes no pointers.
        let rc = unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, len, libc::POSIX_FADV_DONTNEED) };
        let evicted = rc == 0;
        let mut buf = vec![0u8; 8 * 1024 * 1024];
        let mut total = 0u64;
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            total += n as u64;
        }
        Ok((total, t0.elapsed().as_secs_f64() * 1000.0, evicted))
    }
    #[cfg(all(not(windows), not(target_os = "linux")))]
    {
        let mut f = File::open(path)?;
        let mut buf = vec![0u8; 8 * 1024 * 1024];
        let mut total = 0u64;
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            total += n as u64;
        }
        Ok((total, t0.elapsed().as_secs_f64() * 1000.0, false))
    }
}

pub fn build_granule_aggs(
    timestamp: &[u32],
    region_id: &[u32],
    value: &[f32],
) -> Vec<GranuleAggs> {
    use rayon::prelude::*;
    let n = timestamp.len();
    let num_zones = n.div_ceil(GRANULE_SIZE);
    (0..num_zones)
        .into_par_iter()
        .map(|z| {
            let start = z * GRANULE_SIZE;
            let end = (start + GRANULE_SIZE).min(n);
            let mut counts = [0u32; MAX_REGIONS as usize];
            let mut sums = [0.0f64; MAX_REGIONS as usize];
            let mut ts_min = u32::MAX;
            let mut ts_max = u32::MIN;
            let mut v_min = f32::INFINITY;
            let mut any_valid = false;
            for i in start..end {
                let t = timestamp[i];
                if t < ts_min { ts_min = t; }
                if t > ts_max { ts_max = t; }
                let v = value[i];
                if !v.is_nan() {
                    any_valid = true;
                    if v < v_min { v_min = v; }
                    let r = (region_id[i] as usize) & (MAX_REGIONS as usize - 1);
                    counts[r] += 1;
                    sums[r] += v as f64;
                }
            }
            GranuleAggs {
                counts,
                sums,
                ts_min,
                ts_max,
                val_min: if any_valid { v_min } else { f32::NAN },
            }
        })
        .collect()
}

#[cfg(test)]
fn build_zones(timestamp: &[u32], series_id: &[u32], value: &[f32]) -> Vec<GranuleZone> {
    let n = timestamp.len();
    let num_zones = n.div_ceil(GRANULE_SIZE);
    let mut zones = Vec::with_capacity(num_zones);

    for z in 0..num_zones {
        let start = z * GRANULE_SIZE;
        let end = (start + GRANULE_SIZE).min(n);

        let mut ts_min = u32::MAX;
        let mut ts_max = u32::MIN;
        let mut s_min = u32::MAX;
        let mut s_max = u32::MIN;
        let mut v_min = f32::INFINITY;
        let mut v_max = f32::NEG_INFINITY;

        for i in start..end {
            let t = timestamp[i];
            ts_min = ts_min.min(t);
            ts_max = ts_max.max(t);
            let s = series_id[i];
            s_min = s_min.min(s);
            s_max = s_max.max(s);
            // NaN never satisfies `v >= x`, so ignoring it keeps pruning sound.
            let v = value[i];
            if v < v_min { v_min = v; }
            if v > v_max { v_max = v; }
        }

        zones.push(GranuleZone {
            ts_min,
            ts_max,
            val_min: v_min,
            val_max: v_max,
            row_start: start as u32,
            row_count: (end - start) as u32,
            series_min: s_min,
            series_max: s_max,
        });
    }

    zones
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("speedydb_test_{}_{}.spdb", name, std::process::id()))
    }

    #[test]
    fn roundtrip_with_footer() {
        let t = ColumnTable::generate_bls(20_000, 100);
        let p = tmp_path("roundtrip");
        let len = t.save_spdb(&p).unwrap();
        assert_eq!(len, body_len(20_000, 3).unwrap() + FOOTER_LEN);
        let l = ColumnTable::load_spdb(&p).unwrap();
        assert_eq!(l.row_count, 20_000);
        assert_eq!(l.timestamp, t.timestamp);
        assert_eq!(l.value, t.value);
        assert_eq!(l.zones.len(), 3);
        std::fs::remove_file(&p).ok();
    }

    #[test]
    fn legacy_file_without_footer_loads() {
        let t = ColumnTable::generate_bls(9_000, 10);
        let p = tmp_path("legacy");
        t.save_spdb(&p).unwrap();
        let bytes = std::fs::read(&p).unwrap();
        std::fs::write(&p, &bytes[..bytes.len() - FOOTER_LEN as usize]).unwrap();
        assert_eq!(ColumnTable::load_spdb(&p).unwrap().row_count, 9_000);
        std::fs::remove_file(&p).ok();
    }

    #[test]
    fn corrupt_byte_is_detected() {
        let t = ColumnTable::generate_bls(9_000, 10);
        let p = tmp_path("corrupt");
        t.save_spdb(&p).unwrap();
        let mut bytes = std::fs::read(&p).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0xFF;
        std::fs::write(&p, &bytes).unwrap();
        let err = ColumnTable::load_spdb(&p).err().expect("must fail");
        assert!(err.to_string().contains("CRC mismatch"), "{err}");
        std::fs::remove_file(&p).ok();
    }

    #[test]
    fn huge_row_count_is_rejected_without_allocating() {
        let p = tmp_path("huge");
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&(4_000_000_000u64).to_le_bytes());
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&(4_000_000_000u64.div_ceil(8192) as u32).to_le_bytes());
        std::fs::write(&p, &bytes).unwrap();
        let err = ColumnTable::load_spdb(&p).err().expect("must fail");
        assert!(err.to_string().contains("truncated or corrupt"), "{err}");
        std::fs::remove_file(&p).ok();
    }

    #[test]
    fn truncated_file_is_rejected() {
        let t = ColumnTable::generate_bls(9_000, 10);
        let p = tmp_path("trunc");
        t.save_spdb(&p).unwrap();
        let bytes = std::fs::read(&p).unwrap();
        std::fs::write(&p, &bytes[..bytes.len() - 100]).unwrap();
        assert!(ColumnTable::load_spdb(&p).is_err());
        std::fs::remove_file(&p).ok();
    }
}
