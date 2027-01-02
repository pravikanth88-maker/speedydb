//! Online backup, integrity verification (`backup-check`), and point-in-time restore (`restore`).
//!
//! Covers both column tables (`gtable`) and application tables (`rows`) plus `txlog`:
//! - Files are written into a staging directory (`<dest>.tmp`).
//! - `BACKUP_MANIFEST.json` listing every file's relative path, byte size, and CRC32 is written
//!   last and fsynced before atomically renaming `<dest>.tmp` to `<dest>`.
//! - Any partial backup (missing manifest, truncated/corrupted file, or stray file) fails
//!   `backup_check`.
//! - `restore` refuses to write into a non-empty directory, checks the backup first, copies files,
//!   and optionally replays archived row-store WAL segments up to `--to <RFC3339>`.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::gtable::Tables;
use crate::rows::Store;

pub const MANIFEST_FILE: &str = "BACKUP_MANIFEST.json";

#[derive(Clone, Debug)]
struct Entry {
    rel: String,
    size: u64,
    crc32: u32,
}

fn hash_file(path: &Path) -> Result<(u64, u32), String> {
    let mut f = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut hasher = crc32fast::Hasher::new();
    let mut buf = vec![0u8; 64 * 1024];
    let mut size = 0u64;
    loop {
        let n = f.read(&mut buf).map_err(|e| format!("read {}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        size += n as u64;
    }
    Ok((size, hasher.finalize()))
}

fn copy_and_sync(from: &Path, to: &Path) -> Result<u64, String> {
    if let Some(p) = to.parent() {
        fs::create_dir_all(p).map_err(|e| format!("mkdir {}: {e}", p.display()))?;
    }
    let n = fs::copy(from, to).map_err(|e| format!("copy {} to {}: {e}", from.display(), to.display()))?;
    let f = OpenOptions::new().write(true).open(to).map_err(|e| format!("open {}: {e}", to.display()))?;
    f.sync_all().map_err(|e| format!("sync {}: {e}", to.display()))?;
    Ok(n)
}

fn files_under(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut out = Vec::new();
    if !dir.exists() {
        return Ok(out);
    }
    let mut stack = vec![PathBuf::new()];
    while let Some(rel) = stack.pop() {
        let rd = match fs::read_dir(dir.join(&rel)) {
            Ok(r) => r,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("{}: {e}", dir.join(&rel).display())),
        };
        for e in rd.flatten() {
            let r = rel.join(e.file_name());
            match e.file_type() {
                Ok(t) if t.is_dir() => stack.push(r),
                Ok(t) if t.is_file() => out.push(r),
                _ => {}
            }
        }
    }
    out.sort();
    Ok(out)
}

fn json_esc(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            c => o.push(c),
        }
    }
    o
}

/// Online backup of both column tables (`tables`) and application tables (`rows`, if open).
pub fn backup_all(tables: &Tables, rows: Option<&Arc<Store>>, dest: &Path) -> Result<String, String> {
    let root = tables.data_dir.as_ref().ok_or("backup needs a server with --data-dir")?;
    if dest.exists() {
        return Err(format!("{} exists: back up into a new directory", dest.display()));
    }
    let abs = |p: &Path| std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf());
    if abs(dest).starts_with(abs(root)) {
        return Err("the backup directory cannot be inside the data directory".into());
    }
    let t0 = Instant::now();
    // (a name of its own: `<dest>.tmp` may be somebody's folder)
    let stage = PathBuf::from(format!("{}.unfinished-{}", dest.display(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis()));
    fs::create_dir_all(&stage).map_err(|e| format!("create {}: {e}", stage.display()))?;

    let list: Vec<(String, Arc<crate::gtable::GTable>)> = {
        let mut v: Vec<_> = tables.map.read().unwrap().iter().map(|(n, t)| (n.clone(), t.clone())).collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    };

    // Held until everything is copied: a transaction over several tables that commits meanwhile
    // would be in one table's files and not in the transaction log copied first.
    // (a commit waits for the gate with the lock on commits held: the same order here, or each waits
    // for the other for ever)
    let commits = rows.map(|s| s.no_commits());
    let gate = crate::gtable::txn::gate().blocking_write();
    let still = rows.map(|s| s.deleting.lock().unwrap());
    let (row_files, txlog_files) = {
        let rf = match rows {
            Some(store) => Some(store.list_backup_files_held(commits.as_ref().unwrap())?),
            None => None,
        };
        let tf = files_under(&root.join("txlog"))?;
        (rf, tf)
    };
    drop(commits);

    let mut copied_bytes = 0u64;
    let mut table_names = Vec::new();

    for rel in &txlog_files {
        copied_bytes += copy_and_sync(&root.join("txlog").join(rel), &stage.join("txlog").join(rel))?;
    }

    let mut checkpoint_ms = 0;
    if let Some((ckpts, wals)) = row_files {
        for p in &ckpts {
            let t = fs::metadata(p).and_then(|m| m.modified()).map_err(|e| format!("{}: {e}", p.display()))?;
            checkpoint_ms = checkpoint_ms.max(t.duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64);
        }
        for p in ckpts {
            if let Some(name) = p.file_name() {
                copied_bytes += copy_and_sync(&p, &stage.join("rows").join(name))?;
            }
        }
        for p in wals {
            if let Some(name) = p.file_name() {
                copied_bytes += copy_and_sync(&p, &stage.join("rows").join("wal").join(name))?;
            }
        }
    }

    for (name, t) in &list {
        if t.dir.parent().map(abs) != Some(abs(root)) {
            continue;
        }
        let c = t.backup_into(&stage.join(name))?;
        copied_bytes += c.bytes;
        table_names.push(name.clone());
    }

    drop(still);
    drop(gate);
    if root.join(crate::repl::EPOCH_FILE).exists() {
        copied_bytes += copy_and_sync(&root.join(crate::repl::EPOCH_FILE), &stage.join(crate::repl::EPOCH_FILE))?;
    }

    // Write manifest with exact sizes and CRC32 checksums last.
    let mut entries = Vec::new();
    for rel in files_under(&stage)? {
        let norm = rel.to_string_lossy().replace('\\', "/");
        if norm == MANIFEST_FILE {
            continue;
        }
        let (size, crc32) = hash_file(&stage.join(&rel))?;
        entries.push(Entry { rel: norm, size, crc32 });
    }

    let at_ms = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0);
    let mut manifest = String::new();
    manifest.push_str("{\n");
    manifest.push_str(&format!("  \"format\": {},\n", crate::gtable::backup::FORMAT));
    manifest.push_str(&format!("  \"at_unix_ms\": {at_ms},\n  \"rows_checkpoint_ms\": {checkpoint_ms},\n"));
    let t_json: Vec<String> = table_names.iter().map(|n| format!("\"{}\"", json_esc(n))).collect();
    manifest.push_str(&format!("  \"tables\": [{}],\n", t_json.join(", ")));
    manifest.push_str("  \"files\": [\n");
    for (i, e) in entries.iter().enumerate() {
        let comma = if i + 1 < entries.len() { "," } else { "" };
        manifest.push_str(&format!(
            "    {{\"path\": \"{}\", \"size\": {}, \"crc32\": {}}}{comma}\n",
            json_esc(&e.rel),
            e.size,
            e.crc32
        ));
    }
    manifest.push_str("  ]\n}\n");

    let manifest_path = stage.join(MANIFEST_FILE);
    {
        use std::io::Write;
        let mut f = File::create(&manifest_path).map_err(|e| format!("create manifest: {e}"))?;
        f.write_all(manifest.as_bytes()).map_err(|e| format!("write manifest: {e}"))?;
        f.sync_all().map_err(|e| format!("sync manifest: {e}"))?;
    }
    let _ = crate::format::fsync_dir(&stage);
    fs::rename(&stage, dest).map_err(|e| format!("rename {} -> {}: {e}", stage.display(), dest.display()))?;
    let _ = crate::format::fsync_parent(dest);

    Ok(format!(
        "{{\"to\":\"{}\",\"tables\":{},\"files\":{},\"copied_bytes\":{},\"ms\":{:.1}}}",
        json_esc(&dest.display().to_string()),
        table_names.len(),
        entries.len(),
        copied_bytes,
        t0.elapsed().as_secs_f64() * 1e3
    ))
}

/// Verifies every file size and CRC32 listed in `BACKUP_MANIFEST.json`.
pub fn backup_check(dir: &Path) -> Result<String, String> {
    let manifest_path = dir.join(MANIFEST_FILE);
    if !manifest_path.exists() {
        return Err(format!("incomplete backup: missing {MANIFEST_FILE} in {}", dir.display()));
    }
    let text = fs::read_to_string(&manifest_path).map_err(|e| format!("read manifest: {e}"))?;
    let v: serde_json::Value = serde_json::from_str(&text).map_err(|e| format!("corrupt manifest JSON: {e}"))?;
    let files = v.get("files").and_then(|f| f.as_array()).ok_or("manifest missing `files` array")?;

    let mut expected: BTreeMap<String, (u64, u32)> = BTreeMap::new();
    for item in files {
        let p = item.get("path").and_then(|x| x.as_str()).ok_or("manifest entry missing path")?;
        let size = item.get("size").and_then(|x| x.as_u64()).ok_or("manifest entry missing size")?;
        let crc = item.get("crc32").and_then(|x| x.as_u64()).ok_or("manifest entry missing crc32")? as u32;
        expected.insert(p.to_string(), (size, crc));
    }

    for (rel, (exp_size, exp_crc)) in &expected {
        let full = dir.join(rel);
        if !full.exists() {
            return Err(format!("backup missing file: {rel}"));
        }
        let (got_size, got_crc) = hash_file(&full)?;
        if got_size != *exp_size {
            return Err(format!("backup size mismatch for {rel}: expected {exp_size}, got {got_size}"));
        }
        if got_crc != *exp_crc {
            return Err(format!("backup checksum mismatch for {rel}: expected {exp_crc:#010x}, got {got_crc:#010x}"));
        }
    }

    // Detect stray files not in manifest.
    for rel in files_under(dir)? {
        let norm = rel.to_string_lossy().replace('\\', "/");
        if norm != MANIFEST_FILE && !expected.contains_key(&norm) {
            return Err(format!("backup contains unexpected file: {norm}"));
        }
    }

    Ok(format!("{{\"ok\":true,\"files\":{}}}", expected.len()))
}

/// Parses an ISO-8601 / RFC-3339 UTC timestamp like `2026-12-31 12:00:00Z` or `2026-12-31T12:00:00Z`.
pub fn parse_utc_ms(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let s = s.strip_suffix('Z').or_else(|| s.strip_suffix('z')).unwrap_or(s);
    let (date, time) = s
        .split_once('T')
        .or_else(|| s.split_once(' '))
        .ok_or_else(|| format!("invalid timestamp '{s}': expected YYYY-MM-DD HH:MM:SSZ"))?;
    let mut dp = date.split('-');
    let y: i64 = dp.next().ok_or("bad date")?.parse().map_err(|_| "bad year")?;
    let m: u32 = dp.next().ok_or("bad date")?.parse().map_err(|_| "bad month")?;
    let d: u32 = dp.next().ok_or("bad date")?.parse().map_err(|_| "bad day")?;
    let mut tp = time.split(':');
    let hh: u64 = tp.next().ok_or("bad time")?.parse().map_err(|_| "bad hour")?;
    let mm: u64 = tp.next().ok_or("bad time")?.parse().map_err(|_| "bad minute")?;
    let ss_part = tp.next().ok_or("bad time")?;
    let (ss, frac_ms) = match ss_part.split_once('.') {
        Some((sec, frac)) => {
            let f = &frac[..frac.len().min(3)];
            let padded = format!("{f:0<3}");
            (sec.parse::<u64>().map_err(|_| "bad second")?, padded.parse::<u64>().map_err(|_| "bad ms")?)
        }
        None => (ss_part.parse::<u64>().map_err(|_| "bad second")?, 0),
    };
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) || hh > 23 || mm > 59 || ss > 59 {
        return Err(format!("timestamp out of range: '{s}'"));
    }
    // Howard Hinnant's days_from_civil.
    let yr = if m <= 2 { y - 1 } else { y };
    let era = yr.div_euclid(400);
    let yoe = yr.rem_euclid(400) as u64;
    let mp = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe as i64 - 719_468;
    if days < 0 {
        return Err(format!("timestamp before Unix epoch: '{s}'"));
    }
    Ok(days as u64 * 86_400_000 + (hh * 3600 + mm * 60 + ss) * 1000 + frac_ms)
}

/// Restores a verified backup into `new_dir` (which must not exist or must be empty).
/// If `to_ts` is given, replays row-store WAL segments (including any in `SPEEDYDB_WAL_ARCHIVE`)
/// up to that UTC timestamp and writes a fresh checkpoint.
pub fn restore(backup: &Path, new_dir: &Path, to_ts: Option<&str>) -> Result<String, String> {
    if new_dir.exists() {
        let mut rd = fs::read_dir(new_dir).map_err(|e| format!("{}: {e}", new_dir.display()))?;
        if rd.next().is_some() {
            return Err(format!("refusing to restore into non-empty directory {}", new_dir.display()));
        }
    }
    backup_check(backup)?;
    let stop_at_ms = match to_ts {
        Some(t) => Some(parse_utc_ms(t)?),
        None => None,
    };

    if let Some(to) = stop_at_ms {
        let text = fs::read_to_string(backup.join(MANIFEST_FILE)).map_err(|e| format!("read manifest: {e}"))?;
        let v: serde_json::Value = serde_json::from_str(&text).map_err(|e| format!("corrupt manifest JSON: {e}"))?;
        if v["tables"].as_array().is_some_and(|t| !t.is_empty()) {
            return Err("--to: this backup has column tables, which cannot be taken back to a moment yet; restore without --to".into());
        }
        if v["rows_checkpoint_ms"].as_u64().is_some_and(|c| to < c) {
            return Err("--to: that moment is before what this backup starts from; take an older backup".into());
        }
    }

    fs::create_dir_all(new_dir).map_err(|e| format!("create {}: {e}", new_dir.display()))?;
    let mut copied = 0usize;
    for rel in files_under(backup)? {
        let norm = rel.to_string_lossy().replace('\\', "/");
        if norm == MANIFEST_FILE {
            continue;
        }
        copy_and_sync(&backup.join(&rel), &new_dir.join(&rel))?;
        copied += 1;
    }

    // (it may become a standby: `mirror::prepare`)
    fs::write(new_dir.join(crate::mirror::RESTORED), b"").map_err(|e| e.to_string())?;

    if let Some(limit_ms) = stop_at_ms {
        let rows_dir = new_dir.join("rows");
        if let Ok(archive) = std::env::var("SPEEDYDB_WAL_ARCHIVE")
            && !archive.trim().is_empty()
        {
            let src_wal = PathBuf::from(archive.trim()).join("rows");
            let dst_wal = rows_dir.join("wal");
            if src_wal.exists() {
                fs::create_dir_all(&dst_wal).map_err(|e| e.to_string())?;
                for e in fs::read_dir(&src_wal).map_err(|e| e.to_string())?.flatten() {
                    let target = dst_wal.join(e.file_name());
                    if !target.exists() {
                        copy_and_sync(&e.path(), &target)?;
                    }
                }
            }
        }
        if rows_dir.exists() {
            let store = Store::open_until(&rows_dir, Some(limit_ms))?;
            store.checkpoint()?;
        }
    }

    Ok(format!(
        "{{\"restored\":true,\"files\":{},\"to\":{}}}",
        copied,
        to_ts.map_or("null".to_string(), |s| format!("\"{}\"", json_esc(s)))
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_utc_timestamp_roundtrip() {
        let ms = parse_utc_ms("2026-12-31 12:00:00Z").unwrap();
        assert_eq!(ms, 1798718400_000);
        assert_eq!(parse_utc_ms("1970-01-01T00:00:00Z").unwrap(), 0);
        assert!(parse_utc_ms("not-a-date").is_err());
    }

    #[test]
    fn backup_check_detects_missing_and_corrupt_files() {
        let dir = std::env::temp_dir().join(format!("speedydb_bkcheck_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let data = b"hello world";
        fs::write(dir.join("a.bin"), data).unwrap();
        let crc = crc32fast::hash(data);
        let manifest = format!(
            "{{\"format\":1,\"at_unix_ms\":0,\"tables\":[],\"files\":[{{\"path\":\"a.bin\",\"size\":{},\"crc32\":{crc}}}]}}",
            data.len()
        );
        // Without manifest: rejected.
        assert!(backup_check(&dir).is_err());
        fs::write(dir.join(MANIFEST_FILE), manifest).unwrap();
        assert!(backup_check(&dir).is_ok());

        // Corrupted byte: rejected.
        fs::write(dir.join("a.bin"), b"hello worlX").unwrap();
        assert!(backup_check(&dir).is_err());

        // Restore refuses non-empty target.
        fs::write(dir.join("a.bin"), data).unwrap();
        let dst = std::env::temp_dir().join(format!("speedydb_bkdst_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dst);
        fs::create_dir_all(&dst).unwrap();
        fs::write(dst.join("keep.txt"), b"x").unwrap();
        assert!(restore(&dir, &dst, None).is_err());
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&dst);
    }
}
