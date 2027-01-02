//! Online backup of a data directory (R7, A5), and the on-disk format version.
//!
//! `POST /backup?to=<dir>` (admin) or [`backup`] copies every table while ingest and queries go on:
//!
//! - Part files (Vortex, `.dash`, projections, skip indexes) never change once written: they are
//!   hard-linked when the destination is on the same volume, copied otherwise.
//! - The WAL, the dictionaries and the transaction log are appended in place: they are copied,
//!   so writes after the backup never reach it.
//! - Each table is copied under its fold and merge locks: no MANIFEST write or WAL pruning
//!   happens meanwhile, so its MANIFEST, parts and WAL agree. Rows committed during the copy
//!   are in the backup or not, whole (a torn last WAL record is dropped on open).
//! - Multi-table transactions: the backup holds the commit gate (no transaction becomes visible
//!   while it runs) and copies the transaction log first. A transaction is in the backup only if
//!   its commit record is, and then its prepared rows are in every table's WAL (they are written
//!   before the commit record); one that commits later is skipped in every table on restore.
//!
//! Restore: start the server with `--data-dir <backup>`; opening replays each WAL past its parts.
//! Holding the gate pauses transaction commits (not single-table ingest or queries) for the
//! copy, which is short when the files are linked.
//!
//! Format: MANIFEST starts with `format <n>`. A binary reads formats up to [`FORMAT`] (no line:
//! format 0, the layout before the version line) and refuses newer ones with a message saying
//! so, instead of misreading them.

use super::{GTable, Tables};
use std::path::{Path, PathBuf};

/// The table format this binary writes; it reads every format up to it.
pub const FORMAT: u32 = 1;

/// What a backup did.
#[derive(Debug, Default, Clone, Copy)]
pub struct Copied {
    pub files: usize,
    pub linked: usize,
    pub bytes: u64,
}

fn copy_file(from: &Path, to: &Path, link: bool, c: &mut Copied) -> Result<(), String> {
    if let Some(p) = to.parent() {
        std::fs::create_dir_all(p).map_err(|e| format!("{}: {e}", p.display()))?;
    }
    c.files += 1;
    if link && std::fs::hard_link(from, to).is_ok() {
        c.linked += 1;
        return Ok(());
    }
    let n = std::fs::copy(from, to).map_err(|e| format!("copy {} to {}: {e}", from.display(), to.display()))?;
    c.bytes += n;
    // write access: Windows refuses to flush a file opened read-only
    let f = std::fs::OpenOptions::new().write(true).open(to).map_err(|e| format!("{}: {e}", to.display()))?;
    f.sync_all().map_err(|e| format!("{}: {e}", to.display()))
}

/// Every file under `dir`, relative to it.
fn files_under(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut out = Vec::new();
    let mut stack = vec![PathBuf::new()];
    while let Some(rel) = stack.pop() {
        let rd = match std::fs::read_dir(dir.join(&rel)) {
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

impl GTable {
    /// Calls `f` with the paths of this table's files while no MANIFEST is written and no log
    /// taken away. (Merges may run: what they delete is not in the MANIFEST any more.)
    pub fn still<T>(&self, f: impl FnOnce(Vec<PathBuf>) -> Result<T, String>) -> Result<T, String> {
        let _f = self.fold.lock().unwrap();
        f(files_under(&self.dir)?)
    }

    /// This table's files into `dest` (a new directory), consistent as described above.
    pub fn backup_into(&self, dest: &Path) -> Result<Copied, String> {
        // the same order as merges, which take the fold lock inside the merge lock
        let _m = self.merging.lock().unwrap();
        let _f = self.fold.lock().unwrap();
        let mut c = Copied::default();
        for rel in files_under(&self.dir)? {
            let s = rel.to_string_lossy().replace('\\', "/");
            // never-changing part files: linked; a file a fold is still writing is not in the
            // MANIFEST and is removed when the backup is opened
            let immutable = s.starts_with("parts/");
            if s.starts_with("trash/") || s.ends_with(".tmp") {
                continue;
            }
            match copy_file(&self.dir.join(&rel), &dest.join(&rel), immutable, &mut c) {
                Ok(()) => {}
                // a file a fold or merge removed meanwhile (not in the MANIFEST we copy)
                Err(_) if !self.dir.join(&rel).exists() => c.files -= 1,
                Err(e) => return Err(e),
            }
        }
        Ok(c)
    }
}

/// Backs up every table of `tables` (and the transaction log) into `dest`, which must not exist
/// yet and must not be inside the data directory. Returns a JSON summary.
pub fn backup(tables: &Tables, dest: &Path) -> Result<String, String> {
    let root = tables.data_dir.as_ref().ok_or("backup needs a server with --data-dir")?;
    if dest.exists() {
        return Err(format!("{} exists: back up into a new directory", dest.display()));
    }
    let abs = |p: &Path| std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf());
    if abs(dest).starts_with(abs(root)) {
        return Err("the backup directory cannot be inside the data directory (it would load as a table)".into());
    }
    let t0 = std::time::Instant::now();
    std::fs::create_dir_all(dest).map_err(|e| format!("{}: {e}", dest.display()))?;
    let list: Vec<(String, std::sync::Arc<GTable>)> = {
        let mut v: Vec<_> = tables.map.read().unwrap().iter().map(|(n, t)| (n.clone(), t.clone())).collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    };
    let mut total = Copied::default();
    {
        let _gate = super::txn::gate().blocking_write();
        let txlog = root.join("txlog");
        for rel in files_under(&txlog)? {
            copy_file(&txlog.join(&rel), &dest.join("txlog").join(&rel), false, &mut total)?;
        }
        for (name, t) in &list {
            // only tables that live in the data directory (others are registered from elsewhere)
            if t.dir.parent().map(abs) != Some(abs(root)) {
                continue;
            }
            let c = t.backup_into(&dest.join(name))?;
            total.files += c.files;
            total.linked += c.linked;
            total.bytes += c.bytes;
        }
    }
    let at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0);
    let names: Vec<&str> = list.iter().map(|x| x.0.as_str()).collect();
    super::write_atomic(&dest.join("BACKUP"), format!("format {FORMAT}\nat_unix_ms {at}\ntables {}\n", names.join(",")).as_bytes())?;
    Ok(format!(
        "{{\"to\":{:?},\"tables\":{},\"files\":{},\"linked\":{},\"copied_bytes\":{},\"ms\":{:.1}}}",
        dest.display().to_string(),
        names.len(),
        total.files,
        total.linked,
        total.bytes,
        t0.elapsed().as_secs_f64() * 1e3
    ))
}
