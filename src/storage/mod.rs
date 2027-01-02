// Storage helpers kept after the `.spdb` engine was retired (B6):
// - `wal`: the write-ahead log of the general tables (raw records), and the old record format;
// - `read_live_store`: reads the old server's live store (`<file>.spdb.live/`: a manifest of
//   part files plus a WAL of row batches), so `GTable::table_dir_for_spdb` can import its rows.

pub mod delta;
pub mod disk;
pub mod manifest;
pub mod wal;

use crate::format::ColumnTable;
use delta::ColumnBatch;
use std::path::Path;

/// The rows of an old live store, oldest first: its part files, then the WAL batches after them.
/// Reads only (nothing in `dir` is changed).
pub fn read_live_store(dir: &Path) -> Result<(Vec<ColumnTable>, Vec<ColumnBatch>), String> {
    let manifest = manifest::load_manifest(dir)?;
    if !manifest.deletes.is_empty() {
        return Err(format!("{}: has delete vectors (not written by the live store)", dir.display()));
    }
    let mut parts = Vec::with_capacity(manifest.parts.len());
    for pm in &manifest.parts {
        let path = dir.join("parts").join(&pm.file);
        parts.push(crate::encoding::v2::load_any(&path).map_err(|e| format!("{}: {e}", path.display()))?);
    }
    let wal_dir = dir.join("wal");
    let batches = if wal_dir.exists() {
        let (records, _, _) = wal::replay_wal_dir(&wal_dir, manifest.wal_hwm)?;
        records.into_iter().map(|r| (*r.batch).clone()).collect()
    } else {
        Vec::new()
    };
    Ok((parts, batches))
}
