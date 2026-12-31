// SpeedyDB Phase 1 — Atomic manifest + CURRENT pointer (zero external deps).
// Commits write `manifest-<epoch>.json.tmp`, fsync, rename, then atomically
// swap `CURRENT` via `CURRENT.tmp` + fsync + rename.

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartMeta {
    pub part_id: String,
    pub file: String,
    pub row_count: usize,
    pub ts_min: u32,
    pub ts_max: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteVectorMeta {
    pub part_id: String,
    pub file: String,
}

#[derive(Clone, Debug)]
pub struct Manifest {
    #[allow(dead_code)]
    pub epoch: u64,
    pub wal_hwm: u64,
    pub parts: Vec<PartMeta>,
    /// Optional deletion vectors for future row-level deletes without mutating `.spdb` parts.
    pub deletes: Vec<DeleteVectorMeta>,
}

impl Manifest {
    pub fn empty() -> Self {
        Self {
            epoch: 0,
            wal_hwm: 0,
            parts: Vec::new(),
            deletes: Vec::new(),
        }
    }

    #[cfg(test)]
    pub fn to_json(&self) -> String {
        let parts_json: Vec<String> = self
            .parts
            .iter()
            .map(|p| {
                format!(
                    "{{\"part_id\":\"{}\",\"file\":\"{}\",\"row_count\":{},\"ts_min\":{},\"ts_max\":{}}}",
                    p.part_id, p.file, p.row_count, p.ts_min, p.ts_max
                )
            })
            .collect();
        let deletes_json: Vec<String> = self
            .deletes
            .iter()
            .map(|d| format!("{{\"part_id\":\"{}\",\"file\":\"{}\"}}", d.part_id, d.file))
            .collect();
        format!(
            "{{\"epoch\":{},\"wal_hwm\":{},\"parts\":[{}],\"deletes\":[{}]}}\n",
            self.epoch,
            self.wal_hwm,
            parts_json.join(","),
            deletes_json.join(",")
        )
    }

    pub fn from_json(s: &str) -> Result<Self, String> {
        let t = s.trim();
        let extract_u64 = |key: &str| -> Result<u64, String> {
            let needle = format!("\"{key}\":");
            let idx = t.find(&needle).ok_or_else(|| format!("manifest missing {key}"))?;
            let rest = t[idx + needle.len()..].trim_start();
            let end = rest
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len());
            rest[..end]
                .parse::<u64>()
                .map_err(|e| format!("bad {key}: {e}"))
        };
        let epoch = extract_u64("epoch")?;
        let wal_hwm = extract_u64("wal_hwm")?;

        let mut parts = Vec::new();
        if let Some(p_idx) = t.find("\"parts\":[") {
            let rest = &t[p_idx + 9..];
            if let Some(end_idx) = rest.find(']') {
                let arr = rest[..end_idx].trim();
                let mut start = None;
                for (i, ch) in arr.char_indices() {
                    if ch == '{' {
                        start = Some(i + 1);
                    } else if ch == '}' {
                        if let Some(s_i) = start.take() {
                            parts.push(parse_part(&arr[s_i..i])?);
                        }
                    }
                }
            }
        }
        let mut deletes = Vec::new();
        if let Some(d_idx) = t.find("\"deletes\":[") {
            let rest = &t[d_idx + 11..];
            if let Some(end_idx) = rest.find(']') {
                let arr = rest[..end_idx].trim();
                let mut start = None;
                for (i, ch) in arr.char_indices() {
                    if ch == '{' {
                        start = Some(i + 1);
                    } else if ch == '}' {
                        if let Some(s_i) = start.take() {
                            deletes.push(parse_delete(&arr[s_i..i])?);
                        }
                    }
                }
            }
        }
        Ok(Self { epoch, wal_hwm, parts, deletes })
    }
}

fn parse_delete(obj: &str) -> Result<DeleteVectorMeta, String> {
    let mut part_id = None;
    let mut file = None;
    for pair in obj.split(',') {
        let (k, v) = pair.split_once(':').ok_or_else(|| format!("bad delete pair: {pair}"))?;
        let key = k.trim().trim_matches('"');
        let val = v.trim().trim_matches('"');
        match key {
            "part_id" => part_id = Some(val.to_string()),
            "file" => file = Some(val.to_string()),
            _ => {}
        }
    }
    Ok(DeleteVectorMeta {
        part_id: part_id.ok_or("delete missing part_id")?,
        file: file.ok_or("delete missing file")?,
    })
}

fn parse_part(obj: &str) -> Result<PartMeta, String> {
    let mut part_id = None;
    let mut file = None;
    let mut row_count = None;
    let mut ts_min = None;
    let mut ts_max = None;
    for pair in obj.split(',') {
        let (k, v) = pair.split_once(':').ok_or_else(|| format!("bad part pair: {pair}"))?;
        let key = k.trim().trim_matches('"');
        let val = v.trim().trim_matches('"');
        match key {
            "part_id" => part_id = Some(val.to_string()),
            "file" => file = Some(val.to_string()),
            "row_count" => row_count = Some(val.parse::<usize>().map_err(|e| e.to_string())?),
            "ts_min" => ts_min = Some(val.parse::<u32>().map_err(|e| e.to_string())?),
            "ts_max" => ts_max = Some(val.parse::<u32>().map_err(|e| e.to_string())?),
            _ => {}
        }
    }
    Ok(PartMeta {
        part_id: part_id.ok_or("part missing part_id")?,
        file: file.ok_or("part missing file")?,
        row_count: row_count.ok_or("part missing row_count")?,
        ts_min: ts_min.ok_or("part missing ts_min")?,
        ts_max: ts_max.ok_or("part missing ts_max")?,
    })
}

#[cfg(test)]
fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let tmp = path.with_extension("tmp");
    let mut f = File::create(&tmp).map_err(|e| e.to_string())?;
    f.write_all(bytes).map_err(|e| e.to_string())?;
    f.flush().map_err(|e| e.to_string())?;
    f.sync_all().map_err(|e| e.to_string())?;
    drop(f);
    fs::rename(&tmp, path).map_err(|e| e.to_string())?;
    crate::format::fsync_parent(path).map_err(|e| format!("fsync dir of {}: {e}", path.display()))
}

#[cfg(test)]
pub fn save_manifest(dir: &Path, manifest: &Manifest) -> Result<(), String> {
    fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    let name = format!("manifest-{:06}.json", manifest.epoch);
    let mpath = dir.join(&name);
    write_atomic(&mpath, manifest.to_json().as_bytes())?;
    write_atomic(&dir.join("CURRENT"), name.as_bytes())?;
    Ok(())
}

pub fn load_manifest(dir: &Path) -> Result<Manifest, String> {
    let cur_path = dir.join("CURRENT");
    if !cur_path.exists() {
        return Ok(Manifest::empty());
    }
    let name = fs::read_to_string(&cur_path).map_err(|e| e.to_string())?;
    let mpath = dir.join(name.trim());
    let text = fs::read_to_string(&mpath).map_err(|e| e.to_string())?;
    Manifest::from_json(&text)
}
