//! Streaming WAL replication, synchronous standby support, and manual promotion (A6).
//! (Column tables and the standby's own side: `mirror`.)
//!
//! - Epoch fencing: `<data_dir>/REPL_EPOCH` holds a monotonically increasing u64 epoch.
//!   Promoting a standby increments its epoch; any older primary presenting a lower epoch is
//!   refused with HTTP 409.
//! - Primary serves `GET /repl/status`, `GET /repl/wal?from_lsn=<n>&epoch=<e>`, and
//!   `POST /repl/ack?lsn=<n>&epoch=<e>` (admin token required).
//! - Standby refuses writes with SQLSTATE `25006` (`cannot execute ... in a read-only transaction`).
//! - When `SPEEDYDB_SYNC_STANDBY=on`, commits wait until at least one standby acknowledges the
//!   LSN on disk before confirming to the client.

use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::rows::Store;
use crate::storage::wal::{list_wal_segments, read_raw_segment};

pub const EPOCH_FILE: &str = "REPL_EPOCH";
pub const STANDBY_FILE: &str = "STANDBY";

pub fn read_epoch(data_dir: &Path) -> u64 {
    fs::read_to_string(data_dir.join(EPOCH_FILE))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&e| e > 0)
        .unwrap_or(1)
}

pub fn write_epoch(data_dir: &Path, epoch: u64) -> Result<(), String> {
    fs::create_dir_all(data_dir).map_err(|e| format!("mkdir {}: {e}", data_dir.display()))?;
    let tmp = data_dir.join(format!("{EPOCH_FILE}.tmp"));
    let dst = data_dir.join(EPOCH_FILE);
    {
        let mut f = fs::File::create(&tmp).map_err(|e| format!("create epoch: {e}"))?;
        f.write_all(format!("{epoch}\n").as_bytes()).map_err(|e| e.to_string())?;
        f.sync_all().map_err(|e| e.to_string())?;
    }
    fs::rename(&tmp, &dst).map_err(|e| format!("rename epoch: {e}"))?;
    let _ = crate::format::fsync_parent(&dst);
    Ok(())
}

pub fn sync_standby_enabled() -> bool {
    matches!(
        std::env::var("SPEEDYDB_SYNC_STANDBY").unwrap_or_default().trim().to_ascii_lowercase().as_str(),
        "on" | "1" | "true" | "yes"
    )
}

/// Shared replication state between the SQL engine, row store, HTTP server, and standby loop.
pub struct ReplState {
    pub is_standby: AtomicBool,
    pub epoch: AtomicU64,
    pub primary_lsn: AtomicU64,
    pub standby_lsn: AtomicU64,
    pub standby_addr: Mutex<Option<String>>,
    /// How far the standby has the column tables (`gtable::txn::changes`).
    standby_cols: AtomicU64,
    /// When a standby last asked (ms since 1970), and whether one ever did.
    seen: AtomicU64,
    pub had_standby: AtomicBool,
    pub rounds: crate::mirror::Rounds,
    pub sync_enabled: AtomicBool,
    /// Records of the main server were applied: plans made before are stale.
    pub changed: AtomicBool,
    sync_wait: (Mutex<()>, Condvar),
}

impl Default for ReplState {
    fn default() -> Self {
        Self {
            is_standby: AtomicBool::new(false),
            epoch: AtomicU64::new(1),
            primary_lsn: AtomicU64::new(0),
            standby_lsn: AtomicU64::new(0),
            standby_addr: Mutex::new(None),
            standby_cols: AtomicU64::new(0),
            seen: AtomicU64::new(0),
            had_standby: AtomicBool::new(false),
            rounds: Default::default(),
            sync_enabled: AtomicBool::new(false),
            changed: AtomicBool::new(false),
            sync_wait: (Mutex::new(()), Condvar::new()),
        }
    }
}

impl ReplState {
    pub fn new(epoch: u64, is_standby: bool) -> Arc<Self> {
        Arc::new(Self {
            is_standby: AtomicBool::new(is_standby),
            epoch: AtomicU64::new(epoch.max(1)),
            sync_enabled: AtomicBool::new(sync_standby_enabled()),
            ..Default::default()
        })
    }

    pub fn is_standby(&self) -> bool {
        self.is_standby.load(Ordering::SeqCst)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    pub fn check_epoch(&self, peer_epoch: u64) -> Result<(), String> {
        let local = self.epoch();
        if peer_epoch < local {
            return Err(format!("stale primary epoch {peer_epoch}: local epoch is {local}"));
        }
        Ok(())
    }

    pub fn record_primary_lsn(&self, lsn: u64) {
        self.primary_lsn.fetch_max(lsn, Ordering::SeqCst);
    }

    pub fn ack_standby(&self, lsn: u64, addr: Option<&str>) {
        self.standby_lsn.fetch_max(lsn, Ordering::SeqCst);
        if let Some(a) = addr {
            *self.standby_addr.lock().unwrap() = Some(a.to_string());
        }
        let _g = self.sync_wait.0.lock().unwrap();
        self.sync_wait.1.notify_all();
    }

    pub fn ack_columns(&self, cols: u64) {
        self.standby_cols.fetch_max(cols, Ordering::SeqCst);
        let _g = self.sync_wait.0.lock().unwrap();
        self.sync_wait.1.notify_all();
    }

    /// A standby asked for something. True the first time.
    pub fn heard(&self) -> bool {
        self.seen.store(crate::rows::unix_ms(), Ordering::SeqCst);
        !self.had_standby.swap(true, Ordering::SeqCst)
    }

    /// With a synchronous standby, a server that has not heard from it for ten seconds takes no
    /// writes: the standby may have been promoted.
    pub fn may_write(&self) -> Result<(), String> {
        if !self.sync_enabled.load(Ordering::SeqCst) || self.is_standby() || !self.had_standby.load(Ordering::SeqCst) {
            return Ok(());
        }
        let ago = crate::rows::unix_ms().saturating_sub(self.seen.load(Ordering::SeqCst));
        if ago <= 10_000 {
            return Ok(());
        }
        Err("no writes: the standby has not been in touch for more than 10 seconds, and may have taken over (SPEEDYDB_SYNC_STANDBY=on; start the standby, or start this server without the setting)".into())
    }

    pub fn wait_for_columns(&self, cols: u64, timeout: Duration) -> Result<(), String> {
        self.wait_until(timeout, || self.standby_cols.load(Ordering::SeqCst) >= cols)
    }

    pub fn lag_lsn(&self) -> u64 {
        let p = self.primary_lsn.load(Ordering::SeqCst);
        let s = self.standby_lsn.load(Ordering::SeqCst);
        p.saturating_sub(s)
    }

    /// Blocks until a standby acknowledges `lsn` (or timeout expires).
    pub fn wait_for_sync(&self, lsn: u64, timeout: Duration) -> Result<(), String> {
        self.wait_until(timeout, || self.standby_lsn.load(Ordering::SeqCst) >= lsn)
    }

    fn wait_until(&self, timeout: Duration, done: impl Fn() -> bool) -> Result<(), String> {
        if !self.sync_enabled.load(Ordering::SeqCst) || self.is_standby() {
            return Ok(());
        }
        let deadline = std::time::Instant::now() + timeout;
        let mut g = self.sync_wait.0.lock().unwrap();
        while !done() {
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(format!("no answer from it in {} s", timeout.as_secs()));
            }
            (g, _) = self.sync_wait.1.wait_timeout(g, deadline - now).unwrap();
        }
        Ok(())
    }

    pub fn metrics_json(&self) -> String {
        let addr = self.standby_addr.lock().unwrap().clone().unwrap_or_default();
        format!(
            "{{\"epoch\":{},\"is_standby\":{},\"primary_lsn\":{},\"standby_lsn\":{},\"lag_lsn\":{},\"sync\":{},\"standby_addr\":\"{}\"}}",
            self.epoch(),
            self.is_standby(),
            self.primary_lsn.load(Ordering::SeqCst),
            self.standby_lsn.load(Ordering::SeqCst),
            self.lag_lsn(),
            self.sync_enabled.load(Ordering::SeqCst),
            addr.replace('"', "\\\""),
        )
    }
}

/// Encodes row-store WAL records strictly after `from_lsn` into a simple framed stream:
/// repeated `(u64 lsn_le, u32 len_le, [u8; len])`.
pub fn encode_wal_since(store: &Store, from_lsn: u64) -> Result<Vec<u8>, String> {
    let wal_dir = store.dir().join("wal");
    // only what is on this disk: a standby must never be ahead of it
    let last = store.last_logged()?;
    if from_lsn >= last || !wal_dir.exists() {
        return Ok(Vec::new());
    }
    let segs = list_wal_segments(&wal_dir)?;
    let mut out = Vec::new();
    for (i, (_, path)) in segs.iter().enumerate() {
        let allow_torn = i + 1 == segs.len();
        let (recs, _, _) = read_raw_segment(path, from_lsn, allow_torn)?;
        out.extend(encode_frames(recs.iter().filter(|r| r.0 > from_lsn && r.0 <= last)));
        // (the rest with the next call)
        if out.len() > 32 << 20 {
            break;
        }
    }
    Ok(out)
}

pub fn encode_frames<'a>(recs: impl IntoIterator<Item = &'a (u64, Vec<u8>)>) -> Vec<u8> {
    let mut out = Vec::new();
    for (lsn, bytes) in recs {
        out.extend_from_slice(&lsn.to_le_bytes());
        out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(bytes);
    }
    out
}

/// Decodes a framed WAL stream produced by [`encode_wal_since`].
pub fn decode_wal_stream(buf: &[u8]) -> Result<Vec<(u64, Vec<u8>)>, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < buf.len() {
        if pos + 12 > buf.len() {
            return Err("truncated replication frame header".into());
        }
        let lsn = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        let len = u32::from_le_bytes(buf[pos + 8..pos + 12].try_into().unwrap()) as usize;
        pos += 12;
        if pos + len > buf.len() {
            return Err("truncated replication frame payload".into());
        }
        out.push((lsn, buf[pos..pos + len].to_vec()));
        pos += len;
    }
    Ok(out)
}

/// Makes a standby's directory a main server's: its tables, a later epoch, no `STANDBY` mark.
/// (Each step can be done again after a crash.)
pub fn promote(data_dir: &Path) -> Result<String, String> {
    if !data_dir.exists() {
        return Err(format!("data directory {} does not exist", data_dir.display()));
    }
    crate::mirror::settle(data_dir)?;
    let new_epoch = read_epoch(data_dir) + 1;
    write_epoch(data_dir, new_epoch)?;
    let mark = data_dir.join(STANDBY_FILE);
    if mark.exists() {
        // the server that starts here tells the old one that it was replaced
        fs::rename(&mark, data_dir.join(crate::mirror::FENCE)).map_err(|e| format!("STANDBY mark: {e}"))?;
        let _ = crate::format::fsync_dir(data_dir);
    }
    crate::mirror::forget(data_dir);
    Ok(format!("{{\"promoted\":true,\"epoch\":{new_epoch}}}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_promote_and_fencing() {
        let dir = std::env::temp_dir().join(format!("speedydb_repl_epoch_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        assert_eq!(read_epoch(&dir), 1);
        fs::write(dir.join(STANDBY_FILE), b"127.0.0.1:8080\n").unwrap();
        promote(&dir).unwrap();
        assert_eq!(read_epoch(&dir), 2);
        assert!(!dir.join(STANDBY_FILE).exists());

        let state = ReplState::new(read_epoch(&dir), false);
        assert!(state.check_epoch(1).is_err());
        assert!(state.check_epoch(2).is_ok());
        assert!(state.check_epoch(3).is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_stream_frame_roundtrip() {
        let frames = vec![(10u64, b"hello".to_vec()), (11u64, b"world!".to_vec())];
        let mut buf = Vec::new();
        for (lsn, b) in &frames {
            buf.extend_from_slice(&lsn.to_le_bytes());
            buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
            buf.extend_from_slice(b);
        }
        let decoded = decode_wal_stream(&buf).unwrap();
        assert_eq!(decoded, frames);
        assert!(decode_wal_stream(&buf[..5]).is_err());
    }

    #[test]
    fn sync_standby_waits_for_ack() {
        let repl = ReplState::new(1, false);
        repl.sync_enabled.store(true, Ordering::SeqCst);
        repl.record_primary_lsn(5);
        assert_eq!(repl.lag_lsn(), 5);
        assert!(repl.wait_for_sync(5, Duration::from_millis(30)).is_err());

        let r2 = repl.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            r2.ack_standby(5, Some("127.0.0.1:9001"));
        });
        assert!(repl.wait_for_sync(5, Duration::from_secs(2)).is_ok());
        assert_eq!(repl.lag_lsn(), 0);
    }
}
