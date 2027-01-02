// SpeedyDB Phase 1 / Opt 3 — Append-only rotated WAL segments with CRC32 & group commit.
//
// Segments live at `wal/seg-<seq:06>.log`.
// - On `compact()`, the writer rotates to a fresh segment immediately so concurrent
//   writers never append into a segment scheduled for deletion.
// - Old segments (max_txn <= compacted_txn) are removed ONLY after the compacted part
//   is fsynced + renamed AND CURRENT points to the new manifest epoch.
// - `durable_txn: Arc<AtomicU64>` advances strictly AFTER fsync succeeds and before
//   waking CommitTicket waiters, so MVCC readers never observe un-fsynced batches.

use crate::storage::delta::ColumnBatch;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct WalRecord {
    #[allow(dead_code)]
    pub txn_id: u64,
    pub batch: Arc<ColumnBatch>,
}

pub struct CommitTicket {
    txn_id: u64,
    state: Arc<(Mutex<CommitState>, Condvar)>,
}

struct CommitState {
    durable_txn: u64,
    error: Option<String>,
}

impl CommitTicket {
    pub fn txn_id(&self) -> u64 {
        self.txn_id
    }

    pub fn wait(&self) -> Result<u64, String> {
        let (lock, cv) = &*self.state;
        let mut st = lock.lock().unwrap();
        while st.durable_txn < self.txn_id {
            if let Some(e) = &st.error {
                return Err(e.clone());
            }
            st = cv.wait(st).unwrap();
        }
        Ok(self.txn_id)
    }
}

#[cfg(test)]
pub fn encode_wal_record(txn_id: u64, batch: &ColumnBatch) -> Result<Vec<u8>, String> {
    batch.validate()?;
    let n = batch.len();
    let payload_len = 8 + 4 + n * 16;
    if payload_len > u32::MAX as usize {
        return Err("WAL batch exceeds 4 GiB record limit".into());
    }
    let mut payload = Vec::with_capacity(payload_len);
    payload.extend_from_slice(&txn_id.to_le_bytes());
    payload.extend_from_slice(&(n as u32).to_le_bytes());
    payload.extend_from_slice(bytemuck::cast_slice(&batch.timestamp));
    payload.extend_from_slice(bytemuck::cast_slice(&batch.series_id));
    payload.extend_from_slice(bytemuck::cast_slice(&batch.region_id));
    payload.extend_from_slice(bytemuck::cast_slice(&batch.value));

    let crc = crc32fast::hash(&payload);
    let mut buf = Vec::with_capacity(8 + payload.len());
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(&payload);
    Ok(buf)
}

/// Patch the txn id of an encoded record in place and recompute its CRC.
fn set_record_txn(buf: &mut [u8], txn_id: u64) -> u32 {
    buf[8..16].copy_from_slice(&txn_id.to_le_bytes());
    let crc = crc32fast::hash(&buf[8..]);
    buf[4..8].copy_from_slice(&crc.to_le_bytes());
    crc
}

pub fn segment_path(wal_dir: &Path, seq: u64) -> PathBuf {
    wal_dir.join(format!("seg-{seq:06}.log"))
}

pub fn list_wal_segments(wal_dir: &Path) -> Result<Vec<(u64, PathBuf)>, String> {
    if !wal_dir.exists() {
        return Ok(Vec::new());
    }
    let mut segs = Vec::new();
    for entry in fs::read_dir(wal_dir).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name().to_string_lossy().to_string();
        if let Some(rest) = name.strip_prefix("seg-").and_then(|s| s.strip_suffix(".log")) {
            if let Ok(seq) = rest.parse::<u64>() {
                segs.push((seq, entry.path()));
            }
        }
    }
    segs.sort_by_key(|(seq, _)| *seq);
    Ok(segs)
}

/// Replay a single WAL segment. Torn tail is permitted ONLY when `allow_torn_tail == true`
/// (i.e. the final segment in ascending sequence order).
pub fn read_wal_segment(
    path: &Path,
    hwm_txn: u64,
    allow_torn_tail: bool,
) -> Result<(Vec<WalRecord>, u64, bool), String> {
    if !path.exists() {
        return Ok((Vec::new(), hwm_txn, false));
    }
    let mut f = File::open(path).map_err(|e| format!("open WAL {}: {e}", path.display()))?;
    let file_len = f.metadata().map_err(|e| e.to_string())?.len();
    let mut pos = 0u64;
    let mut out = Vec::new();
    let mut max_txn = hwm_txn;
    let mut had_torn_tail = false;

    while pos < file_len {
        let remaining = file_len - pos;
        if remaining < 8 {
            if allow_torn_tail {
                had_torn_tail = true;
                break;
            }
            return Err(format!("truncated header in non-final WAL segment {}", path.display()));
        }
        let mut hdr = [0u8; 8];
        f.read_exact(&mut hdr).map_err(|e| e.to_string())?;
        let payload_len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as u64;
        let stored_crc = u32::from_le_bytes(hdr[4..8].try_into().unwrap());

        if payload_len < 12 {
            return Err(format!("corrupt WAL header at offset {pos}: payload_len={payload_len}"));
        }
        if 8 + payload_len > remaining {
            if allow_torn_tail {
                had_torn_tail = true;
                break;
            }
            return Err(format!("truncated record in non-final WAL segment {}", path.display()));
        }

        let mut payload = vec![0u8; payload_len as usize];
        f.read_exact(&mut payload).map_err(|e| e.to_string())?;
        let computed_crc = crc32fast::hash(&payload);

        if computed_crc != stored_crc {
            let next_pos = pos + 8 + payload_len;
            if allow_torn_tail && next_pos == file_len {
                had_torn_tail = true;
                break;
            }
            return Err(format!(
                "WAL CRC mismatch in {} at offset {pos}: stored {stored_crc:#010x}, computed {computed_crc:#010x}",
                path.display()
            ));
        }

        let txn_id = u64::from_le_bytes(payload[0..8].try_into().unwrap());
        let n = u32::from_le_bytes(payload[8..12].try_into().unwrap()) as usize;
        if payload.len() != 12 + n * 16 {
            return Err(format!("WAL record size mismatch at offset {pos}"));
        }

        let mut off = 12usize;
        let read_u32s = |buf: &[u8], off: &mut usize| -> Vec<u32> {
            let bytes = &buf[*off..*off + n * 4];
            *off += n * 4;
            bytes.chunks_exact(4).map(|c| u32::from_le_bytes(c.try_into().unwrap())).collect()
        };
        let ts = read_u32s(&payload, &mut off);
        let ser = read_u32s(&payload, &mut off);
        let reg = read_u32s(&payload, &mut off);
        let val: Vec<f32> = payload[off..off + n * 4]
            .chunks_exact(4)
            .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
            .collect();

        let batch = ColumnBatch { timestamp: ts, series_id: ser, region_id: reg, value: val };
        batch.validate()?;
        if txn_id > max_txn {
            max_txn = txn_id;
        }
        if txn_id > hwm_txn {
            out.push(WalRecord { txn_id, batch: Arc::new(batch) });
        }
        pos += 8 + payload_len;
    }

    if had_torn_tail {
        let f_trunc = OpenOptions::new().write(true).open(path).map_err(|e| e.to_string())?;
        f_trunc.set_len(pos).map_err(|e| e.to_string())?;
        f_trunc.sync_all().map_err(|e| e.to_string())?;
    }

    Ok((out, max_txn, had_torn_tail))
}

/// Replay all segments in ascending seq order past `hwm_txn`.
/// Returns `(records, max_txn_seen, next_seq)`.
pub fn replay_wal_dir(wal_dir: &Path, hwm_txn: u64) -> Result<(Vec<WalRecord>, u64, u64), String> {
    let segs = list_wal_segments(wal_dir)?;
    let mut all = Vec::new();
    let mut max_txn = hwm_txn;
    let mut next_seq = 1u64;
    for (idx, (seq, path)) in segs.iter().enumerate() {
        let is_last = idx + 1 == segs.len();
        let (recs, seg_max, _) = read_wal_segment(path, hwm_txn, is_last)?;
        all.extend(recs);
        if seg_max > max_txn {
            max_txn = seg_max;
        }
        next_seq = seq + 1;
    }
    Ok((all, max_txn, next_seq))
}

/// Length of the raw record header (`[len u32][crc32 u32][txn u64]`) reserved at the front of a
/// buffer passed to [`WalWriter::append_raw_vec`].
pub const RAW_HEADER_LEN: usize = 16;

/// Raw records (any payload, e.g. an Arrow IPC batch): `[len u32][crc32 u32][txn u64][payload]`,
/// the same framing, CRC and torn-tail rules as the column records, without decoding the payload.
pub fn encode_raw_record(payload: &[u8]) -> Result<Vec<u8>, String> {
    let len = 8 + payload.len();
    if len > u32::MAX as usize {
        return Err("WAL record exceeds 4 GiB".into());
    }
    let mut buf = Vec::with_capacity(8 + len);
    buf.extend_from_slice(&(len as u32).to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0u64.to_le_bytes());
    buf.extend_from_slice(payload);
    set_record_txn(&mut buf, 0);
    Ok(buf)
}

/// Raw records of one segment with txn > `hwm_txn`; returns (records, max txn, torn tail).
pub fn read_raw_segment(path: &Path, hwm_txn: u64, allow_torn_tail: bool) -> Result<(Vec<(u64, Vec<u8>)>, u64, bool), String> {
    let data = fs::read(path).map_err(|e| format!("read WAL {}: {e}", path.display()))?;
    let mut pos = 0usize;
    let mut out = Vec::new();
    let mut max_txn = hwm_txn;
    let mut torn = false;
    while pos < data.len() {
        let rem = data.len() - pos;
        let bad = |what: &str| format!("{what} in WAL {} at offset {pos}", path.display());
        if rem < 8 {
            if allow_torn_tail { torn = true; break; }
            return Err(bad("truncated header"));
        }
        let len = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap());
        // In the last segment the first invalid record ends the log (as PostgreSQL and SQLite
        // do): every acknowledged record was fsynced before its ack, and an ack waits for every
        // record before it, so what follows an invalid record was never acknowledged. After a
        // power cut that tail may be zeros (the file grew, its pages never reached the disk),
        // part of a record, or whole records whose pages happened to persist past a torn one.
        // Earlier segments were fsynced and closed whole: any damage there is an error.
        if len < 8 {
            if allow_torn_tail { torn = true; break; }
            return Err(bad("corrupt header"));
        }
        if 8 + len > rem {
            if allow_torn_tail { torn = true; break; }
            return Err(bad("truncated record"));
        }
        let payload = &data[pos + 8..pos + 8 + len];
        if crc32fast::hash(payload) != crc {
            if allow_torn_tail { torn = true; break; }
            return Err(bad("CRC mismatch"));
        }
        let txn = u64::from_le_bytes(payload[0..8].try_into().unwrap());
        max_txn = max_txn.max(txn);
        if txn > hwm_txn {
            out.push((txn, payload[8..].to_vec()));
        }
        pos += 8 + len;
    }
    if torn {
        eprintln!("WAL {}: {} bytes after offset {pos} are not whole records (an unacknowledged tail cut by a crash); dropped", path.display(), data.len() - pos);
        let f = OpenOptions::new().write(true).open(path).map_err(|e| e.to_string())?;
        f.set_len(pos as u64).map_err(|e| e.to_string())?;
        super::disk::written(path);
        f.sync_all().map_err(|e| e.to_string())?;
        super::disk::synced(path);
    }
    Ok((out, max_txn, torn))
}

/// Raw records of every segment past `hwm_txn`, in order: (records, max txn, next segment seq).
pub fn replay_raw_dir(wal_dir: &Path, hwm_txn: u64) -> Result<(Vec<(u64, Vec<u8>)>, u64, u64), String> {
    let segs = list_wal_segments(wal_dir)?;
    let (mut all, mut max_txn, mut next_seq) = (Vec::new(), hwm_txn, 1u64);
    for (i, (seq, path)) in segs.iter().enumerate() {
        let (recs, m, _) = read_raw_segment(path, hwm_txn, i + 1 == segs.len())?;
        all.extend(recs);
        max_txn = max_txn.max(m);
        next_seq = seq + 1;
    }
    Ok((all, max_txn, next_seq))
}

enum WalMsg {
    Record { txn_id: u64, bytes: Vec<u8> },
    Rotate { new_seq: u64, ack: mpsc::Sender<Result<(), String>> },
    Shutdown,
}

/// What the WAL's flusher thread did: whether one thread writing and fsyncing is the ingest
/// limit (per-connection segments would then write in parallel) shows here.
#[derive(Default)]
pub struct WalStats {
    pub bytes: AtomicU64,
    pub records: AtomicU64,
    pub syncs: AtomicU64,
    /// Time spent in write and in fsync, microseconds.
    pub write_us: AtomicU64,
    pub sync_us: AtomicU64,
}

pub struct WalWriter {
    pub stats: Arc<WalStats>,
    wal_dir: PathBuf,
    tx: mpsc::Sender<WalMsg>,
    state: Arc<(Mutex<CommitState>, Condvar)>,
    #[allow(dead_code)]
    pub durable_txn: Arc<AtomicU64>,
    next_txn: Mutex<u64>,
    next_seq: Mutex<u64>,
    handle: Option<JoinHandle<()>>,
}

impl WalWriter {
    pub fn open(
        wal_dir: PathBuf,
        initial_seq: u64,
        initial_txn: u64,
        commit_interval: Duration,
        commit_bytes: usize,
    ) -> Result<Self, String> {
        fs::create_dir_all(&wal_dir).map_err(|e| e.to_string())?;
        let active_path = segment_path(&wal_dir, initial_seq);
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&active_path)
            .map_err(|e| format!("open WAL {}: {e}", active_path.display()))?;
        file.seek(SeekFrom::End(0)).map_err(|e| e.to_string())?;
        super::disk::opened(&active_path);
        crate::format::fsync_dir(&wal_dir).map_err(|e| format!("fsync WAL dir: {e}"))?;

        let (tx, rx) = mpsc::channel::<WalMsg>();
        let state = Arc::new((
            Mutex::new(CommitState { durable_txn: initial_txn, error: None }),
            Condvar::new(),
        ));
        let durable_txn = Arc::new(AtomicU64::new(initial_txn));
        let bg_state = Arc::clone(&state);
        let bg_durable = Arc::clone(&durable_txn);
        let bg_dir = wal_dir.clone();
        let stats = Arc::new(WalStats::default());
        let bg_stats = Arc::clone(&stats);

        let mut at = active_path.clone();
        let handle = thread::spawn(move || {
            let mut pending_bytes = 0usize;
            let mut pending_max_txn = initial_txn;
            let mut last_sync = Instant::now();

            let flush_sync = |f: &mut File, at: &Path, max_txn: &mut u64, pbytes: &mut usize| -> bool {
                if *pbytes == 0 {
                    return true;
                }
                crate::fault::crash("wal_before_sync");
                let t0 = Instant::now();
                let r = if crate::fault::fail("wal_sync") { Err(std::io::Error::other("injected fsync failure")) } else { f.flush().and_then(|_| f.sync_data()) };
                bg_stats.sync_us.fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                bg_stats.syncs.fetch_add(1, Ordering::Relaxed);
                if let Err(e) = r {
                    let (lock, cv) = &*bg_state;
                    let mut st = lock.lock().unwrap();
                    st.error = Some(format!("WAL sync failed: {e}"));
                    cv.notify_all();
                    return false;
                }
                super::disk::synced(at);
                crate::fault::crash("wal_after_sync");
                // Advance durable_txn strictly AFTER fsync succeeds!
                bg_durable.fetch_max(*max_txn, Ordering::Release);
                let (lock, cv) = &*bg_state;
                let mut st = lock.lock().unwrap();
                if *max_txn > st.durable_txn {
                    st.durable_txn = *max_txn;
                }
                cv.notify_all();
                *pbytes = 0;
                true
            };

            loop {
                // Adaptive group commit: fsync as soon as no more records are queued. Records
                // that arrive while an fsync runs queue up and share the next one, so a lone
                // writer is not delayed and concurrent writers still batch.
                // (`commit_interval` / `commit_bytes` still force a sync during long bursts.)
                match rx.recv_timeout(if pending_bytes > 0 { Duration::ZERO } else { Duration::from_millis(20) }) {
                    Ok(WalMsg::Record { txn_id, bytes }) => {
                        let t0 = Instant::now();
                        let w = if crate::fault::fail("wal_write") { Err(std::io::Error::other("injected write failure (no space)")) } else { file.write_all(&bytes) };
                        super::disk::appended(&at, &bytes);
                        bg_stats.write_us.fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                        bg_stats.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                        bg_stats.records.fetch_add(1, Ordering::Relaxed);
                        if let Err(e) = w {
                            let (lock, cv) = &*bg_state;
                            let mut st = lock.lock().unwrap();
                            st.error = Some(format!("WAL write failed: {e}"));
                            cv.notify_all();
                            break;
                        }
                        pending_bytes += bytes.len();
                        if txn_id > pending_max_txn {
                            pending_max_txn = txn_id;
                        }
                        if pending_bytes >= commit_bytes || last_sync.elapsed() >= commit_interval {
                            if !flush_sync(&mut file, &at, &mut pending_max_txn, &mut pending_bytes) {
                                break;
                            }
                            last_sync = Instant::now();
                        }
                    }
                    Ok(WalMsg::Rotate { new_seq, ack }) => {
                        let ok = flush_sync(&mut file, &at, &mut pending_max_txn, &mut pending_bytes);
                        if !ok {
                            let _ = ack.send(Err("flush failed before rotate".into()));
                            break;
                        }
                        let np = segment_path(&bg_dir, new_seq);
                        let opened = OpenOptions::new()
                            .create(true)
                            .append(true)
                            .read(true)
                            .open(&np)
                            .and_then(|nf| {
                                super::disk::opened(&np);
                                crate::format::fsync_dir(&bg_dir).map(|_| nf)
                            });
                        match opened {
                            Ok(nf) => {
                                file = nf;
                                at = np;
                                last_sync = Instant::now();
                                let _ = ack.send(Ok(()));
                            }
                            Err(e) => {
                                let _ = ack.send(Err(format!("open rotated WAL {}: {e}", np.display())));
                            }
                        }
                    }
                    Ok(WalMsg::Shutdown) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                        flush_sync(&mut file, &at, &mut pending_max_txn, &mut pending_bytes);
                        break;
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        if pending_bytes > 0 {
                            if !flush_sync(&mut file, &at, &mut pending_max_txn, &mut pending_bytes) {
                                break;
                            }
                            last_sync = Instant::now();
                        }
                    }
                }
            }
        });

        Ok(Self {
            stats,
            wal_dir,
            tx,
            state,
            durable_txn,
            next_txn: Mutex::new(initial_txn + 1),
            next_seq: Mutex::new(initial_seq + 1),
            handle: Some(handle),
        })
    }

    #[cfg(test)]
    pub fn append(&self, batch: &ColumnBatch) -> Result<CommitTicket, String> {
        // Encode outside the lock, then assign the txn id and enqueue under ONE lock, so
        // records reach the log in txn order. `durable_txn` means "every txn <= this is
        // fsynced", which is only true if no smaller txn can be written after a larger one.
        let mut bytes = encode_wal_record(0, batch)?;
        let mut next = self.next_txn.lock().unwrap();
        let txn_id = *next;
        let crc = set_record_txn(&mut bytes, txn_id);
        debug_assert_eq!(crc, u32::from_le_bytes(bytes[4..8].try_into().unwrap()));
        self.tx
            .send(WalMsg::Record { txn_id, bytes })
            .map_err(|_| "WAL flusher thread stopped".to_string())?;
        *next += 1;
        drop(next);
        Ok(CommitTicket { txn_id, state: Arc::clone(&self.state) })
    }

    /// Appends a raw record (see `encode_raw_record`); same ordering and durability as `append`.
    pub fn append_raw(&self, payload: &[u8]) -> Result<CommitTicket, String> {
        let mut bytes = encode_raw_record(payload)?;
        let mut next = self.next_txn.lock().unwrap();
        let txn_id = *next;
        set_record_txn(&mut bytes, txn_id);
        self.tx
            .send(WalMsg::Record { txn_id, bytes })
            .map_err(|_| "WAL flusher thread stopped".to_string())?;
        *next += 1;
        drop(next);
        Ok(CommitTicket { txn_id, state: Arc::clone(&self.state) })
    }

    /// Appends a raw record whose first [`RAW_HEADER_LEN`] bytes are already reserved for the
    /// `[len u32][crc32 u32][txn u64]` header, avoiding a second allocation and payload copy.
    pub fn append_raw_vec(&self, mut buf: Vec<u8>) -> Result<CommitTicket, String> {
        if buf.len() < RAW_HEADER_LEN {
            return Err("WAL record buffer smaller than header".into());
        }
        let len = buf.len() - 8;
        if len > u32::MAX as usize {
            return Err("WAL record exceeds 4 GiB".into());
        }
        buf[0..4].copy_from_slice(&(len as u32).to_le_bytes());
        let mut next = self.next_txn.lock().unwrap();
        let txn_id = *next;
        set_record_txn(&mut buf, txn_id);
        self.tx
            .send(WalMsg::Record { txn_id, bytes: buf })
            .map_err(|_| "WAL flusher thread stopped".to_string())?;
        *next += 1;
        drop(next);
        Ok(CommitTicket { txn_id, state: Arc::clone(&self.state) })
    }

    /// Rotates to a new segment and returns `(new_seq, boundary)`: every txn below `boundary`
    /// is in a segment before `new_seq`, every later txn in `new_seq` or after.
    pub fn rotate_marked(&self) -> Result<(u64, u64), String> {
        let next = self.next_txn.lock().unwrap();
        let mut seq_g = self.next_seq.lock().unwrap();
        let new_seq = *seq_g;
        *seq_g += 1;
        drop(seq_g);
        let (ack_tx, ack_rx) = mpsc::channel();
        self.tx
            .send(WalMsg::Rotate { new_seq, ack: ack_tx })
            .map_err(|_| "WAL flusher thread stopped".to_string())?;
        let boundary = *next;
        drop(next);
        ack_rx.recv().map_err(|_| "WAL rotate ack dropped".to_string())??;
        Ok((new_seq, boundary))
    }

    #[cfg(test)]
    /// Flush current segment and rotate to a fresh segment number `new_seq` (>= returned seq).
    pub fn rotate(&self) -> Result<u64, String> {
        let mut seq_g = self.next_seq.lock().unwrap();
        let new_seq = *seq_g;
        *seq_g += 1;
        drop(seq_g);
        let (ack_tx, ack_rx) = mpsc::channel();
        self.tx
            .send(WalMsg::Rotate { new_seq, ack: ack_tx })
            .map_err(|_| "WAL flusher thread stopped".to_string())?;
        ack_rx.recv().map_err(|_| "WAL rotate ack dropped".to_string())??;
        Ok(new_seq)
    }

    /// Delete all WAL segments strictly older than `keep_from_seq` (called only AFTER
    /// compacted `.spdb` part AND `CURRENT` manifest pointer are durably persisted).
    pub fn prune_before(&self, keep_from_seq: u64) -> Result<(), String> {
        for (seq, path) in list_wal_segments(&self.wal_dir)? {
            if seq < keep_from_seq {
                let _ = super::disk::remove_file(&path);
            }
        }
        Ok(())
    }
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        let _ = self.tx.send(WalMsg::Shutdown);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[cfg(test)]
mod tail_tests {
    use super::*;

    fn wal_with(dir: &Path, n: u64) -> Vec<Vec<u8>> {
        let _ = fs::remove_dir_all(dir);
        let w = WalWriter::open(dir.to_path_buf(), 1, 0, Duration::from_millis(1), 1 << 20).unwrap();
        let mut sent = Vec::new();
        for i in 0..n {
            let p = format!("record {i} ").repeat(1 + i as usize % 5).into_bytes();
            w.append_raw(&p).unwrap().wait().unwrap();
            sent.push(p);
        }
        drop(w);
        sent
    }

    fn last_segment(dir: &Path) -> PathBuf {
        list_wal_segments(dir).unwrap().last().unwrap().1.clone()
    }

    /// Whatever a crash leaves after the last acknowledged record of the last segment (zeros,
    /// part of a record, garbage, a whole record after a torn one), replay returns exactly the
    /// acknowledged records and cuts the tail; damage inside an earlier segment is an error.
    #[test]
    fn replay_drops_any_unacknowledged_tail_and_rejects_damage_in_closed_segments() {
        let dir = std::env::temp_dir().join(format!("spdb_wal_tail_{}", std::process::id()));
        let whole_record = encode_raw_record(b"never acknowledged").unwrap();
        let tails: Vec<(&str, Vec<u8>)> = vec![
            ("zeros", vec![0u8; 4096]),
            ("short header", vec![7u8, 0, 0]),
            ("cut record", whole_record[..whole_record.len() - 5].to_vec()),
            ("bad crc", {
                let mut r = whole_record.clone();
                let k = r.len() - 1;
                r[k] ^= 0xff;
                r
            }),
            ("torn then whole", {
                let mut t = vec![0u8; 100];
                t.extend_from_slice(&whole_record);
                t
            }),
        ];
        for (what, tail) in tails {
            let sent = wal_with(&dir, 20);
            let seg = last_segment(&dir);
            let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
            f.write_all(&tail).unwrap();
            drop(f);
            let (recs, max_txn, _) = replay_raw_dir(&dir, 0).unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(recs.iter().map(|r| r.1.clone()).collect::<Vec<_>>(), sent, "{what}");
            assert_eq!(max_txn, 20, "{what}");
            // the tail was cut: a second replay sees a clean log
            let (recs2, _, _) = replay_raw_dir(&dir, 0).unwrap();
            assert_eq!(recs2.len(), 20, "{what}");
        }
        // a damaged record in a closed (not last) segment: refuse, never silently drop
        let _ = fs::remove_dir_all(&dir);
        let w = WalWriter::open(dir.clone(), 1, 0, Duration::from_millis(1), 1 << 20).unwrap();
        for i in 0..5 {
            w.append_raw(format!("first {i}").as_bytes()).unwrap().wait().unwrap();
        }
        w.rotate().unwrap();
        w.append_raw(b"second").unwrap().wait().unwrap();
        drop(w);
        let first = list_wal_segments(&dir).unwrap()[0].1.clone();
        let mut b = fs::read(&first).unwrap();
        b[20] ^= 0x55;
        fs::write(&first, b).unwrap();
        assert!(replay_raw_dir(&dir, 0).is_err(), "damage in a closed segment must be an error");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn append_raw_vec_matches_append_raw() {
        let dir = std::env::temp_dir().join(format!("speedydb-wal-rawvec-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let w = WalWriter::open(dir.clone(), 1, 0, Duration::from_millis(1), 1 << 20).unwrap();
        let p1 = b"hello world".to_vec();
        let mut p2 = vec![0u8; RAW_HEADER_LEN];
        p2.extend_from_slice(&p1);
        let t1 = w.append_raw(&p1).unwrap().wait().unwrap();
        let t2 = w.append_raw_vec(p2).unwrap().wait().unwrap();
        assert_eq!(t2, t1 + 1);
        drop(w);
        let (recs, max_txn, _) = replay_raw_dir(&dir, 0).unwrap();
        assert_eq!(max_txn, t2);
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].1, p1);
        assert_eq!(recs[1].1, p1);
        assert!(WalWriter::open(dir.clone(), 2, t2, Duration::from_millis(1), 1 << 20).unwrap().append_raw_vec(vec![0u8; RAW_HEADER_LEN - 1]).is_err());
        let _ = fs::remove_dir_all(&dir);
    }
}
