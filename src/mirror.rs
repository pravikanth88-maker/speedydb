//! The standby's copy of the column tables, and of everything at first (A6).
//!
//! The main server answers with *rounds*. For a round it stops transactions over several tables
//! for a moment, so that each is over or not begun, and links the files of the tables changed
//! since the last one into `<data>/.repl-out/<n>` (links: nothing is copied, and what a merge
//! deletes later stays there until it is fetched). A round names all files, the transactions
//! committed, and how far the log of the application tables went at that moment.
//!
//! The standby keeps those files in `<data>/.repl/files/<table's id>/` and fetches what it does
//! not have: new parts, and the new end of each table's log. When all of it is on its disk,
//! `.repl/ROUND` is replaced: that one write moves the standby from one state of the main server
//! to a later one. If log records of application tables belong to transactions that changed column
//! tables too, they are in the round (`pending`), never only one half.
//!
//! Queries read tables opened from links to those files (`.repl/live/<n>/<table>`), renewed at
//! most every second. `promote` makes the tables of the last round the server's own.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value as J, json};

use crate::gtable::{GTable, Tables, txn, write_atomic};
use crate::repl::{self, ReplState};
use crate::rows::Store;
use crate::sql::SqlEngine;

const OUT: &str = ".repl-out";
const IN: &str = ".repl";
const ID: &str = "repl.id";
/// Written by `restore`: this directory may become a standby.
pub const RESTORED: &str = "RESTORED";
/// The standby cannot go on from what it has: the next start fetches everything again.
const AGAIN: &str = "REPL_AGAIN";
/// This server was replaced by a standby that was promoted.
pub const REPLACED: &str = "REPLACED";
/// The server this one replaced, to be told so: its address, and its certificate's file.
pub const FENCE: &str = "FENCE";
const PIECE: u64 = 8 << 20;

fn io(p: &Path) -> impl Fn(std::io::Error) -> String + '_ {
    move |e| format!("{}: {e}", p.display())
}

fn say<T>(r: Result<T, String>) {
    if let Err(e) = r {
        eprintln!("standby: {e}");
    }
}

// ---------------------------------------------------------------- the main server's side

#[derive(Clone)]
struct Listed {
    path: String,
    len: u64,
    /// When it was last written: parts and settings are other files if this differs.
    ver: u128,
}

struct Frozen {
    table: Option<(u64, u64)>, // its opening and its changes when frozen
    id: String,
    files: Vec<Listed>,
}

#[derive(Default)]
pub struct Out {
    by_name: HashMap<String, u64>,
    all: HashMap<u64, Frozen>,
    next: u64,
    used: Option<Instant>,
}

pub type Rounds = Arc<Mutex<Out>>;

fn link(from: &Path, to: &Path) -> Result<Listed, String> {
    let m = fs::metadata(from).map_err(io(from))?;
    if let Some(p) = to.parent() {
        fs::create_dir_all(p).map_err(io(p))?;
    }
    if fs::hard_link(from, to).is_err() {
        fs::copy(from, to).map_err(io(from))?;
    }
    // (a log may have grown since: its length now is what is read)
    let len = fs::File::open(to).and_then(|f| f.metadata()).map_err(io(to))?.len();
    let ver = m.modified().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).map_or(0, |d| d.as_nanos());
    Ok(Listed { path: String::new(), len, ver })
}

fn is_log(path: &str) -> bool {
    path.starts_with("wal/")
}

/// Freezes the state of all tables and says what it is. `gs`: the committed transactions the
/// standby knows. `base`: with the application tables' files.
pub fn round(out: &Rounds, tables: &Arc<Tables>, store: &Store, epoch: u64, gs: usize, base: bool) -> Result<String, String> {
    let root = tables.data_dir.clone().ok_or("a standby needs a server with --data-dir")?;
    let dir = root.join(OUT);
    let mut o = out.lock().unwrap();
    if o.used.is_none() {
        let _ = fs::remove_dir_all(&dir);
        *o = Out { next: 1, ..Default::default() };
        // links keep deleted files on the disk: they go when no standby asks any more
        let (out, dir) = (out.clone(), dir.clone());
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(Duration::from_secs(10));
                let mut o = out.lock().unwrap();
                if o.used.is_none_or(|u| u.elapsed() > Duration::from_secs(300)) {
                    *o = Out::default();
                    let _ = fs::remove_dir_all(&dir);
                    return;
                }
            }
        });
    }
    o.used = Some(Instant::now());
    let cols = txn::changes(); // (before anything is looked at: changes after it are in the next round)
    let (mut names, mut left, mut fresh) = (Vec::new(), Vec::new(), Vec::new());
    let (known, upto, boot);
    {
        let _still = txn::decided();
        let list: Vec<(String, Arc<GTable>)> = tables.map.read().unwrap().iter().map(|(n, t)| (n.clone(), t.clone())).collect();
        for (name, t) in list {
            if t.dir.parent() != Some(root.as_path()) || !tables.durable {
                left.push(name);
                continue;
            }
            let now = t.version();
            if let Some(f) = o.by_name.get(&name).and_then(|n| o.all.get(n)) && f.table == Some(now) {
                names.push((name.clone(), o.by_name[&name]));
                continue;
            }
            let n = o.next;
            o.next += 1;
            let to = dir.join(n.to_string());
            let id_file = t.dir.join(ID);
            if !id_file.exists() {
                static NEXT: AtomicU64 = AtomicU64::new(0);
                let at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
                write_atomic(&id_file, format!("{at:x}-{:x}-{:x}", std::process::id(), NEXT.fetch_add(1, Ordering::SeqCst)).as_bytes())?;
            }
            let id = fs::read_to_string(&id_file).map_err(io(&id_file))?;
            let files = t.still(|paths| {
                let mut files = Vec::new();
                for p in paths {
                    let rel = p.to_string_lossy().replace('\\', "/");
                    if rel == ID || rel.ends_with(".tmp") || rel.starts_with("trash/") || rel.starts_with("parts/tmp-") {
                        continue;
                    }
                    match link(&t.dir.join(&p), &to.join(&rel)) {
                        Ok(l) => files.push(Listed { path: rel, ..l }),
                        // (merged away meanwhile)
                        Err(_) if !t.dir.join(&p).exists() => {}
                        Err(e) => return Err(e),
                    }
                }
                Ok(files)
            })?;
            fresh.push(n);
            o.all.insert(n, Frozen { table: Some(now), id, files });
            o.by_name.insert(name.clone(), n);
            names.push((name, n));
        }
        (known, boot) = txn::committed_since(&root, gs)?;
        if base {
            let _still = store.deleting.lock().unwrap();
            let (ckpts, wals) = store.list_backup_files()?;
            let n = o.next;
            o.next += 1;
            let mut files = Vec::new();
            for (p, sub) in ckpts.iter().map(|p| (p, "")).chain(wals.iter().map(|p| (p, "wal/"))) {
                let rel = format!("{sub}{}", p.file_name().unwrap_or_default().to_string_lossy());
                let l = link(p, &dir.join(n.to_string()).join(&rel))?;
                files.push(Listed { path: rel, ..l });
            }
            fresh.push(n);
            o.all.insert(n, Frozen { table: None, id: String::new(), files });
            o.by_name.insert("/rows".into(), n);
        }
        upto = store.last_logged()?;
    }
    // logs: what the standby gets must stay on this disk too, or both would differ after a power cut
    for n in &fresh {
        for f in o.all[n].files.iter().filter(|f| is_log(&f.path)) {
            let p = dir.join(n.to_string()).join(&f.path);
            fs::OpenOptions::new().append(true).open(&p).and_then(|f| f.sync_data()).map_err(io(&p))?;
        }
    }
    // the state before last is not fetched any more
    let mut keep: HashSet<u64> = names.iter().map(|x| x.1).collect();
    keep.extend(o.by_name.get("/rows"));
    let old: Vec<u64> = o.all.keys().copied().filter(|n| !keep.contains(n) && n + 64 < o.next).collect();
    let there: HashSet<String> = names.iter().map(|x| x.0.clone()).collect();
    o.by_name.retain(|n, _| n == "/rows" || there.contains(n));
    for n in old {
        o.all.remove(&n);
        let _ = fs::remove_dir_all(dir.join(n.to_string()));
    }
    let files = |n: u64| o.all[&n].files.iter().map(|f| json!([f.path, f.len, f.ver.to_string()])).collect::<Vec<_>>();
    Ok(json!({
        "epoch": epoch, "cols": cols, "upto": upto, "boot": boot, "gs": known, "left_out": left,
        "rows": if base { json!({"n": o.by_name["/rows"], "files": files(o.by_name["/rows"])}) } else { J::Null },
        "tables": names.iter().map(|(name, n)| json!({"name": name, "n": n, "id": o.all[n].id, "files": files(*n)})).collect::<Vec<_>>(),
    })
    .to_string())
}

/// A piece of a frozen file, and its checksum.
pub fn piece(out: &Rounds, root: &Path, n: u64, path: &str, from: u64, len: u64) -> Result<Vec<u8>, String> {
    {
        let mut o = out.lock().unwrap();
        o.used = Some(Instant::now());
        // (only what a round named can be asked for)
        let f = o.all.get(&n).and_then(|f| f.files.iter().find(|f| f.path == path)).ok_or("no such file in a round: ask for a new one")?;
        if from + len > f.len || len > PIECE {
            return Err("past the end of the file".into());
        }
    }
    let p = root.join(OUT).join(n.to_string()).join(path);
    let mut f = fs::File::open(&p).map_err(io(&p))?;
    f.seek(SeekFrom::Start(from)).map_err(io(&p))?;
    let mut b = vec![0; len as usize];
    f.read_exact(&mut b).map_err(io(&p))?;
    let crc = crc32fast::hash(&b);
    b.extend_from_slice(&crc.to_le_bytes());
    Ok(b)
}

// ---------------------------------------------------------------- calls to another server

/// Another server: its address, the token, and the one certificate it must show.
#[derive(Clone)]
pub struct Peer {
    pub addr: String,
    pub token: String,
    tls: Option<Arc<rustls::ClientConfig>>,
}

/// Accepts exactly the certificate it was given.
#[derive(Debug)]
struct Pinned {
    cert: Vec<u8>,
    how: Arc<rustls::crypto::CryptoProvider>,
}

impl rustls::client::danger::ServerCertVerifier for Pinned {
    fn verify_server_cert(&self, end: &rustls::pki_types::CertificateDer<'_>, _: &[rustls::pki_types::CertificateDer<'_>], _: &rustls::pki_types::ServerName<'_>, _: &[u8], _: rustls::pki_types::UnixTime) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        if end.as_ref() == self.cert { Ok(rustls::client::danger::ServerCertVerified::assertion()) } else { Err(rustls::Error::General("not the certificate given with --standby-cert".into())) }
    }
    fn verify_tls12_signature(&self, m: &[u8], c: &rustls::pki_types::CertificateDer<'_>, d: &rustls::DigitallySignedStruct) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(m, c, d, &self.how.signature_verification_algorithms)
    }
    fn verify_tls13_signature(&self, m: &[u8], c: &rustls::pki_types::CertificateDer<'_>, d: &rustls::DigitallySignedStruct) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(m, c, d, &self.how.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.how.signature_verification_algorithms.supported_schemes()
    }
}

trait Both: Read + Write {}
impl<T: Read + Write> Both for T {}

impl Peer {
    /// `cert`: the PEM file of the server's certificate. Without it only this computer's own
    /// addresses are taken: the token would cross the network readable.
    pub fn new(addr: &str, token: &str, cert: Option<&Path>) -> Result<Peer, String> {
        use rustls::pki_types::pem::PemObject;
        use std::net::ToSocketAddrs;
        let tls = match cert {
            Some(p) => {
                let cert = rustls::pki_types::CertificateDer::from_pem_file(p).map_err(|e| format!("read the certificate {}: {e}", p.display()))?;
                let how = Arc::new(rustls::crypto::ring::default_provider());
                let c = rustls::ClientConfig::builder_with_provider(how.clone())
                    .with_safe_default_protocol_versions()
                    .map_err(|e| e.to_string())?
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(Pinned { cert: cert.as_ref().to_vec(), how }))
                    .with_no_client_auth();
                Some(Arc::new(c))
            }
            None => {
                // (a name that cannot be found now is looked up again with each call, so it must be this computer's by its look)
                if !addr.to_socket_addrs().map_err(|e| format!("{addr}: {e}"))?.all(|a| a.ip().is_loopback()) {
                    return Err(format!("{addr} is another computer: give its certificate with --standby-cert (the file speedydb-cert.pem beside its tokens), so that everything is encrypted and it is surely that server"));
                }
                None
            }
        };
        Ok(Peer { addr: addr.into(), token: token.into(), tls })
    }

    pub fn call(&self, method: &str, path: &str) -> Result<(u16, Vec<u8>), String> {
        use std::net::ToSocketAddrs;
        let at = |e: std::io::Error| format!("{}: {e}", self.addr);
        let to = self.addr.to_socket_addrs().map_err(at)?.next().ok_or_else(|| format!("{}: no address", self.addr))?;
        if self.tls.is_none() && !to.ip().is_loopback() {
            return Err(format!("{} is not this computer any more", self.addr));
        }
        let s = TcpStream::connect_timeout(&to, Duration::from_secs(5)).map_err(at)?;
        let _ = (s.set_read_timeout(Some(Duration::from_secs(30))), s.set_write_timeout(Some(Duration::from_secs(10))), s.set_nodelay(true));
        let mut s: Box<dyn Both> = match &self.tls {
            None => Box::new(s),
            Some(c) => {
                let c = rustls::ClientConnection::new(c.clone(), rustls::pki_types::ServerName::from(to.ip())).map_err(|e| e.to_string())?;
                Box::new(rustls::StreamOwned::new(c, s))
            }
        };
        let req = format!("{method} {path} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", self.addr, self.token);
        s.write_all(req.as_bytes()).and_then(|_| s.flush()).map_err(at)?;
        let (mut got, mut buf) = (Vec::new(), vec![0u8; 1 << 16]);
        let head = loop {
            if let Some(i) = got.windows(4).position(|w| w == b"\r\n\r\n") {
                break i;
            }
            let n = s.read(&mut buf).map_err(at)?;
            if n == 0 || got.len() > 1 << 16 {
                return Err(format!("{}: not an answer of a SpeedyDB server", self.addr));
            }
            got.extend_from_slice(&buf[..n]);
        };
        let text = String::from_utf8_lossy(&got[..head]).to_lowercase();
        let status = text.split_whitespace().nth(1).and_then(|c| c.parse().ok()).unwrap_or(0);
        let len: usize = text.lines().find_map(|l| l.strip_prefix("content-length:")).and_then(|n| n.trim().parse().ok()).ok_or("an answer without its length")?;
        let mut body = got.split_off(head + 4);
        while body.len() < len {
            let n = s.read(&mut buf).map_err(at)?;
            if n == 0 {
                return Err(format!("{}: the answer broke off", self.addr));
            }
            body.extend_from_slice(&buf[..n]);
        }
        body.truncate(len);
        Ok((status, body))
    }

    fn get(&self, path: &str) -> Result<Vec<u8>, String> {
        match self.call("GET", path)? {
            (200, b) => Ok(b),
            (c, b) => Err(format!("{} answered {c}: {}", self.addr, String::from_utf8_lossy(&b))),
        }
    }
}

// ---------------------------------------------------------------- the standby's side

fn text<'a>(j: &'a J, k: &str) -> &'a str {
    j[k].as_str().unwrap_or("")
}

fn number(j: &J, k: &str) -> u64 {
    j[k].as_u64().unwrap_or(0)
}

/// A name from the main server, as part of a path here.
fn safe(p: &str) -> Result<&str, String> {
    let ok = !p.is_empty() && !p.starts_with('/') && !p.contains(['\\', ':']) && p.split('/').all(|s| !s.is_empty() && s != "." && s != "..");
    if ok { Ok(p) } else { Err(format!("a file name that is none: {p:?}")) }
}

fn listed(t: &J) -> Result<Vec<Listed>, String> {
    let none = || "a round that cannot be read".to_string();
    t["files"]
        .as_array()
        .ok_or_else(none)?
        .iter()
        .map(|f| Ok(Listed { path: safe(f[0].as_str().ok_or_else(none)?)?.to_string(), len: f[1].as_u64().ok_or_else(none)?, ver: f[2].as_str().and_then(|v| v.parse().ok()).ok_or_else(none)? }))
        .collect()
}

/// Where a file is kept: another version is another file, but a log only grows.
fn kept(f: &Listed) -> String {
    if is_log(&f.path) { f.path.clone() } else { format!("{}@{}-{}", f.path, f.ver, f.len) }
}

fn fetch(peer: &Peer, n: u64, f: &Listed, to: &Path, grows: bool) -> Result<(), String> {
    if let Some(p) = to.parent() {
        fs::create_dir_all(p).map_err(io(p))?;
    }
    let have = fs::metadata(to).map_or(0, |m| m.len());
    if have == f.len && to.exists() {
        return Ok(());
    }
    let part = if grows { to.to_path_buf() } else { to.with_file_name(format!("{}.part", to.file_name().unwrap_or_default().to_string_lossy())) };
    let mut out = fs::OpenOptions::new().create(true).write(true).truncate(false).open(&part).map_err(io(&part))?;
    // (a log that is shorter now was cut at a half-written end: what stays is the same)
    let mut at = if grows { have.min(f.len) } else { 0 };
    out.set_len(at).and_then(|_| out.seek(SeekFrom::Start(at))).map_err(io(&part))?;
    while at < f.len {
        let len = PIECE.min(f.len - at);
        let mut b = peer.get(&format!("/repl/file?n={n}&path={}&from={at}&len={len}", f.path))?;
        let crc = b.split_off(b.len().saturating_sub(4));
        if b.len() as u64 != len || crc != crc32fast::hash(&b).to_le_bytes() {
            return Err(format!("{}: a piece arrived damaged", f.path));
        }
        out.write_all(&b).map_err(io(&part))?;
        at += len;
    }
    out.sync_all().map_err(io(&part))?;
    drop(out);
    if !grows {
        crate::format::rename_retry(&part, to).map_err(io(to))?;
    }
    let _ = crate::format::fsync_parent(to);
    Ok(())
}

fn read_round(root: &Path) -> Result<Option<J>, String> {
    let p = root.join(IN).join("ROUND");
    match fs::read_to_string(&p) {
        Ok(t) => serde_json::from_str(&t).map(Some).map_err(|e| format!("{}: {e}", p.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io(&p)(e)),
    }
}

/// The transactions committed on the main server, as far as `round` says.
fn known(root: &Path, round: &J) -> Result<Vec<u64>, String> {
    let p = root.join(IN).join("gs");
    let b = fs::read(&p).unwrap_or_default();
    let n = number(round, "gs_count") as usize;
    if b.len() < n * 8 {
        return Err(format!("{}: too short", p.display()));
    }
    Ok(b[..n * 8].chunks(8).map(|c| u64::from_le_bytes(c.try_into().unwrap())).collect())
}

/// A table's files as they were in the round, in a directory of their own.
fn build(root: &Path, t: &J, to: &Path) -> Result<(), String> {
    let from = root.join(IN).join("files").join(safe(text(t, "id"))?);
    let _ = fs::remove_dir_all(to);
    for f in listed(t)? {
        let (a, b) = (from.join(kept(&f)), to.join(&f.path));
        let p = b.parent().unwrap_or(to);
        fs::create_dir_all(p).map_err(io(p))?;
        if f.path.starts_with("parts/") && fs::hard_link(&a, &b).is_ok() {
            continue;
        }
        let mut src = fs::File::open(&a).map_err(io(&a))?.take(f.len);
        let mut dst = fs::File::create(&b).map_err(io(&b))?;
        if std::io::copy(&mut src, &mut dst).map_err(io(&b))? != f.len {
            return Err(format!("{}: too short", a.display()));
        }
        dst.sync_all().map_err(io(&b))?;
    }
    Ok(())
}

fn pending(root: &Path, round: &J) -> Result<Vec<(u64, Vec<u8>)>, String> {
    match text(round, "pending") {
        "" => Ok(vec![]),
        n => {
            let p = root.join(IN).join(safe(n)?);
            repl::decode_wal_stream(&fs::read(&p).map_err(io(&p))?)
        }
    }
}

/// Fetches a round and makes it this standby's state. `at`: the last log record here.
fn take(root: &Path, peer: &Peer, epoch: u64, at: Option<u64>) -> Result<J, String> {
    let dir = root.join(IN);
    fs::create_dir_all(dir.join("files")).map_err(io(&dir))?;
    let last = read_round(root)?.filter(|_| at.is_some());
    let count = last.as_ref().map_or(0, |r| number(r, "gs_count"));
    let base = at.is_none();
    let b = peer.get(&if base { "/repl/round?base=1&gs=0".to_string() } else { format!("/repl/round?gs={count}&epoch={epoch}") })?;
    let mut r: J = serde_json::from_slice(&b).map_err(|e| format!("a round that cannot be read: {e}"))?;
    let mut all = Vec::new();
    for t in r["tables"].as_array().ok_or("a round without tables")? {
        safe(text(t, "name"))?;
        for f in listed(t)? {
            let to = dir.join("files").join(safe(text(t, "id"))?).join(kept(&f));
            fetch(peer, number(t, "n"), &f, &to, is_log(&f.path))?;
            all.push(to);
        }
    }
    if base {
        let to = dir.join("base");
        let _ = fs::remove_dir_all(&to);
        for f in listed(&r["rows"])? {
            fetch(peer, number(&r["rows"], "n"), &f, &to.join(&f.path), false)?;
        }
        r["base"] = json!(true);
    }
    // committed transactions: added at the end, counted by the round
    let gs: Vec<u8> = r["gs"].as_array().ok_or("a round without transactions")?.iter().filter_map(J::as_u64).flat_map(u64::to_le_bytes).collect();
    let p = dir.join("gs");
    let mut f = fs::OpenOptions::new().create(true).write(true).truncate(false).open(&p).map_err(io(&p))?;
    f.set_len(count * 8).and_then(|_| f.seek(SeekFrom::End(0))).and_then(|_| f.write_all(&gs)).and_then(|_| f.sync_all()).map_err(io(&p))?;
    r["gs_count"] = json!(count + gs.len() as u64 / 8);
    r["gs"] = J::Null;
    // log records up to the round's moment, if one of them has its other half in column tables
    if let Some(mut at) = at {
        let mut recs = Vec::new();
        while at < number(&r, "upto") {
            let b = peer.get(&format!("/repl/wal?from_lsn={at}&epoch={epoch}"))?;
            let more = repl::decode_wal_stream(b.get(8..).unwrap_or_default())?;
            at = more.last().ok_or("the main server's log ends too early")?.0;
            recs.extend(more);
        }
        recs.retain(|x| x.0 <= number(&r, "upto"));
        if recs.iter().any(|x| crate::rows::both_kinds(&x.1).is_some()) {
            let name = format!("pending-{}", number(&r, "cols"));
            write_atomic(&dir.join(&name), &repl::encode_frames(&recs))?;
            r["pending"] = json!(name);
        }
    }
    crate::fault::crash("standby_before_round");
    write_atomic(&dir.join("ROUND"), r.to_string().as_bytes())?;
    crate::fault::crash("standby_after_round");
    // what no round names any more
    let keep: HashSet<PathBuf> = all.into_iter().collect();
    let mut todo = vec![dir.join("files")];
    while let Some(d) = todo.pop() {
        for e in fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                todo.push(p);
            } else if !keep.contains(&p) {
                let _ = fs::remove_file(&p);
            }
        }
        let _ = fs::remove_dir(&d); // (if empty)
    }
    for e in fs::read_dir(&dir).into_iter().flatten().flatten() {
        let n = e.file_name().to_string_lossy().to_string();
        if n.starts_with("pending-") && n != text(&r, "pending") {
            let _ = fs::remove_file(e.path());
        }
    }
    Ok(r)
}

fn aside(root: &Path, p: &Path) -> Result<(), String> {
    if !p.exists() {
        return Ok(());
    }
    let d = root.join(".dropped");
    fs::create_dir_all(&d).map_err(io(&d))?;
    let at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    crate::format::rename_retry(p, &d.join(format!("{}.{at}", p.file_name().unwrap_or_default().to_string_lossy()))).map_err(io(p))
}

/// Puts the application tables of a first copy in their place (also after a crash).
fn place(root: &Path, r: &J) -> Result<(), String> {
    let from = root.join(IN).join("base");
    if r["base"] != json!(true) || !from.exists() {
        return Ok(());
    }
    aside(root, &root.join("rows"))?;
    aside(root, &root.join("txlog"))?; // (of another life of this directory)
    crate::format::rename_retry(&from, &root.join("rows")).map_err(io(&from))?;
    let _ = crate::format::fsync_dir(root);
    Ok(())
}

/// Before anything is opened: makes `root` a standby of `peer`, with a copy of all its data if it
/// has none. Whether it has rounds (then its own tables are not opened, see `Follower`).
pub fn prepare(root: &Path, peer: &Peer, cert: Option<&Path>) -> Result<bool, String> {
    let marks = |n: &str| root.join(n).exists();
    let again = marks(AGAIN) || marks(REPLACED);
    let own = marks("rows") || fs::read_dir(root).into_iter().flatten().flatten().any(|e| e.path().join("table.spec").exists());
    if own && !again && !marks(repl::STANDBY_FILE) && !marks(RESTORED) {
        return Err(format!("{} holds a database of its own: a standby starts from an empty directory (it fetches a copy itself) or a restored backup", root.display()));
    }
    let _ = fs::remove_dir_all(root.join(IN).join("live"));
    if again || !(marks("rows") || read_round(root)?.is_some_and(|r| r["base"] == json!(true))) {
        println!("Fetching a copy of {}", peer.addr);
        let t0 = Instant::now();
        let _ = fs::remove_file(root.join(IN).join("ROUND"));
        let r = take(root, peer, 0, None)?;
        repl::write_epoch(root, number(&r, "epoch"))?;
        println!("Fetched in {:.1} s", t0.elapsed().as_secs_f64());
    }
    let round = read_round(root)?;
    if let Some(r) = &round {
        place(root, r)?;
        txn::learn(root, number(r, "boot"), &known(root, r)?)?;
    }
    let cert = cert.map(|c| std::path::absolute(c).unwrap_or(c.into())).map(|c| c.display().to_string()).unwrap_or_default();
    write_atomic(&root.join(repl::STANDBY_FILE), format!("{}\n{cert}\n", peer.addr).as_bytes())?;
    for f in [AGAIN, REPLACED, RESTORED, FENCE] {
        let _ = fs::remove_file(root.join(f));
    }
    Ok(round.is_some())
}

/// `promote`: the last round's tables become this directory's own. Each step can be done again.
pub fn settle(root: &Path) -> Result<(), String> {
    if let Some(r) = read_round(root)? {
        place(root, &r)?;
        txn::learn(root, number(&r, "boot"), &known(root, &r)?)?;
        {
            let store = Store::open(&root.join("rows"))?;
            for (lsn, rec) in pending(root, &r)? {
                store.apply_replicated(lsn, &rec)?;
            }
        }
        let tables = r["tables"].as_array().cloned().unwrap_or_default();
        for e in fs::read_dir(root).map_err(io(root))?.flatten() {
            let n = e.file_name().to_string_lossy().to_string();
            if e.path().join("table.spec").exists() && !tables.iter().any(|t| text(t, "name") == n) {
                aside(root, &e.path())?;
            }
        }
        for t in &tables {
            let new = root.join(IN).join("final");
            build(root, t, &new)?;
            aside(root, &root.join(text(t, "name")))?;
            crate::format::rename_retry(&new, &root.join(text(t, "name"))).map_err(io(&new))?;
        }
        let _ = crate::format::fsync_dir(root);
    }
    Ok(())
}

/// After `promote`, and on a server that is no standby: what a standby kept.
pub fn forget(root: &Path) {
    let _ = fs::remove_dir_all(root.join(IN));
}

/// Tells the server this one replaced that it must take no more writes, until it has heard it.
pub fn fence_old(root: PathBuf, token: String, epoch: u64) {
    let Ok(t) = fs::read_to_string(root.join(FENCE)) else { return };
    let mut l = t.lines();
    let (addr, cert) = (l.next().unwrap_or("").to_string(), l.next().unwrap_or("").to_string());
    std::thread::spawn(move || {
        let mut told = false;
        loop {
            let r = Peer::new(&addr, &token, (!cert.is_empty()).then(|| Path::new(&cert))).and_then(|p| p.call("POST", &format!("/repl/fence?epoch={epoch}")));
            match r {
                Ok((200, _)) => {
                    println!("The old main server {addr} knows that it was replaced: it takes no more writes");
                    let _ = fs::remove_file(root.join(FENCE));
                    return;
                }
                r if !told => {
                    told = true;
                    let why = r.map_or_else(|e| e, |(c, b)| format!("{c} {}", String::from_utf8_lossy(&b)));
                    eprintln!("WARNING: the old main server {addr} could not be told that it was replaced ({why}). Keep it off; it is tried again every second.");
                }
                _ => {}
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    });
}

/// Follows the main server.
pub struct Follower {
    pub root: PathBuf,
    pub peer: Peer,
    pub store: Arc<Store>,
    pub repl: Arc<ReplState>,
    pub tables: Arc<Tables>,
    pub db: Arc<SqlEngine>,
    /// The tables being read: by name, the state (id and files) they were opened from.
    open: HashMap<String, String>,
    next: u64,
    shown: Instant,
    cost: Duration,
    warned: Vec<J>,
}

impl Follower {
    pub fn new(root: PathBuf, peer: Peer, store: Arc<Store>, repl: Arc<ReplState>, tables: Arc<Tables>, db: Arc<SqlEngine>) -> Follower {
        Follower { root, peer, store, repl, tables, db, open: HashMap::new(), next: 1, shown: Instant::now(), cost: Duration::ZERO, warned: vec![] }
    }

    /// Opens the round's tables for queries, and applies the log records that belong with them:
    /// queries see all of it at once.
    fn show(&mut self, r: &J) -> Result<(), String> {
        let t0 = Instant::now();
        let list = r["tables"].as_array().cloned().unwrap_or_default();
        let live = self.root.join(IN).join("live");
        let mut new = Vec::new();
        for t in &list {
            let (name, state) = (text(t, "name"), format!("{} {}", t["id"], t["files"]));
            if self.open.get(name) != Some(&state) {
                let dir = live.join(self.next.to_string()).join(name);
                build(&self.root, t, &dir)?;
                new.push((name.to_string(), state, dir));
            }
        }
        self.next += 1;
        let gs = known(&self.root, r)?;
        let recs = pending(&self.root, r)?;
        txn::learn(&self.root, number(r, "boot"), &gs)?;
        let mut opened = Vec::new();
        for (name, state, dir) in new {
            opened.push((GTable::open(&name, &dir, None, None, true)?, state));
        }
        let names: HashSet<&str> = list.iter().map(|t| text(t, "name")).collect();
        let changed = !opened.is_empty() || self.open.keys().any(|n| !names.contains(n.as_str()));
        {
            let _gate = txn::gate().blocking_write();
            let gone: Vec<String> = self.tables.map.read().unwrap().iter().filter(|(n, t)| t.dir.starts_with(&self.root) && !names.contains(n.as_str())).map(|x| x.0.clone()).collect();
            for n in gone {
                self.tables.map.write().unwrap().remove(&n);
                self.db.deregister(&n)?;
                self.open.remove(&n);
            }
            for (t, state) in opened {
                self.open.insert(t.name.clone(), state);
                crate::gtable::http::install(&self.tables, &self.db, t)?;
            }
            for (lsn, rec) in &recs {
                self.store.apply_replicated(*lsn, rec)?;
            }
            if !recs.is_empty() {
                txn::shown_both();
            }
        }
        self.repl.changed.store(true, Ordering::SeqCst);
        if changed {
            self.db.renew_views()?;
        }
        // earlier states, once no query reads them (Windows keeps open files)
        let used: HashSet<PathBuf> = self.tables.map.read().unwrap().values().filter_map(|t| t.dir.parent().map(Path::to_path_buf)).collect();
        for e in fs::read_dir(&live).into_iter().flatten().flatten().filter(|e| !used.contains(&e.path())) {
            let _ = fs::remove_dir_all(e.path());
        }
        self.shown = Instant::now();
        self.cost = t0.elapsed();
        Ok(())
    }

    /// Opens what the last round holds: when the server starts.
    pub fn start(mut self) -> Result<(), String> {
        let round = read_round(&self.root)?;
        if let Some(r) = &round {
            self.show(r)?;
        }
        std::thread::Builder::new().name("speedydb-standby".into()).spawn(move || self.run(round)).map(|_| ()).map_err(|e| e.to_string())
    }

    fn run(mut self, mut round: Option<J>) {
        let mut said = String::new();
        // the last round is on the disk, but queries do not read it yet
        let mut behind = false;
        while self.repl.is_standby() {
            match self.step(&mut round, &mut behind) {
                Ok(()) => said.clear(),
                Err(e) => {
                    if e != said {
                        eprintln!("standby: {e}");
                        said = e;
                    }
                    std::thread::sleep(Duration::from_millis(500));
                }
            }
        }
    }

    fn step(&mut self, round: &mut Option<J>, behind: &mut bool) -> Result<(), String> {
        let epoch = self.repl.epoch();
        let at = self.store.last_logged()?;
        let have = round.as_ref().map_or(0, |r| number(r, "cols"));
        let (code, body) = self.peer.call("GET", &format!("/repl/wal?from_lsn={at}&epoch={epoch}&cols={have}&wait=1"))?;
        if code != 200 {
            let why = String::from_utf8_lossy(&body).to_string();
            if code == 409 && why.contains("stale") {
                say(write_atomic(&self.root.join(AGAIN), b""));
                return Err(format!("the main server was replaced since ({why}): restart this standby, it then fetches a new copy"));
            }
            return Err(format!("{} answered {code}: {why}", self.peer.addr));
        }
        let cols = u64::from_le_bytes(body.get(..8).ok_or("an empty answer")?.try_into().unwrap());
        let mut need = round.is_none();
        let mut any = false;
        for (lsn, rec) in repl::decode_wal_stream(&body[8..])? {
            // its other half is in column tables: both come with a round
            if let Some(g) = crate::rows::both_kinds(&rec) && !txn::committed(&self.root.join("rows"), g)? {
                need = true;
                break;
            }
            if let Err(e) = self.store.apply_replicated(lsn, &rec) {
                if e.contains("records between are gone") {
                    say(write_atomic(&self.root.join(AGAIN), b""));
                }
                return Err(e);
            }
            any = true;
        }
        if any {
            self.repl.changed.store(true, Ordering::SeqCst);
        }
        let ack = |s: &Self, cols: u64| s.peer.call("POST", &format!("/repl/ack?lsn={}&cols={cols}&epoch={epoch}", s.store.last_logged()?)).map(|_| ());
        if any {
            ack(self, have)?;
        }
        if need || cols != have {
            let r = take(&self.root, &self.peer, epoch, Some(self.store.last_logged()?))?;
            if r["left_out"] != json!(self.warned) {
                self.warned = r["left_out"].as_array().cloned().unwrap_or_default();
                eprintln!("WARNING: not in the main server's data directory, so not on this standby: {}", r["left_out"]);
            }
            let first = round.is_none();
            *round = Some(r);
            *behind = true;
            let r = round.as_ref().expect("just taken");
            if first || !text(r, "pending").is_empty() {
                self.show(r)?;
                *behind = false;
            }
            ack(self, number(r, "cols"))?;
        }
        if *behind && self.shown.elapsed() >= Duration::from_secs(1).max(self.cost * 10) {
            self.show(round.as_ref().expect("a round"))?;
            *behind = false;
        }
        Ok(())
    }
}
