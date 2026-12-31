//! InfluxDB line protocol over raw TCP (`serve --ilp-port`), as QuestDB and Telegraf send it.
//!
//! A connection starts with one line `auth <token>` (an admin token: ingest over HTTP needs one
//! too), then any number of lines. Each line's measurement names the table. Lines are buffered
//! per table and committed (`GTable::parse_ilp`, then `commit`) every SPEEDYDB_ILP_FLUSH_ROWS
//! rows (default 50,000), when the client pauses for 100 ms, and at the end of the connection.
//! Like QuestDB's TCP endpoint, it sends nothing back while all is well: on an error it writes
//! one line `error: <message>` and closes the connection. Rows from earlier flushes stay
//! committed; the failing flush commits none of its rows. Use `POST /t/<name>/ingest?format=ilp`
//! when each batch needs an answer.

use super::Tables;
use crate::catalog::{AuthConfig, Role};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, ErrorKind, Write};
use crate::net::{Conn, Tls};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const MAX_CONNECTIONS: usize = 256;

fn flush_rows() -> usize {
    std::env::var("SPEEDYDB_ILP_FLUSH_ROWS").ok().and_then(|v| v.parse().ok()).unwrap_or(50_000).max(1)
}

/// The measurement of a line: up to the first unescaped `,` or space.
fn measurement(line: &str) -> String {
    let mut out = String::new();
    let mut it = line.chars();
    while let Some(c) = it.next() {
        match c {
            '\\' => {
                if let Some(n) = it.next() {
                    out.push(n);
                }
            }
            ',' | ' ' => break,
            c => out.push(c),
        }
    }
    out
}

/// Accepts connections on `addr` until the process ends.
pub fn serve_ilp(addr: &str, tables: Arc<Tables>, auth: Arc<AuthConfig>, tls: Option<Tls>) -> Result<(), String> {
    let listener = TcpListener::bind(addr).map_err(|e| format!("line protocol bind {addr} failed: {e}"))?;
    println!("Line protocol on {}://{addr} (first line: auth <admin token>)", if tls.is_some() { "tls" } else { "tcp" });
    let open = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        let Ok(mut stream) = stream else { continue };
        if open.load(Ordering::Relaxed) >= MAX_CONNECTIONS {
            let _ = stream.write_all(b"error: too many line-protocol connections\n");
            continue;
        }
        open.fetch_add(1, Ordering::Relaxed);
        let (tables, auth, open, tls) = (tables.clone(), auth.clone(), open.clone(), tls.clone());
        std::thread::spawn(move || {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
            match Conn::accept(stream, tls.as_ref()) {
                Ok(stream) => {
                    if let Err(e) = connection(&stream, &tables, &auth) {
                        let _ = (&stream).write_all(format!("error: {e}\n").as_bytes());
                    }
                    stream.close();
                }
                Err(Some(mut stream)) => {
                    let _ = stream.write_all(b"error: this server takes encrypted connections only (TLS)\n");
                    crate::net::hang_up(stream);
                }
                Err(None) => {}
            }
            open.fetch_sub(1, Ordering::Relaxed);
        });
    }
    Ok(())
}

fn connection(stream: &Conn, tables: &Tables, auth: &AuthConfig) -> Result<(), String> {
    let mut r = BufReader::with_capacity(1 << 20, stream);
    let mut line = String::new();
    // authentication first, with a deadline
    stream.set_read_timeout(Some(Duration::from_secs(10))).map_err(|e| e.to_string())?;
    if r.read_line(&mut line).map_err(|e| format!("reading auth line: {e}"))? == 0 {
        return Ok(());
    }
    let token = line.trim().strip_prefix("auth ").ok_or("the first line must be `auth <token>`")?.trim();
    match auth.identify(token) {
        Some((Role::Admin, _)) => {}
        Some(_) => return Err("line protocol needs the admin token".into()),
        None => return Err("invalid token".into()),
    }
    stream.set_read_timeout(Some(Duration::from_millis(100))).map_err(|e| e.to_string())?;
    let limit = flush_rows();
    // per table: buffered lines and their count
    let mut bufs: HashMap<String, (String, usize)> = HashMap::new();
    let flush = |bufs: &mut HashMap<String, (String, usize)>, only: Option<&str>| -> Result<(), String> {
        let names: Vec<String> = bufs.keys().filter(|k| only.is_none_or(|o| o == k.as_str())).cloned().collect();
        for name in names {
            let Some((body, n)) = bufs.remove(&name) else { continue };
            if n == 0 {
                continue;
            }
            let t = tables.get(&name).ok_or_else(|| format!("no table {name}"))?;
            let b = t.parse_ilp(body.as_bytes(), "n")?;
            t.commit(b)?;
        }
        Ok(())
    };
    loop {
        line.clear();
        match r.read_line(&mut line) {
            Ok(0) => return flush(&mut bufs, None),
            Ok(_) => {
                let l = line.trim_end_matches(['\n', '\r']);
                if l.trim().is_empty() || l.starts_with('#') {
                    continue;
                }
                let m = measurement(l);
                if m.is_empty() {
                    return Err("a line without a measurement (table name)".into());
                }
                let full = {
                    let e = bufs.entry(m.clone()).or_default();
                    e.0.push_str(l);
                    e.0.push('\n');
                    e.1 += 1;
                    e.1 >= limit
                };
                if full {
                    flush(&mut bufs, Some(&m))?;
                }
            }
            // A pause (no bytes for 100 ms): commit what is buffered. If the pause fell inside
            // a line, `read_line` has kept the bytes read so far: finish that line first.
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                if !line.is_empty() {
                    let rest = std::mem::take(&mut line);
                    let mut more = String::new();
                    loop {
                        match r.read_line(&mut more) {
                            Ok(_) => break,
                            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => continue,
                            Err(e) => return Err(e.to_string()),
                        }
                    }
                    line = rest + &more;
                    let l = line.trim_end_matches(['\n', '\r']).to_string();
                    if !l.trim().is_empty() && !l.starts_with('#') {
                        let m = measurement(&l);
                        let e = bufs.entry(m).or_default();
                        e.0.push_str(&l);
                        e.0.push('\n');
                        e.1 += 1;
                    }
                    if line.is_empty() || !line.ends_with('\n') {
                        // the connection ended mid-line
                        return flush(&mut bufs, None);
                    }
                    continue;
                }
                flush(&mut bufs, None)?;
            }
            Err(e) => return Err(e.to_string()),
        }
    }
}
