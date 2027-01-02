// SpeedyDB Unified Server — HTTP/1.1 + WebSocket (RFC 6455) + RBAC
// Wires the general tables (src/gtable), the DataFusion SQL layer (src/sql) and the dashboard.
// The original dashboard endpoints below answer over the *default table* (the one a `.spdb` file
// argument was imported as, see `GTable::table_dir_for_spdb`), with their original request and
// reply shapes; `/t/<name>/...` serves any table:
//   GET  /             (the live dashboard page, demo/dashboard.html; no data, no token)
//   GET  /health
//   GET  /viewport?offset=0&limit=100[&sort=val|ts][&desc=1]
//   GET  /find?q=<val_min>&ts_lo=...&ts_hi=...&limit=100
//   POST /sql          (body: SQL text; role comes from the bearer token)
//
// Security: every endpoint except / and /health needs `Authorization: Bearer <token>`
// (/ws takes `?token=` because browsers cannot set headers on WebSockets). The
// `Host` header must match the bound address (blocks DNS rebinding), browser
// `Origin`s must be on an explicit allow-list (no wildcard CORS), connections are
// capped and slow clients time out.
//   POST /brush        (body: "ts_lo,ts_hi,val_min,bins" -> count, sum and a time histogram; broadcasts)
//   GET  /metrics      (per-endpoint count, errors, p50/p95/p99/max ms, slow requests, memory)
//   POST /ingest       (admin; body: CSV lines in the default table's column order, broadcast)
//   GET  /ws           (RFC 6455 WebSocket for live crossfilter tile deltas)

use crate::catalog::{AuthConfig, Role};
use crate::sql::{SqlEngine, SqlError};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use crate::net::{Conn, Tls};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

pub const MAX_HTTP_CONNECTIONS: usize = 64;
pub const MAX_WS_CLIENTS: usize = 64;
const MAX_HEADER_LINE: u64 = 8 * 1024;
const MAX_HEADERS: usize = 64;
/// Request bodies of `/t/<name>/...` (ingest batches) may be up to this size.
const MAX_TABLE_BODY: usize = 256 * 1024 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(15);

pub struct ServerState {
    pub sql: Arc<SqlEngine>,
    pub ws_clients: Mutex<Vec<WsClient>>,
    /// The latest ingest notice per general table not yet sent to WebSocket clients: coalesced,
    /// sent by `flush_ws_pending` every 50 ms (see `serve_http`), so the last one is never lost.
    pub ws_pending: Mutex<HashMap<String, String>>,
    pub auth: AuthConfig,
    /// The general table the original endpoints (`/viewport`, `/brush`, `/ingest`) answer over.
    pub default_table: Option<String>,
    /// Per-endpoint request counts and latency, served at `GET /metrics`.
    pub metrics: crate::metrics::Metrics,
    /// General tables (`/tables`, `/t/<name>/...`, and SQL by name).
    pub tables: Arc<crate::gtable::Tables>,
    /// In-flight `/sql` and `/t/...` requests per user.
    pub user_inflight: Mutex<HashMap<String, usize>>,
}

fn parse_query_params(qs: &str) -> HashMap<String, String> {
    let mut m = HashMap::new();
    for pair in qs.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            m.insert(k.to_string(), v.to_string());
        }
    }
    m
}


pub(crate) fn json_escape(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if (c as u32) < 0x20 => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o
}

impl ServerState {
    /// A promoted standby took this server's place: no more writes, also after a restart.
    fn replaced(&self) {
        if let Some(s) = self.sql.rows_store() {
            s.read_only.store(true, Ordering::SeqCst);
        }
        self.sql.repl.is_standby.store(true, Ordering::SeqCst);
        if let Some(d) = &self.tables.data_dir
            && let Err(e) = std::fs::write(d.join(crate::mirror::REPLACED), b"")
        {
            eprintln!("could not note that this server was replaced: {e}");
        }
        eprintln!("This server was replaced by a promoted standby: it takes no more writes.");
    }

    fn heard(&self) {
        if self.sql.repl.heard()
            && let Some(d) = &self.tables.data_dir
        {
            let _ = std::fs::write(d.join("HAD_STANDBY"), b"");
        }
    }
}

fn json_error(msg: &str) -> String {
    format!("{{\"error\":\"{}\"}}", json_escape(msg))
}

thread_local! {
    /// Status code of the last response written on this thread (each connection has its own
    /// thread), read by `handle_http` for the request metrics.
    static LAST_STATUS: std::cell::Cell<u16> = const { std::cell::Cell::new(0) };
    /// The request on this thread accepts a gzip response.
    static ACCEPT_GZIP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn gzip(body: &[u8]) -> Option<Vec<u8>> {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    let mut e = GzEncoder::new(Vec::with_capacity(body.len() / 4), Compression::fast());
    e.write_all(body).ok()?;
    e.finish().ok()
}

/// Limits on what one response may carry (JSON is for screens; bulk export goes as Arrow).
fn max_json_rows() -> usize {
    std::env::var("SPEEDYDB_MAX_JSON_ROWS").ok().and_then(|v| v.parse().ok()).unwrap_or(1_000_000)
}
fn max_export_bytes() -> usize {
    std::env::var("SPEEDYDB_MAX_EXPORT_MB").ok().and_then(|v| v.parse::<usize>().ok()).unwrap_or(8192) << 20
}
fn max_user_queries() -> usize {
    std::env::var("SPEEDYDB_MAX_QUERIES_PER_USER").ok().and_then(|v| v.parse().ok()).filter(|&n| n > 0).unwrap_or(16)
}

/// Counts one user's in-flight queries; released on drop.
pub struct UserSlot<'a>(&'a Mutex<HashMap<String, usize>>, String);
impl Drop for UserSlot<'_> {
    fn drop(&mut self) {
        let mut m = self.0.lock().unwrap();
        if let Some(n) = m.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                m.remove(&self.1);
            }
        }
    }
}

fn user_slot<'a>(m: &'a Mutex<HashMap<String, usize>>, user: &str) -> Option<UserSlot<'a>> {
    let mut g = m.lock().unwrap();
    let n = g.entry(user.to_string()).or_insert(0);
    if *n >= max_user_queries() {
        return None;
    }
    *n += 1;
    Some(UserSlot(m, user.to_string()))
}

/// `/sql` as an Arrow IPC stream: written batch by batch to the socket (no length, the
/// connection closes at the end), so a large result is never copied into one buffer.
fn arrow_resp(stream: &mut Conn, cors: &Option<String>, out: &crate::sql::SqlOutput) -> std::io::Result<()> {
    LAST_STATUS.set(200);
    let cors_hdr = match cors {
        Some(o) => format!("Access-Control-Allow-Origin: {o}\r\nVary: Origin\r\n"),
        None => String::new(),
    };
    let rows: usize = out.batches.iter().map(|b| b.num_rows()).sum();
    let head = format!("HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apache.arrow.stream\r\nX-Rows: {rows}\r\n{cors_hdr}Connection: close\r\n\r\n");
    let mut w = std::io::BufWriter::with_capacity(1 << 20, stream);
    w.write_all(head.as_bytes())?;
    let mut ipc = datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut w, &out.schema).map_err(std::io::Error::other)?;
    for b in &out.batches {
        ipc.write(b).map_err(std::io::Error::other)?;
    }
    ipc.finish().map_err(std::io::Error::other)?;
    drop(ipc);
    w.flush()
}

/// `cors` is the request's Origin, set only when that origin is on the allow-list.
fn http_resp(stream: &mut Conn, cors: &Option<String>, status: &str, ctype: &str, body: &str) -> std::io::Result<()> {
    http_resp_hdr(stream, cors, status, ctype, body, "")
}

/// `http_resp` with extra header lines (each ending in CRLF).
fn http_resp_hdr(stream: &mut Conn, cors: &Option<String>, status: &str, ctype: &str, body: &str, extra: &str) -> std::io::Result<()> {
    http_resp_bytes(stream, cors, status, ctype, body.as_bytes(), extra)
}

/// Binary variant of `http_resp_hdr` (with gzip when accepted and >= 1 KiB).
fn http_resp_bytes(stream: &mut Conn, cors: &Option<String>, status: &str, ctype: &str, body: &[u8], extra: &str) -> std::io::Result<()> {
    LAST_STATUS.set(status.split(' ').next().and_then(|c| c.parse().ok()).unwrap_or(0));
    let cors_hdr = match cors {
        Some(o) => format!(
            "Access-Control-Allow-Origin: {o}\r\nVary: Origin\r\nAccess-Control-Allow-Headers: Authorization, Content-Type\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\n"
        ),
        None => String::new(),
    };
    let cors_hdr = cors_hdr + extra;
    if body.len() >= 1024 && ACCEPT_GZIP.get() {
        if let Some(z) = gzip(body) {
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Encoding: gzip\r\nVary: Accept-Encoding\r\nContent-Length: {}\r\n{cors_hdr}Connection: close\r\n\r\n",
                z.len()
            );
            stream.write_all(head.as_bytes())?;
            stream.write_all(&z)?;
            return stream.flush();
        }
    }
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\n{cors_hdr}Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

const DASHBOARD_HTML: &str = include_str!("../demo/dashboard.html");

/// Serves a static HTML page with headers that keep it from loading anything foreign or
/// being framed by another site.
fn page_resp(stream: &mut Conn, html: &str) -> std::io::Result<()> {
    LAST_STATUS.set(200);
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\n\
         Content-Security-Policy: default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'\r\n\
         X-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{html}",
        html.len()
    );
    stream.write_all(resp.as_bytes())?;
    stream.flush()
}

// Minimal SHA-1 + Base64 for RFC 6455 WebSocket handshake (zero external crates).
fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let mut msg = data.to_vec();
    let bit_len = (msg.len() as u64) * 8;
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for i in 0..80 {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a.rotate_left(5).wrapping_add(f).wrapping_add(e).wrapping_add(k).wrapping_add(w[i]);
            e = d; d = c; c = b.rotate_left(30); b = a; a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, &val) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&val.to_be_bytes());
    }
    out
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 { TABLE[((n >> 6) & 63) as usize] as char } else { '=' });
        out.push(if chunk.len() > 2 { TABLE[(n & 63) as usize] as char } else { '=' });
    }
    out
}

/// A WebSocket client: `/ws` (every message) or `/t/<name>/ws` (that table's messages only).
pub struct WsClient {
    pub stream: Conn,
    pub table: Option<String>,
}

/// Sends the pending ingest notices (see `ServerState::ws_pending`).
pub fn flush_ws_pending(state: &ServerState) {
    let pending = std::mem::take(&mut *state.ws_pending.lock().unwrap());
    for (table, text) in pending {
        broadcast_to(state, Some(&table), &text);
    }
}

/// `table`: a general table's message, for `/ws` clients and that table's subscribers; None: a
/// base-table message, for `/ws` clients only.
fn broadcast_to(state: &ServerState, table: Option<&str>, text: &str) {
    let mut frame = Vec::with_capacity(text.len() + 10);
    frame.push(0x81); // FIN + text frame
    if text.len() < 126 {
        frame.push(text.len() as u8);
    } else if text.len() <= 65535 {
        frame.push(126);
        frame.extend_from_slice(&(text.len() as u16).to_be_bytes());
    } else {
        frame.push(127);
        frame.extend_from_slice(&(text.len() as u64).to_be_bytes());
    }
    frame.extend_from_slice(text.as_bytes());
    let mut clients = state.ws_clients.lock().unwrap();
    clients.retain_mut(|c| match (&c.table, table) {
        (None, _) => c.stream.write_all(&frame).is_ok(),
        (Some(a), Some(b)) if a == b => c.stream.write_all(&frame).is_ok(),
        _ => true,
    });
}

/// Read one header line, refusing lines longer than MAX_HEADER_LINE.
fn read_line_limited(reader: &mut BufReader<Conn>, line: &mut String) -> std::io::Result<usize> {
    let n = reader.by_ref().take(MAX_HEADER_LINE).read_line(line)?;
    if n as u64 == MAX_HEADER_LINE && !line.ends_with('\n') {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "header line too long"));
    }
    Ok(n)
}

fn bearer_token(headers: &HashMap<String, String>) -> Option<&str> {
    let v = headers.get("authorization")?;
    let (scheme, tok) = v.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") {
        Some(tok.trim())
    } else {
        None
    }
}

/// Handles one connection and records the request in `state.metrics` (path, status, time from
/// the first byte read to the response written). WebSocket upgrades are not timed.
fn handle_http(stream: impl Into<Conn>, state: Arc<ServerState>) -> std::io::Result<()> {
    let t0 = Instant::now();
    LAST_STATUS.set(0);
    let mut req: Option<(String, String)> = None;
    let res = handle_http_inner(stream.into(), &state, &mut req);
    if let Some((path, qs)) = req {
        if !is_ws_path(&path) {
            let status = match (LAST_STATUS.get(), &res) {
                (0, Err(_)) => 499, // connection failed before a response was written
                (c, _) => c,
            };
            state.metrics.record(&path, &qs, status, t0.elapsed());
        }
    }
    res
}

fn handle_http_inner(stream: Conn, state: &Arc<ServerState>, req: &mut Option<(String, String)>) -> std::io::Result<()> {
    let state = Arc::clone(state);
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request_line = String::new();
    if read_line_limited(&mut reader, &mut request_line)? == 0 {
        return Ok(());
    }
    let parts: Vec<&str> = request_line.split_whitespace().collect();
    if parts.len() < 2 {
        return Ok(());
    }
    let method = parts[0];
    let target = parts[1];
    let (path, qs) = target.split_once('?').unwrap_or((target, ""));
    *req = Some((path.to_string(), qs.to_string()));
    let params = parse_query_params(qs);

    let mut headers = HashMap::new();
    let mut line = String::new();
    loop {
        line.clear();
        if read_line_limited(&mut reader, &mut line)? == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if headers.len() >= MAX_HEADERS {
            let mut s = stream;
            return http_resp(&mut s, &None, "431 Request Header Fields Too Large", "application/json", &json_error("too many headers"));
        }
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let is_chunked = headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));
    let content_len = headers.get("content-length").and_then(|v| v.parse::<usize>().ok()).unwrap_or(0);
    let most = if path.starts_with("/t/") { MAX_TABLE_BODY } else { 4 * 1024 * 1024 };
    let body = if is_chunked {
        let mut out = Vec::new();
        loop {
            let mut size_line = String::new();
            // (a size line is short: a client sending a long one is cut off)
            let n = (&mut reader).take(1024).read_line(&mut size_line)?;
            if n == 0 || !size_line.ends_with('\n') {
                // the connection ended before the last chunk: nothing of it is run
                let mut s = stream;
                return http_resp(&mut s, &None, "400 Bad Request", "application/json", &json_error("the chunked request body ended before its last chunk"));
            }
            let hex = size_line.split(';').next().unwrap_or("").trim();
            let sz = match usize::from_str_radix(hex, 16) {
                Ok(v) => v,
                Err(_) => {
                    let mut s = stream;
                    return http_resp(&mut s, &None, "400 Bad Request", "application/json", &json_error("bad chunk size"));
                }
            };
            if sz == 0 {
                // Consume optional trailing headers until blank line.
                loop {
                    let mut tr = String::new();
                    if reader.read_line(&mut tr)? == 0 || tr == "\r\n" || tr == "\n" {
                        break;
                    }
                }
                break;
            }
            if out.len().saturating_add(sz) > most {
                let mut s = stream;
                return http_resp(&mut s, &None, "413 Content Too Large", "application/json", &json_error(&format!("chunked request exceeds limit of {most} bytes")));
            }
            let start = out.len();
            out.resize(start + sz, 0);
            reader.read_exact(&mut out[start..])?;
            // each chunk ends with CRLF
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf)?;
            if crlf != *b"\r\n" {
                let mut s = stream;
                return http_resp(&mut s, &None, "400 Bad Request", "application/json", &json_error("a chunk of the request body does not end with CRLF"));
            }
        }
        out
    } else {
        if content_len > most {
            // (never cut: the rows after the limit would be lost without a word)
            let mut s = stream;
            http_resp(&mut s, &None, "413 Content Too Large", "application/json", &json_error(&format!("the request has {content_len} bytes, the limit is {most}: send it in parts")))?;
            // read on a little, so that the client gets to see the answer
            let _ = std::io::copy(&mut reader.take(content_len.min(1 << 30) as u64), &mut std::io::sink());
            return Ok(());
        }
        let mut b = vec![0u8; content_len];
        if content_len > 0 {
            reader.read_exact(&mut b)?;
        }
        b
    };
    let body_str = String::from_utf8_lossy(&body).to_string();
    let mut out_stream = stream;

    // 1. Host check: a page on evil.example that rebinds its DNS to 127.0.0.1 still sends
    //    `Host: evil.example`, so it is refused here.
    if !state.auth.host_allowed(headers.get("host").map(|s| s.as_str())) {
        return http_resp(&mut out_stream, &None, "421 Misdirected Request", "application/json", &json_error("host not allowed"));
    }

    // 2. Origin check: browsers always send Origin on cross-origin requests. Only origins
    //    on the explicit allow-list get CORS headers; others are refused outright.
    //    The page this server serves itself (`/`) is same-origin: its Origin is `http://<Host>`,
    //    and Host was checked above, so a rebinding page cannot pose as it. With
    //    `--allow-remote` there is no Host allow-list, so this shortcut is off there.
    let same_origin = |o: &str| {
        !state.auth.allowed_hosts.is_empty() && headers.get("host").is_some_and(|h| o == format!("http://{h}"))
    };
    let cors: Option<String> = match headers.get("origin") {
        None => None,
        Some(o) if same_origin(o) => None,
        Some(o) if state.auth.origin_allowed(o) => Some(o.clone()),
        Some(_) => {
            return http_resp(&mut out_stream, &None, "403 Forbidden", "application/json", &json_error("origin not allowed"));
        }
    };

    if method == "OPTIONS" {
        return http_resp(&mut out_stream, &cors, "204 No Content", "text/plain", "");
    }

    // ClickHouse HTTP liveness probe (no data, no auth — same role as /health).
    if method == "GET" && path == "/ping" {
        return http_resp(&mut out_stream, &cors, "200 OK", "text/plain; charset=UTF-8", "Ok.\n");
    }

    // The dashboard page holds no data and no token, so it is served without auth; every
    // data request it makes carries the reader token the user types in.
    if method == "GET" && (path == "/" || path == "/dashboard") && !crate::ch_http::is_ch_request(method, path, &params, &headers) {
        return page_resp(&mut out_stream, DASHBOARD_HTML);
    }

    ACCEPT_GZIP.set(headers.get("accept-encoding").is_some_and(|a| a.split(',').any(|e| e.trim().starts_with("gzip"))));

    // 3. Authentication: the role (and user) come only from the token.
    let ch_req = crate::ch_http::is_ch_request(method, path, &params, &headers);
    let ident: Option<(Role, String)> = if is_ws_path(path) {
        params.get("token").and_then(|t| state.auth.identify(t)).map(|(r, u)| (r, u.to_string()))
    } else if ch_req {
        crate::ch_http::extract_token(&headers, &params).and_then(|t| state.auth.identify(&t)).map(|(r, u)| (r, u.to_string()))
    } else {
        bearer_token(&headers).and_then(|t| state.auth.identify(t)).map(|(r, u)| (r, u.to_string()))
    };
    if path != "/health" && ident.is_none() {
        return http_resp(&mut out_stream, &cors, "401 Unauthorized", "application/json", &json_error("missing or invalid token"));
    }
    let (role, user) = ident.unwrap_or((Role::Reader, String::new()));
    if ch_req {
        // a ClickHouse request is a query like /sql's: the same per-user limit
        let Some(_slot) = user_slot(&state.user_inflight, &user) else {
            let r = crate::ch_http::too_many(&format!("user {user} has {} queries running (SPEEDYDB_MAX_QUERIES_PER_USER)", max_user_queries()));
            return http_resp_bytes(&mut out_stream, &cors, r.status, r.content_type, &r.body, &r.extra_headers);
        };
        let r = crate::ch_http::handle_bytes(&state.sql, role, &params, &body);
        return http_resp_bytes(&mut out_stream, &cors, r.status, r.content_type, &r.body, &r.extra_headers);
    }
    // Per-user concurrency: one user cannot take every query slot. Writes are not queries: they
    // are bounded by the WAL's group commit and the tables' tail limit (503 busy).
    let is_query = path == "/sql" || path == "/mcp" || (path.starts_with("/t/") && !path.ends_with("/ingest") && !path.ends_with("/create") && !is_ws_path(path));
    // table reads count as running queries (background merges yield to them); `/sql` counts
    // its own, queries only (not INSERTs)
    let _reading = (is_query && path != "/sql" && path != "/mcp").then(crate::gtable::QueryGuard::new);
    let _slot = if is_query {
        match user_slot(&state.user_inflight, &user) {
            Some(s) => Some(s),
            None => {
                return http_resp(&mut out_stream, &cors, "429 Too Many Requests", "application/json", &json_error(&format!("user {user} has {} queries running (SPEEDYDB_MAX_QUERIES_PER_USER)", max_user_queries())));
            }
        }
    } else {
        None
    };

    // WebSocket upgrade for live crossfilter tile deltas: `/ws` (everything) or `/t/<name>/ws`
    // (that general table's brushes and ingest notices).
    if is_ws_path(path) {
        let table = path.strip_prefix("/t/").and_then(|p| p.strip_suffix("/ws")).map(str::to_string);
        if let Some(t) = &table {
            if state.tables.get(t).is_none() {
                return http_resp(&mut out_stream, &cors, "404 Not Found", "application/json", &json_error(&format!("no table {t}")));
            }
        }
        if let Some(ws_key) = headers.get("sec-websocket-key") {
            if state.ws_clients.lock().unwrap().len() >= MAX_WS_CLIENTS {
                return http_resp(&mut out_stream, &cors, "503 Service Unavailable", "application/json", &json_error("too many websocket clients"));
            }
            // (on Windows each copy of a socket has a timeout of its own: the one read from matters)
            let _ = (reader.get_ref().set_read_timeout(None), out_stream.set_read_timeout(None));
            // A stalled page must not hold up broadcasts to everyone else.
            let _ = out_stream.set_write_timeout(Some(Duration::from_millis(250)));
            let accept_in = format!("{ws_key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
            let accept = base64_encode(&sha1(accept_in.as_bytes()));
            let resp = format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
            );
            out_stream.write_all(resp.as_bytes())?;
            out_stream.flush()?;
            state.ws_clients.lock().unwrap().push(WsClient { stream: out_stream, table });
            return Ok(());
        }
    }

    match (method, path) {
        ("GET", "/health") => {
            let (rows, tail) = state.tables.map.read().unwrap().values().fold((0usize, 0usize), |a, t| (a.0 + t.rows(), a.1 + t.tail_rows()));
            let def = state.default_table.as_deref().map_or("null".to_string(), |d| format!("\"{}\"", json_escape(d)));
            let body = format!(
                "{{\"status\":\"ok\",\"rows\":{rows},\"tail_rows\":{tail},\"tables\":{},\"default_table\":{def},\"durable\":{}}}",
                state.tables.map.read().unwrap().len(),
                state.tables.durable
            );
            http_resp(&mut out_stream, &cors, "200 OK", "application/json", &body)
        }
        ("GET", "/metrics") => {
            let mem = match crate::metrics::process_memory_mb() {
                Some((rss, peak)) => format!("{{\"rss_mb\":{rss},\"peak_rss_mb\":{peak}}}"),
                None => "null".into(),
            };
            let dash = crate::gtable::index::block_cache_stats();
            let rows: usize = state.tables.map.read().unwrap().values().map(|t| t.rows()).sum();
            let repl_json = state.sql.repl.metrics_json();
            let extra = format!(
                "\"rows\":{rows},\"memory\":{mem},\"ws_clients\":{},\"sql_heavy_limit\":{},\"sql_heavy_waited\":{},\"sql_timeouts\":{},\"sql_late_materialized\":{},\"general_tables\":{},\"dash_cache\":{{\"hits\":{},\"misses\":{},\"mb\":{}}},\"replication\":{repl_json},",
                state.ws_clients.lock().unwrap().len(),
                state.sql.heavy_limit,
                state.sql.heavy_waited.load(Ordering::Relaxed),
                state.sql.timeouts.load(Ordering::Relaxed),
                state.sql.late_materialized.load(Ordering::Relaxed),
                state.tables.map.read().unwrap().len(),
                dash.0,
                dash.1,
                dash.2 >> 20
            );
            http_resp(&mut out_stream, &cors, "200 OK", "application/json", &state.metrics.to_json(&extra))
        }
        ("GET", "/viewport") => match default_viewport(&state, &params) {
            Ok(body) => http_resp(&mut out_stream, &cors, "200 OK", "application/json", &body),
            Err(e) => http_resp(&mut out_stream, &cors, "400 Bad Request", "application/json", &json_error(&e)),
        },
        ("GET", "/find") => http_resp(
            &mut out_stream,
            &cors,
            "410 Gone",
            "application/json",
            &json_error("/find returned row positions of the retired .spdb engine; use GET /t/<name>/find?g=<group column>&key=..., or SQL"),
        ),
        ("POST", "/mcp") => {
            let a = crate::mcp::answer(&state.sql, &body_str, Some(&headers));
            http_resp(&mut out_stream, &cors, a.status, "application/json", a.body.as_deref().unwrap_or(""))
        }
        ("GET" | "DELETE", "/mcp") => http_resp_hdr(&mut out_stream, &cors, "405 Method Not Allowed", "application/json", &json_error("POST only"), "Allow: POST\r\n"),
        ("POST", "/sql") => {
            let arrow = headers.get("accept").is_some_and(|a| a.contains("application/vnd.apache.arrow.stream"));
            // `?explain=1`: also how it ran (index answers, physical plan with metrics).
            let explain = params.get("explain").is_some_and(|v| v == "1" || v == "true");
            let res = if explain { state.sql.execute_explain(&body_str, role) } else { state.sql.execute_script(&body_str, role) }.and_then(|o| {
                let rows: usize = o.batches.iter().map(|b| b.num_rows()).sum();
                // Bytes of the rows themselves: batches are often slices of shared buffers, whose
                // whole size get_array_memory_size() would count once per slice.
                let bytes: usize = o.batches.iter().flat_map(|b| b.columns()).map(|c| c.to_data().get_slice_memory_size().unwrap_or(0)).sum();
                if bytes > max_export_bytes() {
                    return Err(SqlError::Failed(format!("result is {} MB; the export limit is {} MB (SPEEDYDB_MAX_EXPORT_MB): add LIMIT or select fewer columns", bytes >> 20, max_export_bytes() >> 20)));
                }
                if !arrow && rows > max_json_rows() {
                    return Err(SqlError::Failed(format!("result has {rows} rows; JSON answers are limited to {} (SPEEDYDB_MAX_JSON_ROWS): add LIMIT, or ask for Arrow (Accept: application/vnd.apache.arrow.stream)", max_json_rows())));
                }
                Ok(o)
            });
            if arrow {
                if let Ok(o) = &res {
                    return arrow_resp(&mut out_stream, &cors, o);
                }
            }
            match res.and_then(|o| crate::sql::to_json(&o).map_err(SqlError::Failed)) {
                Ok(json) => http_resp(&mut out_stream, &cors, "200 OK", "application/json", &json),
                Err(SqlError::Forbidden(e)) => {
                    http_resp(&mut out_stream, &cors, "403 Forbidden", "application/json", &json_error(&e))
                }
                Err(SqlError::Failed(e)) => {
                    http_resp(&mut out_stream, &cors, "400 Bad Request", "application/json", &json_error(&e))
                }
            }
        }
        ("GET", "/repl/status") => {
            if role != Role::Admin {
                return http_resp(&mut out_stream, &cors, "403 Forbidden", "application/json", &json_error("replication needs the admin token"));
            }
            if let Some(s) = state.sql.rows_store() {
                state.sql.repl.record_primary_lsn(s.visible());
            }
            http_resp(&mut out_stream, &cors, "200 OK", "application/json", &state.sql.repl.metrics_json())
        }
        ("GET", "/repl/wal") => {
            if role != Role::Admin {
                return http_resp(&mut out_stream, &cors, "403 Forbidden", "application/json", &json_error("replication needs the admin token"));
            }
            if let Some(e) = params.get("epoch").and_then(|s| s.parse::<u64>().ok())
                && let Err(msg) = state.sql.repl.check_epoch(e)
            {
                return http_resp(&mut out_stream, &cors, "409 Conflict", "application/json", &json_error(&msg));
            }
            // a standby with a later epoch: this server was replaced, and must not take writes again
            if params.get("epoch").and_then(|s| s.parse::<u64>().ok()).is_some_and(|e| e > state.sql.repl.epoch()) {
                state.replaced();
                return http_resp(&mut out_stream, &cors, "409 Conflict", "application/json", &json_error("this server was replaced by a promoted standby: it is read-only now"));
            }
            state.heard();
            let from_lsn = params.get("from_lsn").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
            let Some(store) = state.sql.rows_store() else {
                return http_resp(&mut out_stream, &cors, "404 Not Found", "application/json", &json_error("row store not enabled"));
            };
            // (waits a little for something new: a standby need not ask all the time)
            if params.contains_key("wait") {
                let cols = params.get("cols").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
                let end = std::time::Instant::now() + std::time::Duration::from_millis(400);
                while store.last_logged().unwrap_or(0) <= from_lsn && crate::gtable::txn::changes() == cols && std::time::Instant::now() < end {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            }
            let cols = crate::gtable::txn::changes();
            match crate::repl::encode_wal_since(store, from_lsn).map(|b| [cols.to_le_bytes().to_vec(), b].concat()) {
                Ok(bytes) => {
                    LAST_STATUS.set(200);
                    let head = format!("HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", bytes.len());
                    out_stream.write_all(head.as_bytes())?;
                    out_stream.write_all(&bytes)?;
                    out_stream.flush()
                }
                Err(e) => http_resp(&mut out_stream, &cors, "500 Internal Server Error", "application/json", &json_error(&e)),
            }
        }
        ("GET", "/repl/round" | "/repl/file") => {
            if role != Role::Admin {
                return http_resp(&mut out_stream, &cors, "403 Forbidden", "application/json", &json_error("replication needs the admin token"));
            }
            let number = |k: &str| params.get(k).and_then(|s| s.parse::<u64>().ok());
            if let Some(e) = number("epoch")
                && let Err(msg) = state.sql.repl.check_epoch(e)
            {
                return http_resp(&mut out_stream, &cors, "409 Conflict", "application/json", &json_error(&msg));
            }
            let Some(store) = state.sql.rows_store().filter(|_| !state.sql.repl.is_standby()) else {
                return http_resp(&mut out_stream, &cors, "409 Conflict", "application/json", &json_error("not a main server"));
            };
            state.heard();
            let r = if path == "/repl/round" {
                crate::mirror::round(&state.sql.repl.rounds, &state.tables, store, state.sql.repl.epoch(), number("gs").unwrap_or(0) as usize, params.contains_key("base")).map(String::into_bytes)
            } else {
                let root = state.tables.data_dir.clone().unwrap_or_default();
                crate::mirror::piece(&state.sql.repl.rounds, &root, number("n").unwrap_or(0), params.get("path").map_or("", String::as_str), number("from").unwrap_or(0), number("len").unwrap_or(0))
            };
            match r {
                Ok(bytes) => {
                    LAST_STATUS.set(200);
                    out_stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", bytes.len()).as_bytes())?;
                    out_stream.write_all(&bytes)?;
                    out_stream.flush()
                }
                Err(e) => http_resp(&mut out_stream, &cors, "500 Internal Server Error", "application/json", &json_error(&e)),
            }
        }
        ("POST", "/repl/fence") => {
            if role != Role::Admin {
                return http_resp(&mut out_stream, &cors, "403 Forbidden", "application/json", &json_error("replication needs the admin token"));
            }
            if params.get("epoch").and_then(|s| s.parse::<u64>().ok()).is_none_or(|e| e <= state.sql.repl.epoch()) {
                return http_resp(&mut out_stream, &cors, "409 Conflict", "application/json", &json_error("this server is not older than the one that says so"));
            }
            state.replaced();
            http_resp(&mut out_stream, &cors, "200 OK", "application/json", "{\"ok\":true}")
        }
        ("POST", "/repl/ack") => {
            if role != Role::Admin {
                return http_resp(&mut out_stream, &cors, "403 Forbidden", "application/json", &json_error("replication needs the admin token"));
            }
            if let Some(e) = params.get("epoch").and_then(|s| s.parse::<u64>().ok())
                && let Err(msg) = state.sql.repl.check_epoch(e)
            {
                return http_resp(&mut out_stream, &cors, "409 Conflict", "application/json", &json_error(&msg));
            }
            let lsn = params.get("lsn").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
            state.heard();
            state.sql.repl.ack_columns(params.get("cols").and_then(|s| s.parse().ok()).unwrap_or(0));
            state.sql.repl.ack_standby(lsn, params.get("addr").map(String::as_str));
            http_resp(&mut out_stream, &cors, "200 OK", "application/json", "{\"ok\":true}")
        }
        ("POST", "/backup") => {
            if role != Role::Admin {
                crate::audit::always_log(state.sql.data_dir().as_deref(), role.name(), "http", "denied", &[], "backup needs admin");
                return http_resp(&mut out_stream, &cors, "403 Forbidden", "application/json", &json_error("backup needs the admin token"));
            }
            let Some(to) = params.get("to") else {
                return http_resp(&mut out_stream, &cors, "400 Bad Request", "application/json", &json_error("POST /backup?to=<new directory>"));
            };
            match crate::backup::backup_all(&state.tables, state.sql.rows_store(), std::path::Path::new(to)) {
                Ok(j) => http_resp(&mut out_stream, &cors, "200 OK", "application/json", &j),
                Err(e) => http_resp(&mut out_stream, &cors, "400 Bad Request", "application/json", &json_error(&e)),
            }
        }
        (m, p) if (m, p) == ("POST", "/brush") || (m, p) == ("POST", "/ingest") || p == "/tables" || p.starts_with("/t/") => {
            if m == "POST" && (p.ends_with("/ingest") || p == "/tables") && state.sql.repl.is_standby() {
                return http_resp(&mut out_stream, &cors, "403 Forbidden", "application/json", &json_error("this server is a standby: write to the main server"));
            }
            // The original endpoints are the default table's.
            let path = match (p, &state.default_table) {
                ("/brush" | "/ingest", Some(d)) => format!("/t/{d}{p}"),
                ("/brush" | "/ingest", None) => {
                    return http_resp(&mut out_stream, &cors, "404 Not Found", "application/json", &json_error("no default table (start the server with a .spdb file)"));
                }
                _ => p.to_string(),
            };
            let (r, extra) = table_request(&state, method, &path, &params, &headers, &body, role);
            http_resp_hdr(&mut out_stream, &cors, r.status, r.ctype, &r.body, &extra)
        }
        _ => http_resp(&mut out_stream, &cors, "404 Not Found", "application/json", "{\"error\":\"not found\"}"),
    }
}

fn is_ws_path(path: &str) -> bool {
    path == "/ws" || (path.starts_with("/t/") && path.ends_with("/ws") && path.len() > 6)
}

/// Decrements the live-connection counter when a handler thread ends.
pub struct ConnGuard(pub Arc<AtomicUsize>);
impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Reserve a connection slot, or None when `max` are already in use.
pub fn try_acquire(live: &Arc<AtomicUsize>, max: usize) -> Option<ConnGuard> {
    let prev = live.fetch_add(1, Ordering::SeqCst);
    if prev >= max {
        live.fetch_sub(1, Ordering::SeqCst);
        None
    } else {
        Some(ConnGuard(Arc::clone(live)))
    }
}

pub fn serve_http(addr: &str, state: Arc<ServerState>, tls: Option<Tls>) -> Result<(), String> {
    let listener = TcpListener::bind(addr).map_err(|e| format!("http bind {addr} failed: {e}"))?;
    println!("SpeedyDB HTTP/WS server listening on {}://{addr}", if tls.is_some() { "https" } else { "http" });
    // Coalesced ingest notices to WebSocket clients: at most 20 a second per table, the latest
    // always delivered (16 writers would otherwise send thousands of frames a second).
    {
        let st = Arc::downgrade(&state);
        thread::Builder::new()
            .name("speedydb-ws-notify".into())
            .spawn(move || {
                while let Some(s) = st.upgrade() {
                    flush_ws_pending(&s);
                    drop(s);
                    thread::sleep(Duration::from_millis(50));
                }
            })
            .map_err(|e| format!("spawn ws notifier: {e}"))?;
    }
    let live = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        if let Ok(s) = stream {
            let Some(guard) = try_acquire(&live, MAX_HTTP_CONNECTIONS) else {
                let _ = http_resp(&mut s.into(), &None, "503 Service Unavailable", "application/json", &json_error("too many connections"));
                continue;
            };
            let _ = s.set_read_timeout(Some(READ_TIMEOUT));
            let _ = s.set_write_timeout(Some(READ_TIMEOUT));
            let (st, tls) = (Arc::clone(&state), tls.clone());
            thread::spawn(move || {
                let _g = guard;
                let _ = match Conn::accept(s, tls.as_ref()) {
                    Ok(s) => handle_http(s, st),
                    Err(Some(s)) => match s.try_clone() {
                        Ok(c) => {
                            let r = http_resp(&mut c.into(), &None, "403 Forbidden", "application/json", &json_error("this server takes encrypted connections only: use https://"));
                            crate::net::hang_up(s);
                            r
                        }
                        Err(e) => Err(e),
                    },
                    Err(None) => Ok(()),
                };
            });
        }
    }
    Ok(())
}

/// A `/tables` or `/t/<name>/...` request; a table's brushes go to its WebSocket subscribers
/// (and `/ws`) at once, its ingest notices are coalesced per table and sent within 50 ms.
/// Returns the reply and extra headers (`Retry-After` when the table's tail is full).
pub fn table_request(state: &ServerState, method: &str, path: &str, params: &HashMap<String, String>, headers: &HashMap<String, String>, body: &[u8], role: Role) -> (crate::gtable::http::Resp, String) {
    let r = crate::gtable::http::handle(method, path, params, headers, body, role, &state.tables, &state.sql);
    let retry = r.body.split("retry_after_ms=").nth(1).and_then(|s| s.split(|c: char| !c.is_ascii_digit()).next()).and_then(|s| s.parse::<u64>().ok());
    let extra = retry.map(|ms| format!("Retry-After: {}\r\n", ms.div_ceil(1000))).unwrap_or_default();
    if r.status.starts_with("200") && method == "POST" {
        let name = path.trim_start_matches("/t/");
        if let Some(name) = name.strip_suffix("/brush") {
            broadcast_to(state, Some(name), &r.body);
        } else if let Some(name) = name.strip_suffix("/ingest") {
            if let Some(n) = r.body.strip_prefix("{\"accepted\":").and_then(|x| x.split(',').next()).and_then(|x| x.parse::<usize>().ok()) {
                state.metrics.record_ingest(n);
            }
            let msg = format!("{{\"type\":\"ingest\",\"table\":\"{}\",{}", json_escape(name), r.body.trim_start_matches('{'));
            state.ws_pending.lock().unwrap().insert(name.to_string(), msg);
        }
    }
    (r, extra)
}

/// `GET /viewport?offset=&limit=[&sort=val|ts|<column>][&desc=1]` over the default table, in the
/// original reply: `{"total","offset","sort","sort_backend","rows":[[...]]}`, each row's values
/// in the table's column order. No sort: storage order; sorted pages come from the table's grid
/// (`gtable/grid.rs`) at any offset.
fn default_viewport(state: &ServerState, params: &HashMap<String, String>) -> Result<String, String> {
    let name = state.default_table.as_deref().ok_or("no default table (start the server with a .spdb file)")?;
    let t = state.tables.get(name).ok_or_else(|| format!("no table {name}"))?;
    let offset = params.get("offset").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let limit = params.get("limit").and_then(|s| s.parse::<usize>().ok()).unwrap_or(100).min(10_000);
    let sort = params.get("sort").map(|s| s.as_str()).unwrap_or("");
    let desc = params.get("desc").is_some_and(|s| s == "1" || s == "true");
    // Where each column of the table is among the index columns (time, values, groups).
    let mut at = Vec::new();
    for i in 0..t.schema.fields().len() {
        at.push(if i == t.time_col {
            0
        } else if let Some(j) = t.value_cols.iter().position(|&c| c == i) {
            1 + j
        } else if let Some(j) = t.group_cols.iter().position(|&c| c == i) {
            1 + t.value_cols.len() + j
        } else {
            return Err(format!("/viewport shows tables whose columns are all indexed; use /t/{name}/viewport"));
        });
    }
    let snap = t.snapshot();
    let (total, hits, backend) = match sort {
        "" | "none" => {
            let (total, hits) = crate::gtable::grid::page_storage(&t, &snap, offset, limit)?;
            (total, hits, "none")
        }
        s => {
            let key = if s == "ts" || s == t.spec.time {
                None
            } else if s == "val" {
                Some(0)
            } else {
                Some(t.spec.values.iter().position(|v| v == s).ok_or_else(|| format!("{s:?} is not the time or a value column"))?)
            };
            let (hits, pi) = crate::gtable::grid::page_sorted(&t, &snap, key, desc, offset, limit)?;
            (pi.total, hits, pi.backend)
        }
    };
    let ng = t.group_cols.len();
    let f32_col: Vec<bool> = t.value_cols.iter().map(|&c| matches!(t.schema.field(c).data_type(), datafusion::arrow::datatypes::DataType::Float32)).collect();
    let keys: Vec<Vec<String>> = (0..ng).map(|j| t.keys_json(j, hits.iter().map(|h| h.g[j]))).collect();
    let rows: Vec<String> = hits
        .iter()
        .enumerate()
        .map(|(r, h)| {
            let cells: Vec<String> = at
                .iter()
                .map(|&c| {
                    if c == 0 {
                        h.t.to_string()
                    } else if c <= h.v.len() {
                        let x = h.v[c - 1];
                        // f32 columns print as f32 (the index holds them widened to f64)
                        if x.is_nan() { "null".into() } else if f32_col[c - 1] { (x as f32).to_string() } else { x.to_string() }
                    } else {
                        keys[c - 1 - h.v.len()][r].clone()
                    }
                })
                .collect();
            format!("[{}]", cells.join(","))
        })
        .collect();
    Ok(format!("{{\"total\":{total},\"offset\":{offset},\"sort\":\"{}\",\"sort_backend\":\"{backend}\",\"rows\":[{}]}}", json_escape(sort), rows.join(",")))
}

#[cfg(test)]
mod tests {
    use std::net::TcpStream;
    use super::*;

    const ADMIN: &str = "a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0";
    const READER: &str = "r1r1r1r1r1r1r1r1r1r1r1r1r1r1r1r1";

    /// A general table `data` with the dashboard's columns (`ts,series_id,region_id,val`), its
    /// rows in two parts, and the same rows as a ColumnTable for brute-force answers.
    fn dashboard_table(dir: &std::path::Path) -> (Arc<crate::gtable::GTable>, crate::format::ColumnTable) {
        use datafusion::arrow::array::{Float32Array, UInt32Array};
        let col = crate::format::ColumnTable::generate_bls(20_000, 100);
        let (_, _, spec, schema) = crate::gtable::parse_table_arg(&format!("data={};time=ts;value=val;group=series_id,region_id;schema=ts:u32,series_id:u32,region_id:u32,val:f32", dir.display())).unwrap();
        let schema = schema.unwrap();
        let t = crate::gtable::GTable::open("data", dir, Some(spec), Some(schema.clone()), false).unwrap();
        for (a, b) in [(0, 12_000), (12_000, 20_000)] {
            let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(UInt32Array::from(col.timestamp[a..b].to_vec())),
                    Arc::new(UInt32Array::from(col.series_id[a..b].to_vec())),
                    Arc::new(UInt32Array::from(col.region_id[a..b].to_vec())),
                    Arc::new(Float32Array::from(col.value[a..b].to_vec())),
                ],
            )
            .unwrap();
            t.commit(batch).unwrap();
            t.fold(1).unwrap();
        }
        (t, col)
    }

    #[test]
    fn http_server_rbac_viewport_brush_and_ingest_on_the_default_table() {
        let dir = std::env::temp_dir().join(format!("speedydb-srv-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (data, t) = dashboard_table(&dir.join("data"));
        let tables: Arc<crate::gtable::Tables> = Default::default();
        let state = Arc::new(ServerState {
            sql: {
                let e = SqlEngine::new(Some(256)).unwrap();
                crate::gtable::http::install(&tables, &e, data).unwrap();
                Arc::new(e)
            },
            ws_clients: Mutex::new(Vec::new()),
            ws_pending: Default::default(),
            default_table: Some("data".into()),
            metrics: Default::default(),
            tables,
            user_inflight: Default::default(),
            auth: {
                let mut a = AuthConfig::with_tokens(vec![
                    (ADMIN.into(), Role::Admin),
                    (READER.into(), Role::Reader),
                ])
                .unwrap();
                a.allowed_hosts = vec!["x".into()];
                a.allowed_origins = vec!["http://localhost:5173".into()];
                a
            },
        });

        let req = |raw: &str| -> String {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let st = Arc::clone(&state);
            let srv = thread::spawn(move || {
                let (s, _) = listener.accept().unwrap();
                let _ = handle_http(s, st);
            });
            let mut c = TcpStream::connect(addr).unwrap();
            c.write_all(raw.as_bytes()).unwrap();
            c.flush().unwrap();
            let mut resp = String::new();
            c.read_to_string(&mut resp).unwrap();
            let _ = srv.join();
            resp
        };

        let create = "CREATE TABLE a (x INT);";
        let sql = |tok: &str| format!(
            "POST /sql HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {tok}\r\nContent-Length: {}\r\n\r\n{create}",
            create.len()
        );

        // The old header-asserted role is ignored: no token -> 401.
        let r = req(&format!("POST /sql HTTP/1.1\r\nHost: x\r\nX-SpeedyDB-Role: admin\r\nContent-Length: 23\r\n\r\n{create}"));
        assert!(r.starts_with("HTTP/1.1 401"), "{r}");
        // Wrong token -> 401.
        let r = req(&sql("not-a-real-token-not-a-real-token"));
        assert!(r.starts_with("HTTP/1.1 401"), "{r}");
        // Reader token + DDL -> 403.
        let r = req(&sql(READER));
        assert!(r.starts_with("HTTP/1.1 403"), "{r}");
        // Admin token + DDL -> 200.
        let r = req(&sql(ADMIN));
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");
        // Unknown statement kinds need Admin (default deny); multiple statements are refused.
        assert_eq!(crate::sql::required_role("  drop table a").unwrap(), Role::Admin);
        assert_eq!(crate::sql::required_role("select x from a").unwrap(), Role::Reader);
        assert!(crate::sql::required_role("select 1; drop table a").is_err());
        // The default table is queryable by SQL, answered from its index.
        let q = "SELECT region_id, COUNT(*) FROM data GROUP BY region_id ORDER BY region_id LIMIT 2";
        let r = req(&format!("POST /sql HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\nContent-Length: {}\r\n\r\n{q}", q.len()));
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");

        // Foreign Origin -> 403 and no CORS headers, even with a valid token.
        let r = req(&format!("GET /viewport?offset=0&limit=5 HTTP/1.1\r\nHost: x\r\nOrigin: https://evil.example\r\nAuthorization: Bearer {ADMIN}\r\n\r\n"));
        assert!(r.starts_with("HTTP/1.1 403") && !r.contains("Access-Control-Allow-Origin"), "{r}");
        // Allowed Origin gets its own origin echoed, never `*`.
        let r = req("OPTIONS /sql HTTP/1.1\r\nHost: x\r\nOrigin: http://localhost:5173\r\n\r\n");
        assert!(r.contains("Access-Control-Allow-Origin: http://localhost:5173") && !r.contains("Origin: *"), "{r}");
        // DNS-rebinding style Host -> refused.
        let r = req(&format!("GET /viewport HTTP/1.1\r\nHost: evil.example:8080\r\nAuthorization: Bearer {ADMIN}\r\n\r\n"));
        assert!(r.starts_with("HTTP/1.1 421"), "{r}");
        // /health needs no token; /viewport does.
        assert!(req("GET /health HTTP/1.1\r\nHost: x\r\n\r\n").starts_with("HTTP/1.1 200"));
        assert!(req("GET /viewport HTTP/1.1\r\nHost: x\r\n\r\n").starts_with("HTTP/1.1 401"));

        // Viewport works with a reader token; huge offsets do not overflow.
        let vp = req(&format!("GET /viewport?offset=0&limit=5 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        assert!(vp.contains("\"total\":20000"), "{vp}");
        let vp = req(&format!("GET /viewport?offset=18446744073709551615&limit=5 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        assert!(vp.contains("\"rows\":[]"), "{vp}");
        let vp_s_oob = req(&format!("GET /viewport?offset=18446744073709551615&limit=5&sort=val HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        assert!(vp_s_oob.starts_with("HTTP/1.1 200") && vp_s_oob.contains("\"rows\":[]"), "{vp_s_oob}");
        let vp_desc = req(&format!("GET /viewport?offset=0&limit=5&sort=val&desc=1 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        assert!(vp_desc.starts_with("HTTP/1.1 200") && vp_desc.contains("\"sort_backend\":\"cached\""), "{vp_desc}");
        let row = |i: usize| format!("[{},{},{},{}]", t.timestamp[i], t.series_id[i], t.region_id[i], t.value[i]);
        let vp_asc = req(&format!("GET /viewport?offset=0&limit=3&sort=val HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        let mut by_val: Vec<usize> = (0..t.row_count).collect();
        by_val.sort_by(|&a, &b| t.value[a].total_cmp(&t.value[b]));
        let want: Vec<f32> = by_val[..3].iter().map(|&i| t.value[i]).collect();
        let got = vp_asc.split("\"rows\":[").nth(1).unwrap();
        for v in &want {
            assert!(got.contains(&format!(",{v}]")), "asc: {vp_asc}\nwant values {want:?}");
        }
        let max_val = t.value[*by_val.last().unwrap()];
        let vp_desc = req(&format!("GET /viewport?offset=0&limit=1&sort=val&desc=1 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        assert!(vp_desc.contains(&format!(",{max_val}]]")), "desc: {vp_desc}\nwant max {max_val}");
        // /find is gone (it answered with row positions of the old engine).
        let f = req(&format!("GET /find?q=5&limit=10 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        assert!(f.starts_with("HTTP/1.1 410"), "{f}");

        // Brush: the default table's; cached on the second call; equal to a direct scan.
        let brush = format!("POST /brush HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\nContent-Length: 20\r\n\r\n0,4294967295,0.0,16\n");
        let b1 = req(&brush);
        assert!(b1.contains("\"cached\":false"), "{b1}");
        let b2 = req(&brush);
        assert!(b2.contains("\"cached\":true"), "{b2}");
        let want = (0..t.row_count).filter(|&i| t.value[i] >= 0.0).count();
        assert!(b1.contains(&format!("\"count\":{want},")), "brush count != scan {want}: {b1}");
        let bins_json = b1.split("\"bins\":[").nth(1).unwrap().split(']').next().unwrap();
        let bin_sum: u64 = bins_json.split(',').map(|x| x.parse::<u64>().unwrap()).sum();
        assert_eq!(bin_sum as usize, want, "{b1}");

        // The dashboard page needs no token and carries a locked-down CSP.
        let page = req("GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(page.starts_with("HTTP/1.1 200") && page.contains("text/html") && page.contains("frame-ancestors 'none'"), "{}", &page[..200.min(page.len())]);
        assert!(page.contains("<canvas id=\"gridCanvas\""));
        let own = req(&format!("POST /brush HTTP/1.1\r\nHost: x\r\nOrigin: http://x\r\nAuthorization: Bearer {READER}\r\nContent-Length: 14\r\n\r\n0,50000,0.0,16"));
        assert!(own.starts_with("HTTP/1.1 200") && !own.contains("Access-Control-Allow-Origin"), "{own}");
        let foreign = req(&format!("POST /brush HTTP/1.1\r\nHost: x\r\nOrigin: http://y\r\nAuthorization: Bearer {READER}\r\nContent-Length: 14\r\n\r\n0,50000,0.0,16"));
        assert!(foreign.starts_with("HTTP/1.1 403"), "{foreign}");

        // ---- Ingest into the default table: seen by every read endpoint. ----
        let base_n = t.row_count;
        let (ts0, ts5) = (t.timestamp[0], t.timestamp[5]);
        let body = format!("{ts0},1,2,-1000000000\n{ts5},1,3,1000000000\n");
        let post = |tok: &str| req(&format!("POST /ingest HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {tok}\r\nContent-Length: {}\r\n\r\n{body}", body.len()));
        assert!(post(READER).starts_with("HTTP/1.1 403"), "reader must not ingest");
        let bad = req(&format!("POST /ingest HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {ADMIN}\r\nContent-Length: 6\r\n\r\n1,2,3\n"));
        assert!(bad.starts_with("HTTP/1.1 400"), "{bad}");
        let ok = post(ADMIN);
        assert!(ok.contains("\"accepted\":2") && ok.contains(&format!("\"rows\":{}", base_n + 2)), "{ok}");
        let health = req("GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(health.contains(&format!("\"rows\":{}", base_n + 2)) && health.contains("\"tail_rows\":2"), "{health}");
        // Storage order: the new rows follow the parts.
        let tail = req(&format!("GET /viewport?offset={base_n}&limit=5 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        assert!(tail.contains(&format!("\"rows\":[[{ts0},1,2,-1000000000],[{ts5},1,3,1000000000]]")), "{tail}");
        // Sorted: the extremes are the new rows, at both ends.
        let lo = req(&format!("GET /viewport?offset=0&limit=1&sort=val HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        assert!(lo.contains(&format!("\"rows\":[[{ts0},1,2,-1000000000]]")) && lo.contains(&format!("\"total\":{}", base_n + 2)), "{lo}");
        let hi = req(&format!("GET /viewport?offset=0&limit=1&sort=val&desc=1 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        assert!(hi.contains(&format!("\"rows\":[[{ts5},1,3,1000000000]]")), "{hi}");
        let _ = row;
        let b3 = req(&brush);
        assert!(b3.contains(&format!("\"count\":{},", want + 1)), "{b3}");

        // Metrics: token required; counts the requests above, including errors.
        assert!(req("GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n").starts_with("HTTP/1.1 401"));
        let m = req(&format!("GET /metrics HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {READER}\r\n\r\n"));
        assert!(m.starts_with("HTTP/1.1 200") && m.contains(&format!("\"rows\":{}", base_n + 2)), "{m}");
        assert!(m.contains("\"endpoint\":\"/viewport\",\"count\":"), "{m}");

        // WebSockets: `/t/<name>/ws` gets that table's brushes and (coalesced) ingest notices;
        // `/ws` gets everything. (The /ingest above left a notice pending: sent to nobody.)
        flush_ws_pending(&state);
        let gdir = dir.join("g");
        let (_, _, spec, schema) = crate::gtable::parse_table_arg(&format!("g={};time=ts;value=price;group=sym;schema=ts:ts_ns,sym:str,price:f64", gdir.display())).unwrap();
        let g = crate::gtable::GTable::open("g", &gdir, Some(spec), schema, false).unwrap();
        state.tables.map.write().unwrap().insert("g".into(), g);
        let ws = |path: &str| -> Option<TcpStream> {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let st = Arc::clone(&state);
            let srv = thread::spawn(move || {
                let (s, _) = listener.accept().unwrap();
                let _ = handle_http(s, st);
            });
            let mut c = TcpStream::connect(addr).unwrap();
            c.write_all(format!("GET {path}?token={READER} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").as_bytes()).unwrap();
            let mut head = Vec::new();
            let mut b = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") && c.read(&mut b).unwrap() == 1 {
                head.push(b[0]);
            }
            let _ = srv.join();
            String::from_utf8_lossy(&head).starts_with("HTTP/1.1 101").then_some(c)
        };
        let frame = |c: &mut TcpStream| -> Option<String> {
            c.set_read_timeout(Some(Duration::from_millis(300))).unwrap();
            let mut h = [0u8; 2];
            c.read_exact(&mut h).ok()?;
            let n = match h[1] {
                126 => {
                    let mut x = [0u8; 2];
                    c.read_exact(&mut x).ok()?;
                    u16::from_be_bytes(x) as usize
                }
                127 => {
                    let mut x = [0u8; 8];
                    c.read_exact(&mut x).ok()?;
                    u64::from_be_bytes(x) as usize
                }
                n => n as usize,
            };
            let mut body = vec![0u8; n];
            c.read_exact(&mut body).ok()?;
            Some(String::from_utf8(body).unwrap())
        };
        assert!(ws("/t/nope/ws").is_none(), "unknown table refused");
        let mut wg = ws("/t/g/ws").expect("table subscription");
        let mut wd = ws("/t/data/ws").expect("default table subscription");
        let mut wall = ws("/ws").expect("global subscription");
        let post = |path: &str, tok: &str, body: &str| req(&format!("POST {path} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {tok}\r\nContent-Length: {}\r\n\r\n{body}", body.len()));
        for k in 0..3 {
            let r = post("/t/g/ingest", ADMIN, &format!("{},A,1.5\n{},B,2.5\n", 1000 + k * 10, 1001 + k * 10));
            assert!(r.starts_with("HTTP/1.1 200"), "{r}");
        }
        flush_ws_pending(&state);
        // Three ingests, one notice (the latest: 6 rows in the table).
        let m = frame(&mut wg).expect("ingest notice");
        assert!(m.contains("\"type\":\"ingest\"") && m.contains("\"table\":\"g\""), "{m}");
        assert!(frame(&mut wg).is_none(), "coalesced to one notice");
        assert!(frame(&mut wall).is_some_and(|m| m.contains("\"table\":\"g\"")));
        let r = post("/t/g/brush", READER, ",,,8");
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");
        assert!(frame(&mut wg).is_some_and(|m| m.contains("\"type\":\"brush\"") && m.contains("\"count\":6")));
        assert!(frame(&mut wall).is_some_and(|m| m.contains("\"type\":\"brush\"")));
        // The original /brush is the default table's: to its subscribers and /ws, not g's.
        let r = post("/brush", READER, "0,4294967295,0,8");
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");
        assert!(frame(&mut wall).is_some_and(|m| m.contains("\"type\":\"brush\"")), "default brush reaches /ws");
        assert!(frame(&mut wd).is_some_and(|m| m.contains("\"table\":\"data\"")), "and /t/data/ws");
        assert!(frame(&mut wg).is_none(), "not /t/g/ws");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn connection_cap_refuses_extra_clients() {
        let live = Arc::new(AtomicUsize::new(0));
        let g1 = try_acquire(&live, 2).unwrap();
        let _g2 = try_acquire(&live, 2).unwrap();
        assert!(try_acquire(&live, 2).is_none());
        drop(g1);
        assert!(try_acquire(&live, 2).is_some());
    }
}
