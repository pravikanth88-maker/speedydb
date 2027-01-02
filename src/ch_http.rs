//! ClickHouse HTTP protocol endpoint (docs/PLAN_MIGRATION.md, step 6).
//!
//! Speaks enough of ClickHouse's HTTP interface for `clickhouse_connect` and `curl` clients:
//!   - `GET /ping` -> `Ok.\n`
//!   - `GET/POST /?query=...` (or `POST /` with SQL body, or `GET/POST /ch`)
//!   - Auth: `X-ClickHouse-Key`, HTTP `Basic` password, `?password=`, or `Authorization: Bearer`
//!     — all verified strictly by the server's existing `Auth` token table.
//!   - Output formats: `TabSeparated` (TSV, default), `TabSeparatedWithNames`, `CSV`,
//!     `CSVWithNames`, `JSON`, `JSONCompact`, `JSONEachRow`.
//!   - Inserts: `INSERT INTO t [(cols)] VALUES ...` and `FORMAT JSONEachRow` / `TabSeparated` / `CSV`.
//!   - Standard `X-ClickHouse-Format`, `X-ClickHouse-Timezone`, `X-ClickHouse-Exception-Code` headers.

use std::collections::HashMap;
use std::time::Instant;

use datafusion::arrow::array::{
    Array, BooleanArray, Date32Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

use crate::catalog::Role;
use crate::sql::{SqlEngine, SqlError, SqlOutput, json_escape};

pub struct ChResponse {
    pub status: &'static str,
    pub content_type: &'static str,
    pub body: Vec<u8>,
    pub extra_headers: String,
}

/// True when the request looks like a ClickHouse HTTP API call rather than the dashboard or REST API.
pub fn is_ch_request(method: &str, path: &str, params: &HashMap<String, String>, headers: &HashMap<String, String>) -> bool {
    if path == "/ch" || path == "/ping" {
        return true;
    }
    if path == "/" && (params.contains_key("query") || headers.contains_key("x-clickhouse-key") || headers.contains_key("x-clickhouse-user") || (method == "POST" && !params.is_empty())) {
        return true;
    }
    if path == "/" && method == "POST" {
        return true;
    }
    false
}

/// Decodes `application/x-www-form-urlencoded` query values (`+` -> space, `%XX` -> byte).
fn url_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < b.len() => {
                if let (Some(hi), Some(lo)) = (hex_val(b[i + 1]), hex_val(b[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b[i]);
                    i += 1;
                }
            }
            x => {
                out.push(x);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Extracts a token from ClickHouse-style headers, Basic auth, `?password=`, or Bearer.
pub fn extract_token(headers: &HashMap<String, String>, params: &HashMap<String, String>) -> Option<String> {
    if let Some(k) = headers.get("x-clickhouse-key").filter(|s| !s.is_empty()) {
        return Some(k.clone());
    }
    if let Some(p) = params.get("password").filter(|s| !s.is_empty()) {
        return Some(url_decode(p));
    }
    if let Some(auth) = headers.get("authorization") {
        if let Some(b) = auth.strip_prefix("Bearer ").or_else(|| auth.strip_prefix("bearer ")) {
            return Some(b.trim().to_string());
        }
        if let Some(b64) = auth.strip_prefix("Basic ").or_else(|| auth.strip_prefix("basic ")) {
            if let Ok(raw) = decode_base64(b64.trim()) {
                if let Ok(s) = String::from_utf8(raw) {
                    if let Some((_, pass)) = s.split_once(':') {
                        if !pass.is_empty() {
                            return Some(pass.to_string());
                        }
                    }
                }
            }
        }
    }
    None
}

fn decode_base64(s: &str) -> Result<Vec<u8>, ()> {
    let val = |b: u8| -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let bytes: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    for chunk in bytes.chunks(4) {
        if chunk.len() < 2 {
            return Err(());
        }
        let a = val(chunk[0]).ok_or(())?;
        let b = val(chunk[1]).ok_or(())?;
        out.push((a << 2) | (b >> 4));
        if chunk.len() > 2 && chunk[2] != b'=' {
            let c = val(chunk[2]).ok_or(())?;
            out.push(((b & 0x0f) << 4) | (c >> 2));
            if chunk.len() > 3 && chunk[3] != b'=' {
                let d = val(chunk[3]).ok_or(())?;
                out.push(((c & 0x03) << 6) | d);
            }
        }
    }
    Ok(out)
}

/// Parses a trailing `FORMAT <name>` clause from a SQL statement (case-insensitive).
fn strip_format(sql: &str) -> (&str, Option<String>) {
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    // Look for the last whitespace-delimited pair `<token> <fmt>` where `<token>` is FORMAT.
    let bytes = trimmed.as_bytes();
    let mut end = bytes.len();
    while end > 0 && bytes[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    let fmt_end = end;
    while end > 0 && (bytes[end - 1].is_ascii_alphanumeric() || bytes[end - 1] == b'_') {
        end -= 1;
    }
    let fmt_start = end;
    while end > 0 && bytes[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    let kw_end = end;
    while end > 0 && bytes[end - 1].is_ascii_alphabetic() {
        end -= 1;
    }
    let kw_start = end;
    if fmt_start < fmt_end && kw_start < kw_end && trimmed[kw_start..kw_end].eq_ignore_ascii_case("format") {
        let fmt = trimmed[fmt_start..fmt_end].to_string();
        let rest = trimmed[..kw_start].trim_end();
        return (rest, Some(fmt));
    }
    (trimmed, None)
}

/// Binds ClickHouse `{name:Type}` query placeholders using `param_<name>` URL parameters.
/// Leaves SQL string literals and comments untouched and validates numeric/bool values to
/// prevent SQL injection.
fn bind_ch_params(sql: &str, params: &HashMap<String, String>) -> Result<String, String> {
    if !sql.contains('{') || !params.keys().any(|k| k.starts_with("param_")) {
        return Ok(sql.to_string());
    }
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\'' {
            let s = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'\'' {
                    if i + 1 < b.len() && b[i + 1] == b'\'' { i += 2; } else { i += 1; break; }
                } else { i += 1; }
            }
            out.push_str(&sql[s..i]);
            continue;
        }
        // (a double-quoted name is copied as it is, like text in single quotes)
        if b[i] == b'"' {
            let s = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'"' {
                    if i + 1 < b.len() && b[i + 1] == b'"' { i += 2; } else { i += 1; break; }
                } else { i += 1; }
            }
            out.push_str(&sql[s..i]);
            continue;
        }
        if b[i] == b'-' && i + 1 < b.len() && b[i + 1] == b'-' {
            let s = i;
            while i < b.len() && b[i] != b'\n' { i += 1; }
            out.push_str(&sql[s..i]);
            continue;
        }
        if b[i] == b'{' {
            if let Some(rel_end) = sql[i + 1..].find('}') {
                let inner = &sql[i + 1..i + 1 + rel_end];
                if let Some((raw_name, raw_type)) = inner.split_once(':') {
                    let name = raw_name.trim();
                    let ty = raw_type.trim();
                    if !name.is_empty() && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') {
                        let key = format!("param_{name}");
                        if let Some(raw_val) = params.get(&key) {
                            let val = url_decode(raw_val);
                            out.push_str(&format_param_literal(&val, ty)?);
                            i = i + 1 + rel_end + 1;
                            continue;
                        }
                    }
                }
            }
        }
        crate::sql::ch_funcs::push_char(&mut out, b, &mut i);
    }
    Ok(out)
}

fn unwrap_ch_param_type(mut t: &str) -> &str {
    loop {
        t = t.trim();
        if let Some(r) = t.strip_prefix("Nullable(").and_then(|s| s.strip_suffix(')')) {
            t = r;
        } else if let Some(r) = t.strip_prefix("LowCardinality(").and_then(|s| s.strip_suffix(')')) {
            t = r;
        } else {
            return t;
        }
    }
}

fn format_param_literal(val: &str, ch_ty: &str) -> Result<String, String> {
    if val == "\\N" {
        return Ok("NULL".into());
    }
    let base = unwrap_ch_param_type(ch_ty);
    if let Some(elem) = base.strip_prefix("Array(").and_then(|s| s.strip_suffix(')')) {
        let s = val.trim();
        let inner = s.strip_prefix('[').and_then(|x| x.strip_suffix(']')).ok_or_else(|| format!("bad Array parameter: {val}"))?;
        if inner.trim().is_empty() {
            return Ok("[]".into());
        }
        // Quote- and paren-aware comma split for ClickHouse array params (supports Array(Tuple(...))).
        let mut items = Vec::new();
        let mut cur = String::new();
        let mut in_q = false;
        let mut depth = 0usize;
        let mut chars = inner.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '\'' if in_q => {
                    if chars.peek() == Some(&'\'') {
                        chars.next();
                        cur.push('\'');
                    } else {
                        in_q = false;
                        cur.push(c);
                    }
                }
                '\'' => {
                    in_q = true;
                    cur.push(c);
                }
                '\\' if in_q => {
                    if let Some(n) = chars.next() {
                        cur.push(n);
                    }
                }
                '(' | '[' if !in_q => {
                    depth += 1;
                    cur.push(c);
                }
                ')' | ']' if !in_q => {
                    depth = depth.saturating_sub(1);
                    cur.push(c);
                }
                ',' if !in_q && depth == 0 => {
                    let raw_item = cur.trim();
                    let unq = if raw_item.starts_with('\'') && raw_item.ends_with('\'') && raw_item.len() >= 2 {
                        raw_item[1..raw_item.len() - 1].to_string()
                    } else {
                        raw_item.to_string()
                    };
                    items.push(format_param_literal(&unq, elem)?);
                    cur.clear();
                }
                _ => cur.push(c),
            }
        }
        let raw_item = cur.trim();
        let unq = if raw_item.starts_with('\'') && raw_item.ends_with('\'') && raw_item.len() >= 2 {
            raw_item[1..raw_item.len() - 1].to_string()
        } else {
            raw_item.to_string()
        };
        items.push(format_param_literal(&unq, elem)?);
        return Ok(format!("[{}]", items.join(", ")));
    }
    if let Some(elems_ty) = base.strip_prefix("Tuple(").and_then(|s| s.strip_suffix(')')) {
        let s = val.trim();
        let inner = s.strip_prefix('(').and_then(|x| x.strip_suffix(')')).ok_or_else(|| format!("bad Tuple parameter: {val}"))?;
        let tys: Vec<&str> = split_top_level(elems_ty).into_iter().map(str::trim).collect();
        let raw_vals: Vec<&str> = split_top_level(inner).into_iter().map(str::trim).collect();
        if tys.len() != raw_vals.len() {
            return Err(format!("Tuple arity mismatch: expected {}, got {}", tys.len(), raw_vals.len()));
        }
        let mut out = Vec::with_capacity(tys.len());
        for (rv, ty) in raw_vals.into_iter().zip(tys.into_iter()) {
            let unq = if rv.starts_with('\'') && rv.ends_with('\'') && rv.len() >= 2 {
                rv[1..rv.len() - 1].replace("\\'", "'").replace("''", "'")
            } else {
                rv.to_string()
            };
            out.push(format_param_literal(&unq, ty)?);
        }
        return Ok(format!("({})", out.join(", ")));
    }
    let bl = base.to_ascii_lowercase();
    if bl.starts_with("int") || bl.starts_with("uint") {
        let n = val.trim();
        let _ = n.parse::<i128>().map_err(|_| format!("invalid integer parameter for {base}: {val:?}"))?;
        return Ok(n.to_string());
    }
    if bl.starts_with("float") || bl.starts_with("decimal") {
        let n = val.trim();
        let _ = n.parse::<f64>().map_err(|_| format!("invalid numeric parameter for {base}: {val:?}"))?;
        return Ok(n.to_string());
    }
    if bl == "bool" || bl == "boolean" {
        return match val.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Ok("true".into()),
            "false" | "0" => Ok("false".into()),
            _ => Err(format!("invalid bool parameter: {val:?}")),
        };
    }
    if bl == "date" || bl == "date32" {
        let esc = val.replace('\'', "''");
        return Ok(format!("DATE '{esc}'"));
    }
    if bl.starts_with("datetime") {
        let esc = val.replace('\'', "''");
        return Ok(format!("TIMESTAMP '{esc}'"));
    }
    Ok(format!("'{}'", val.replace('\'', "''")))
}

/// Records real SPB footer row count and on-disk bytes for ClickHouse `system.tables`.
pub fn record_table_stats(name: &str, rows: u64, bytes: u64) {
    static TABLE_STATS: std::sync::OnceLock<std::sync::Mutex<HashMap<String, (u64, u64)>>> = std::sync::OnceLock::new();
    let _ = TABLE_STATS.get_or_init(Default::default).lock().unwrap().insert(name.to_string(), (rows, bytes));
    let _ = TABLE_STATS_REF.set(TABLE_STATS.get().unwrap());
}
static TABLE_STATS_REF: std::sync::OnceLock<&'static std::sync::Mutex<HashMap<String, (u64, u64)>>> = std::sync::OnceLock::new();

fn table_stats_snapshot() -> Vec<(String, u64, u64)> {
    let Some(m) = TABLE_STATS_REF.get() else { return Vec::new() };
    let mut v: Vec<_> = m.lock().unwrap().iter().map(|(k, &(r, b))| (k.clone(), r, b)).collect();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    v
}

/// Minimal zero-dependency decoder for standard LZ4 Frame format (magic `0x184D2204`,
/// used by `clickhouse_connect` HTTP `Content-Encoding: lz4` inserts).
fn decompress_lz4_frame(src: &[u8]) -> Result<Vec<u8>, String> {
    use std::io::Read;
    if src.len() < 7 || src[..4] != [0x04, 0x22, 0x4d, 0x18] {
        return Err("bad LZ4 frame magic".into());
    }
    // clickhouse_connect sends one whole frame per insert block, so a body can be several frames
    // one after another; and blocks inside a frame are linked (each may refer to the ones before)
    // unless the sender said otherwise. The frame decoder handles both.
    let mut out = Vec::new();
    let mut rest = src;
    while !rest.is_empty() {
        let mut cur = std::io::Cursor::new(rest);
        let mut dec = lz4_flex::frame::FrameDecoder::new(&mut cur);
        let room = (MAX_DECOMPRESSED - out.len()) as u64 + 1;
        (&mut dec).take(room).read_to_end(&mut out).map_err(|e| e.to_string())?;
        if out.len() > MAX_DECOMPRESSED {
            return Err("decompressed frame too large".into());
        }
        let used = cur.position() as usize;
        if used == 0 {
            return Err("LZ4 frame decoder made no progress".into());
        }
        rest = &rest[used..];
    }
    Ok(out)
}

/// Decompresses a ZSTD body (one or more frames), refusing more than `MAX_DECOMPRESSED` bytes.
fn decompress_zstd(src: &[u8]) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let dec = zstd::stream::read::Decoder::new(src).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    dec.take(MAX_DECOMPRESSED as u64 + 1).read_to_end(&mut out).map_err(|e| e.to_string())?;
    if out.len() > MAX_DECOMPRESSED {
        return Err("decompressed body too large".into());
    }
    Ok(out)
}

/// The most a compressed request body may expand to.
const MAX_DECOMPRESSED: usize = 64 << 20;

/// Splits `INSERT INTO t [(cols)] FORMAT Native\n<binary>` (used by `clickhouse_connect`
/// when `client.insert(...)` streams the SQL header at the front of the POST body).
fn split_inline_binary_insert(body: &[u8]) -> Option<(String, &[u8])> {
    let prefix_len = body.len().min(4096);
    let head_slice = &body[..prefix_len];
    let nl = head_slice.iter().position(|&b| b == b'\n')?;
    let head_s = std::str::from_utf8(&body[..nl]).ok()?.trim();
    let hl = head_s.to_ascii_lowercase();
    if hl.starts_with("insert ") && (hl.ends_with("format native") || hl.ends_with("format rowbinarywithnamesandtypes")) {
        Some((head_s.to_string(), &body[nl + 1..]))
    } else {
        None
    }
}

/// Handles a single ClickHouse HTTP request with raw binary body bytes (supports binary
/// `INSERT ... FORMAT Native` and `FORMAT RowBinaryWithNamesAndTypes` without UTF-8 loss).
pub fn handle_bytes(
    sql_engine: &SqlEngine,
    role: Role,
    params: &HashMap<String, String>,
    body: &[u8],
) -> ChResponse {
    // Auto-decompress standard LZ4 Frame (`0x184D2204`) or ZSTD (`0xFD2FB528`) HTTP bodies
    // sent by default by `clickhouse_connect` (`write_compression = 'lz4'`).
    let decompressed: Vec<u8>;
    let body = if body.starts_with(&[0x04, 0x22, 0x4d, 0x18]) {
        match decompress_lz4_frame(body) {
            Ok(d) => { decompressed = d; &decompressed[..] }
            Err(e) => return err_resp("400 Bad Request", 27, &format!("LZ4 frame decode error: {e}")),
        }
    } else if body.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        match decompress_zstd(body) {
            Ok(d) => { decompressed = d; &decompressed[..] }
            Err(e) => return err_resp("400 Bad Request", 27, &format!("ZSTD decode error: {e}")),
        }
    } else {
        body
    };
    let (q_opt, payload): (Option<String>, &[u8]) = if let Some(q) = params.get("query").filter(|s| !s.trim().is_empty()) {
        (Some(url_decode(q)), body)
    } else if let Some((head_s, bin_tail)) = split_inline_binary_insert(body) {
        (Some(head_s), bin_tail)
    } else {
        (None, body)
    };
    if let Some(q_dec) = q_opt {
        let q_trim = q_dec.trim();
        let ql = q_trim.to_ascii_lowercase();
        if ql.starts_with("insert ") && (ql.ends_with("format native") || ql.ends_with("format rowbinarywithnamesandtypes")) {
            let t0 = Instant::now();
            if payload.is_empty() {
                return ChResponse {
                    status: "200 OK",
                    content_type: "text/plain; charset=UTF-8",
                    body: Vec::new(),
                    extra_headers: format!("X-ClickHouse-Timezone: UTC\r\nX-ClickHouse-Summary: {{\"written_rows\":\"0\",\"elapsed_ns\":\"{}\"}}\r\n", t0.elapsed().as_nanos()),
                };
            }
            let with_block_info = params.get("client_protocol_version").is_some_and(|v| v.parse::<u64>().is_ok_and(|n| n > 0));
            let decoded = if ql.ends_with("format native") {
                let head = q_trim[..ql.rfind("format native").unwrap()].trim();
                decode_native_insert(head, payload, with_block_info)
            } else {
                let head = q_trim[..ql.rfind("format rowbinarywithnamesandtypes").unwrap()].trim();
                decode_rowbinary_nt_insert(head, payload)
            };
            let (head_out, rows) = match decoded {
                Ok(x) => x,
                Err(e) => return err_resp("400 Bad Request", 27, &e),
            };
            if rows.is_empty() {
                return ChResponse {
                    status: "200 OK",
                    content_type: "text/plain; charset=UTF-8",
                    body: Vec::new(),
                    extra_headers: "X-ClickHouse-Timezone: UTC\r\n".into(),
                };
            }
            let full = format!("{} VALUES {}", rewrite_backticks(&head_out), rows.join(", "));
            return match sql_engine.execute_script(&full, role) {
                Ok(_) => ChResponse {
                    status: "200 OK",
                    content_type: "text/plain; charset=UTF-8",
                    body: Vec::new(),
                    extra_headers: format!("X-ClickHouse-Timezone: UTC\r\nX-ClickHouse-Summary: {{\"written_rows\":\"{}\",\"elapsed_ns\":\"{}\"}}\r\n", rows.len(), t0.elapsed().as_nanos()),
                },
                Err(SqlError::Forbidden(m)) => err_resp("403 Forbidden", 497, &m),
                Err(SqlError::Failed(m)) => err_resp("400 Bad Request", 62, &m),
            };
        }
    }
    let body_s = String::from_utf8_lossy(body);
    handle(sql_engine, role, params, &body_s)
}

/// Handles a single ClickHouse HTTP request.
pub fn handle(
    sql_engine: &SqlEngine,
    role: Role,
    params: &HashMap<String, String>,
    body: &str,
) -> ChResponse {
    let t0 = Instant::now();
    let raw_sql = match params.get("query") {
        Some(q) if !q.trim().is_empty() => {
            let q = url_decode(q);
            if body.trim().is_empty() {
                q
            } else {
                format!("{q} {body}")
            }
        }
        _ => body.to_string(),
    };
    let raw_sql = raw_sql.trim();
    if raw_sql.is_empty() {
        return err_resp("400 Bad Request", 62, "empty query");
    }

    // Check for INSERT ... FORMAT <fmt> <data>
    if let Some(resp) = try_insert_format(sql_engine, role, raw_sql, t0) {
        return resp;
    }

    let raw_sql = match bind_ch_params(raw_sql, params) {
        Ok(s) => s,
        Err(e) => return err_resp("400 Bad Request", 456, &e),
    };

    let (stmt, fmt_opt) = strip_format(&raw_sql);
    let fmt = fmt_opt
        .or_else(|| params.get("default_format").map(|s| url_decode(s)))
        .unwrap_or_else(|| "TabSeparated".into());

    let no_bt = rewrite_backticks(stmt);
    // Handle ClickHouse scalar CTE `WITH <expr> AS <ident> SELECT ...` (e.g., `WITH DATE '2026-12-26' AS l SELECT ...`)
    let no_bt = rewrite_scalar_with(&no_bt);
    // Compatibility shims for clickhouse_connect startup, ClickHouse DDL, and system catalog queries.
    let lower_stmt = no_bt.to_ascii_lowercase();
    let effective_stmt = if lower_stmt.contains("from system.settings") {
        "SELECT 'max_execution_time' AS name, '120' AS value, CAST(0 AS UTINYINT) AS readonly".to_string()
    } else if lower_stmt.starts_with("select") && lower_stmt.contains("version()") && lower_stmt.contains("timezone()") {
        no_bt.replace("version()", "'2.0.0.0'").replace("VERSION()", "'2.0.0.0'")
    } else if let Some(desc_sql) = translate_ch_describe(&no_bt) {
        desc_sql
    } else if let Some(resp) = try_ch_alter_add_column(sql_engine, role, &no_bt) {
        return resp;
    } else if let Some(ddl) = translate_ch_create_table(&no_bt) {
        match ddl {
            Ok(d) => d,
            Err(e) => return err_resp("400 Bad Request", 48, &e),
        }
    } else {
        quote_reserved_end(&rewrite_system_catalog(&no_bt))
    };
    let with_block_info = params.get("client_protocol_version").is_some_and(|v| v.parse::<u64>().is_ok_and(|n| n > 0));

    match sql_engine.execute_script(&effective_stmt, role) {
        Ok(out) => {
            let elapsed = t0.elapsed().as_secs_f64();
            format_output(&out, &fmt, elapsed, with_block_info)
        }
        Err(SqlError::Forbidden(m)) => err_resp("403 Forbidden", 497, &m),
        Err(SqlError::Failed(m)) => err_resp("400 Bad Request", 62, &m),
    }
}

/// Translates ClickHouse `DESCRIBE [TABLE] [db.]tbl` (or `DESC [TABLE] [db.]tbl`) onto
/// `information_schema.columns`, returning ClickHouse's 7 standard metadata columns.
fn translate_ch_describe(sql: &str) -> Option<String> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    let rest = if lower.starts_with("describe table ") {
        trimmed["describe table ".len()..].trim()
    } else if lower.starts_with("desc table ") {
        trimmed["desc table ".len()..].trim()
    } else if lower.starts_with("describe ") {
        trimmed["describe ".len()..].trim()
    } else if lower.starts_with("desc ") {
        trimmed["desc ".len()..].trim()
    } else {
        return None;
    };
    // Strip optional database qualifier (e.g. `mydb.foo` -> `foo`) and quotes.
    let target = rest.split_whitespace().next()?;
    if target.is_empty() {
        return None;
    }
    let tbl = target.rsplit('.').next().unwrap_or(target).trim_matches('"');
    if tbl.is_empty() || !tbl.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') {
        return None;
    }
    let esc = tbl.replace('\'', "''");
    Some(format!(
        "SELECT column_name AS name, \
                CASE WHEN is_nullable = 'YES' AND base NOT LIKE 'Array(%' THEN concat('Nullable(', base, ')') ELSE base END AS type, \
                '' AS default_type, '' AS default_expression, '' AS comment, '' AS codec_expression, '' AS ttl_expression \
         FROM ( \
             SELECT column_name, is_nullable, ordinal_position, \
                 CASE \
                     WHEN lower(data_type) IN ('utf8', 'largeutf8', 'utf8view') THEN 'String' \
                     WHEN lower(data_type) = 'int8' THEN 'Int8' \
                     WHEN lower(data_type) = 'int16' THEN 'Int16' \
                     WHEN lower(data_type) = 'int32' THEN 'Int32' \
                     WHEN lower(data_type) = 'int64' THEN 'Int64' \
                     WHEN lower(data_type) = 'uint8' THEN 'UInt8' \
                     WHEN lower(data_type) = 'uint16' THEN 'UInt16' \
                     WHEN lower(data_type) = 'uint32' THEN 'UInt32' \
                     WHEN lower(data_type) = 'uint64' THEN 'UInt64' \
                     WHEN lower(data_type) = 'float32' THEN 'Float32' \
                     WHEN lower(data_type) = 'float64' THEN 'Float64' \
                     WHEN lower(data_type) = 'boolean' THEN 'Bool' \
                     WHEN lower(data_type) = 'date32' THEN 'Date32' \
                     WHEN lower(data_type) LIKE 'list(%utf8%' THEN 'Array(String)' \
                     WHEN lower(data_type) LIKE 'list(%int64%' THEN 'Array(Int64)' \
                     WHEN lower(data_type) LIKE 'list(%int32%' THEN 'Array(Int32)' \
                     WHEN lower(data_type) LIKE 'list(%float64%' THEN 'Array(Float64)' \
                     WHEN lower(data_type) LIKE 'list(%float32%' THEN 'Array(Float32)' \
                     WHEN lower(data_type) LIKE 'list(%' THEN 'Array(String)' \
                     ELSE data_type \
                 END AS base \
             FROM information_schema.columns \
             WHERE table_schema = 'public' AND lower(table_name) = lower('{esc}') \
         ) AS _d \
         ORDER BY ordinal_position"
    ))
}

/// Handles ClickHouse `ALTER TABLE <tbl> ADD COLUMN IF NOT EXISTS <col> <type> [DEFAULT ...], ...`.
/// Skips columns that already exist on `<tbl>` (including read-only imported SPB tables) and
/// translates ClickHouse types for any missing column.
fn try_ch_alter_add_column(sql_engine: &SqlEngine, role: Role, sql: &str) -> Option<ChResponse> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("alter table ") || !lower.contains("add column if not exists ") {
        return None;
    }
    if role == Role::Reader {
        return Some(err_resp("403 Forbidden", 497, "reader cannot alter tables"));
    }
    let rest = trimmed["alter table ".len()..].trim();
    let tbl_end = rest.find(char::is_whitespace)?;
    let tbl = rest[..tbl_end].trim().trim_matches('"');
    let ops_raw = rest[tbl_end..].trim();

    // Check existing columns via information_schema (fast, works for SPB + GTable).
    let existing: std::collections::HashSet<String> = sql_engine
        .execute_script(
            &format!("SELECT column_name FROM information_schema.columns WHERE table_name = '{}'", tbl.replace('\'', "''")),
            role,
        )
        .ok()
        .map(|out| {
            let opts = FormatOptions::default();
            let mut s = std::collections::HashSet::new();
            for b in &out.batches {
                if b.num_columns() > 0 {
                    if let Ok(fm) = ArrayFormatter::try_new(b.column(0).as_ref(), &opts) {
                        for r in 0..b.num_rows() {
                            s.insert(fm.value(r).to_string().to_ascii_lowercase());
                        }
                    }
                }
            }
            s
        })
        .unwrap_or_default();

    for clause in split_top_level(ops_raw) {
        let c = clause.trim();
        let cl = c.to_ascii_lowercase();
        let Some(after) = cl.strip_prefix("add column if not exists ").map(|_| c["add column if not exists ".len()..].trim()) else {
            continue;
        };
        let (col, col_rest) = if let Some(aq) = after.strip_prefix('"') {
            let end_q = aq.find('"')?;
            (aq[..end_q].to_string(), aq[end_q + 1..].trim())
        } else {
            let sp = after.find(char::is_whitespace)?;
            (after[..sp].to_string(), after[sp..].trim())
        };
        if existing.contains(&col.to_ascii_lowercase()) {
            continue;
        }
        // Strip trailing DEFAULT/COMMENT/CODEC
        let crl = col_rest.to_ascii_lowercase();
        let mut te = col_rest.len();
        let rb = col_rest.as_bytes();
        let (mut d, mut j) = (0usize, 0usize);
        while j < rb.len() {
            match rb[j] {
                b'(' => { d += 1; j += 1; }
                b')' => { d = d.saturating_sub(1); j += 1; }
                b' ' | b'\t' | b'\n' if d == 0 => {
                    let a = crl[j..].trim_start();
                    if a.starts_with("default ") || a.starts_with("comment ") || a.starts_with("codec(") {
                        te = j;
                        break;
                    }
                    j += 1;
                }
                _ => j += 1,
            }
        }
        let ty = unwrap_ch_ddl_type(&col_rest[..te]);
        let stmt = format!("ALTER TABLE {tbl} ADD COLUMN \"{col}\" {ty}");
        if let Err(e) = sql_engine.execute_script(&stmt, role) {
            return Some(match e {
                SqlError::Forbidden(m) => err_resp("403 Forbidden", 497, &m),
                SqlError::Failed(m) => err_resp("400 Bad Request", 62, &m),
            });
        }
    }
    Some(ChResponse {
        status: "200 OK",
        content_type: "text/plain; charset=utf-8",
        body: Vec::new(),
        extra_headers: "X-ClickHouse-Timezone: UTC\r\n".into(),
    })
}

/// Rewrites ClickHouse scalar CTE `WITH <expr> AS <alias> SELECT ...` (e.g. `WITH DATE '2026-12-26' AS l SELECT ...`)
/// by substituting standalone occurrences of `<alias>` with `(<expr>)` in the query body.
fn rewrite_scalar_with(sql: &str) -> String {
    let trimmed = sql.trim_start();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("with ") {
        return sql.to_string();
    }
    let Some(sel_pos) = lower.find("select ") else { return sql.to_string() };
    let head = trimmed[5..sel_pos].trim();
    // Only handle simple scalar alias (no `(` subquery CTE like `WITH x AS (SELECT ...)`).
    if head.contains('(') || head.contains(',') {
        return sql.to_string();
    }
    let head_l = head.to_ascii_lowercase();
    let Some(as_pos) = head_l.rfind(" as ") else { return sql.to_string() };
    let expr = head[..as_pos].trim();
    let alias = head[as_pos + 4..].trim().trim_matches('"');
    if expr.is_empty() || alias.is_empty() || !alias.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') {
        return sql.to_string();
    }
    // Substitute standalone `<alias>` identifiers outside string literals.
    let body = &trimmed[sel_pos..];
    let b = body.as_bytes();
    let mut out = String::with_capacity(body.len() + 64);
    let mut i = 0usize;
    while i < b.len() {
        if b[i] == b'\'' {
            let s = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'\'' {
                    if i + 1 < b.len() && b[i + 1] == b'\'' { i += 2; } else { i += 1; break; }
                } else { i += 1; }
            }
            out.push_str(&body[s..i]);
            continue;
        }
        if (b[i].is_ascii_alphanumeric() || b[i] == b'_') && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_')) {
            let s = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') { i += 1; }
            let w = &body[s..i];
            if w == alias && (i >= b.len() || b[i] != b'(') {
                out.push_str(&format!("({expr})"));
            } else {
                out.push_str(w);
            }
            continue;
        }
        crate::sql::ch_funcs::push_char(&mut out, b, &mut i);
    }
    out
}

/// Converts MySQL/ClickHouse backtick identifiers (`col`) to ANSI double-quoted identifiers ("col")
/// outside single-quoted string literals.
fn rewrite_backticks(sql: &str) -> String {
    if !sql.contains('`') {
        return sql.to_string();
    }
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\'' {
            let s = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'\'' {
                    if i + 1 < b.len() && b[i + 1] == b'\'' { i += 2; } else { i += 1; break; }
                } else { i += 1; }
            }
            out.push_str(&sql[s..i]);
            continue;
        }
        if b[i] == b'`' {
            out.push('"');
            i += 1;
            continue;
        }
        crate::sql::ch_funcs::push_char(&mut out, b, &mut i);
    }
    out
}

/// Quotes ClickHouse's unquoted column name `end` when it appears in a SELECT list (DataFusion
/// treats bare `end` as the CASE terminator keyword).
fn quote_reserved_end(sql: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("end") {
        return sql.to_string();
    }
    let Some(from_pos) = lower.find(" from ") else { return sql.to_string() };
    let head = &sql[..from_pos];
    let head_l = &lower[..from_pos];
    if !head_l.trim_start().starts_with("select") || head_l.contains("case ") || head_l.contains("case(") {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len() + 8);
    let b = head.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\'' || b[i] == b'"' {
            let q = b[i];
            let s = i;
            i += 1;
            while i < b.len() && b[i] != q { i += 1; }
            i = (i + 1).min(b.len());
            out.push_str(&head[s..i]);
            continue;
        }
        if (b[i].is_ascii_alphanumeric() || b[i] == b'_') && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_')) {
            let s = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') { i += 1; }
            let word = &head[s..i];
            if word.eq_ignore_ascii_case("end") {
                out.push_str("\"end\"");
            } else {
                out.push_str(word);
            }
            continue;
        }
        crate::sql::ch_funcs::push_char(&mut out, b, &mut i);
    }
    out.push_str(&sql[from_pos..]);
    out
}

fn unwrap_ch_ddl_type(raw: &str) -> String {
    let mut t = raw.trim().to_string();
    loop {
        if let Some(inner) = t.strip_prefix("LowCardinality(").and_then(|s| s.strip_suffix(')')) {
            t = inner.trim().to_string();
        } else if let Some(inner) = t.strip_prefix("Nullable(").and_then(|s| s.strip_suffix(')')) {
            t = inner.trim().to_string();
        } else {
            break;
        }
    }
    let tl = t.to_ascii_lowercase();
    let base = tl.split('(').next().unwrap_or(&tl).trim();
    match base {
        "string" | "fixedstring" | "uuid" | "enum8" | "enum16" => "VARCHAR".into(),
        "uint8" | "uint16" | "int8" | "int16" => "SMALLINT".into(),
        "uint32" | "int32" => "INT".into(),
        "uint64" | "int64" | "uint128" | "int128" => "BIGINT".into(),
        "float32" => "FLOAT".into(),
        "float64" => "DOUBLE".into(),
        "bool" | "boolean" => "BOOLEAN".into(),
        "date" | "date32" => "DATE".into(),
        "datetime" | "datetime64" => "TIMESTAMP".into(),
        "decimal" => "DOUBLE".into(),
        "array" => {
            if let Some(inner) = t.find('(').and_then(|p| t.strip_suffix(')').map(|s| &s[p + 1..])) {
                format!("{}[]", unwrap_ch_ddl_type(inner))
            } else {
                "VARCHAR[]".into()
            }
        }
        _ => t,
    }
}

/// Splits a comma-separated list respecting parens and single quotes.
fn split_top_level(s: &str) -> Vec<&str> {
    let b = s.as_bytes();
    let (mut out, mut start, mut i, mut depth) = (Vec::new(), 0usize, 0usize, 0usize);
    while i < b.len() {
        match b[i] {
            b'\'' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'\'' {
                        if i + 1 < b.len() && b[i + 1] == b'\'' { i += 2; } else { i += 1; break; }
                    } else { i += 1; }
                }
            }
            b'(' => { depth += 1; i += 1; }
            b')' => { depth = depth.saturating_sub(1); i += 1; }
            b',' if depth == 0 => { out.push(&s[start..i]); i += 1; start = i; }
            _ => i += 1,
        }
    }
    if start < s.len() {
        out.push(&s[start..]);
    }
    out
}

/// Translates ClickHouse `CREATE TABLE [IF NOT EXISTS] tbl (...) ENGINE = ... ORDER BY ...`
/// into a native durable SpeedyDB `CREATE TABLE` (mapping `ReplacingMergeTree(ver) ORDER BY (k)`
/// to `WITH (replace_key = 'k'[, version = 'ver'])`). Returns `None` for non-ClickHouse DDL so
/// standard PostgreSQL `CREATE TABLE` validation in `src/sql/mod.rs` is untouched.
fn translate_ch_create_table(sql: &str) -> Option<Result<String, String>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("create table") {
        return None;
    }
    let is_ch = lower.contains("engine =")
        || lower.contains("engine=")
        || lower.contains("lowcardinality(")
        || lower.contains("replacingmergetree")
        || lower.contains("mergetree")
        || lower.contains("datetime64");
    if !is_ch {
        return None;
    }
    let open = trimmed.find('(')?;
    // Match closing paren for column list.
    let b = trimmed.as_bytes();
    let (mut depth, mut close, mut i) = (0usize, None, open);
    while i < b.len() {
        match b[i] {
            b'\'' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'\'' {
                        if i + 1 < b.len() && b[i + 1] == b'\'' { i += 2; } else { i += 1; break; }
                    } else { i += 1; }
                }
            }
            b'(' => { depth += 1; i += 1; }
            b')' => {
                depth -= 1;
                if depth == 0 { close = Some(i); break; }
                i += 1;
            }
            _ => i += 1,
        }
    }
    let close = close?;
    let header = trimmed[..open].trim();
    let cols_raw = &trimmed[open + 1..close];
    let tail = trimmed[close + 1..].trim();
    let tail_l = tail.to_ascii_lowercase();

    // Parse columns: `<name> <type> [DEFAULT ...]`
    let mut cols = Vec::new();
    for part in split_top_level(cols_raw) {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        // Extract column name (quoted or bare)
        let (col_name, rest) = if let Some(after_q) = p.strip_prefix('"') {
            let end_q = after_q.find('"')?;
            (format!("\"{}\"", &after_q[..end_q]), after_q[end_q + 1..].trim())
        } else {
            let sp = p.find(char::is_whitespace)?;
            (p[..sp].to_string(), p[sp..].trim())
        };
        // Strip trailing DEFAULT / COMMENT / CODEC clauses (respecting parens)
        let rest_l = rest.to_ascii_lowercase();
        let mut type_end = rest.len();
        let rb = rest.as_bytes();
        let (mut d, mut j) = (0usize, 0usize);
        while j < rb.len() {
            match rb[j] {
                b'(' => { d += 1; j += 1; }
                b')' => { d = d.saturating_sub(1); j += 1; }
                b' ' | b'\t' | b'\n' if d == 0 => {
                    let after = rest_l[j..].trim_start();
                    if after.starts_with("default ")
                        || after.starts_with("comment ")
                        || after.starts_with("codec(")
                        || after.starts_with("materialized ")
                        || after.starts_with("alias ")
                    {
                        type_end = j;
                        break;
                    }
                    j += 1;
                }
                _ => j += 1,
            }
        }
        let ty = unwrap_ch_ddl_type(&rest[..type_end]);
        // Quote reserved SQL keywords used as ClickHouse column names (e.g., `check` in dq_results).
        let safe_name = if !col_name.starts_with('"')
            && matches!(col_name.to_ascii_lowercase().as_str(), "check" | "end" | "order" | "group" | "table" | "index" | "key" | "value" | "read" | "repeat")
        {
            format!("\"{col_name}\"")
        } else {
            col_name
        };
        cols.push(format!("{safe_name} {ty}"));
    }
    if cols.is_empty() {
        return None;
    }

    // Parse ENGINE = ReplacingMergeTree[(ver)] + ORDER BY (...)
    let mut opts = Vec::new();
    if let Some(rmt_pos) = tail_l.find("replacingmergetree") {
        let after_rmt = tail[rmt_pos + "replacingmergetree".len()..].trim_start();
        let ver = if let Some(inner) = after_rmt.strip_prefix('(') {
            inner.find(')').map(|k| inner[..k].trim().trim_matches('"').to_string()).filter(|s| !s.is_empty())
        } else {
            None
        };
        if let Some(ord_pos) = tail_l.find("order by") {
            let after_ord = tail[ord_pos + "order by".len()..].trim_start();
            // the key up to its own closing parenthesis (it may hold calls: `toDate(ts)`)
            let key_raw = if let Some(inner) = after_ord.strip_prefix('(') {
                let (mut depth, mut end) = (1usize, inner.len());
                for (k, c) in inner.char_indices() {
                    match c {
                        '(' => depth += 1,
                        ')' => {
                            depth -= 1;
                            if depth == 0 {
                                end = k;
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                &inner[..end]
            } else {
                after_ord.split_whitespace().next().unwrap_or("")
            };
            let keys: Vec<String> = split_top_level(key_raw).into_iter().map(|s| s.trim().trim_matches('"').to_string()).filter(|s| !s.is_empty()).collect();
            // A key made of expressions (`toDate(ts)`) keeps one row per value of the expression:
            // keeping one per column value instead would answer differently, so it is refused.
            if let Some(bad) = keys.iter().find(|k| !k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')) {
                return Some(Err(format!("ReplacingMergeTree with the ORDER BY key element {bad:?} is not supported: only plain columns can be the latest-version key")));
            }
            if !keys.is_empty() {
                opts.push(format!("replace_key = '{}'", keys.join(",")));
                if let Some(v) = ver {
                    if v.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                        opts.push(format!("version = '{v}'"));
                    }
                }
            }
        }
    }

    let mut out = format!("{header} ({})", cols.join(", "));
    if !opts.is_empty() {
        out.push_str(&format!(" WITH ({})", opts.join(", ")));
    }
    Some(Ok(out))
}

/// Maps ClickHouse `system.tables` and `system.columns` references onto DataFusion's
/// `information_schema` tables (outside string literals).
fn rewrite_system_catalog(sql: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("system.tables") && !lower.contains("system.columns") {
        return sql.to_string();
    }
    let stats = table_stats_snapshot();
    let sys_tables_owned = if stats.is_empty() {
        "(SELECT table_name AS name, 'public' AS database, 'SPB' AS engine, CAST(0 AS BIGINT) AS total_rows, CAST(0 AS BIGINT) AS total_bytes FROM information_schema.tables WHERE table_schema = 'public') AS _sys_tables".to_string()
    } else {
        let vals: Vec<String> = stats
            .iter()
            .map(|(n, r, b)| format!("('{}', CAST({r} AS BIGINT), CAST({b} AS BIGINT))", n.replace('\'', "''")))
            .collect();
        format!(
            "(SELECT t.table_name AS name, 'public' AS database, 'SPB' AS engine, COALESCE(_st.sr, CAST(0 AS BIGINT)) AS total_rows, COALESCE(_st.sb, CAST(0 AS BIGINT)) AS total_bytes FROM information_schema.tables AS t LEFT JOIN (VALUES {}) AS _st(sn, sr, sb) ON _st.sn = t.table_name WHERE t.table_schema = 'public') AS _sys_tables",
            vals.join(", ")
        )
    };
    let sys_tables = sys_tables_owned.as_str();
    const SYS_COLUMNS: &str = "(SELECT table_name AS \"table\", column_name AS name, 'public' AS database, data_type AS type FROM information_schema.columns WHERE table_schema = 'public') AS _sys_columns";
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 256);
    let mut i = 0usize;
    while i < b.len() {
        if b[i] == b'\'' {
            let s = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'\'' {
                    if i + 1 < b.len() && b[i + 1] == b'\'' { i += 2; } else { i += 1; break; }
                } else { i += 1; }
            }
            out.push_str(&sql[s..i]);
            continue;
        }
        let rest = &lower[i..];
        let prev_ok = i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_');
        if prev_ok && rest.starts_with("system.tables") && rest.as_bytes().get(13).is_none_or(|c| !(c.is_ascii_alphanumeric() || *c == b'_')) {
            out.push_str(sys_tables);
            i += 13;
            continue;
        }
        if prev_ok && rest.starts_with("system.columns") && rest.as_bytes().get(14).is_none_or(|c| !(c.is_ascii_alphanumeric() || *c == b'_')) {
            out.push_str(SYS_COLUMNS);
            i += 14;
            continue;
        }
        crate::sql::ch_funcs::push_char(&mut out, b, &mut i);
    }
    out
}

fn read_varint(b: &[u8], pos: &mut usize) -> Result<usize, String> {
    let (mut val, mut shift) = (0usize, 0u32);
    loop {
        let byte = *b.get(*pos).ok_or("truncated varint")?;
        *pos += 1;
        val |= ((byte & 0x7f) as usize) << shift;
        if byte & 0x80 == 0 {
            return Ok(val);
        }
        shift += 7;
        if shift >= 63 {
            return Err("varint overflow".into());
        }
    }
}

fn read_rb_str<'a>(b: &'a [u8], pos: &mut usize) -> Result<&'a str, String> {
    let len = read_varint(b, pos)?;
    let end = pos.checked_add(len).ok_or("string length overflow")?;
    let slice = b.get(*pos..end).ok_or("truncated string")?;
    *pos = end;
    std::str::from_utf8(slice).map_err(|_| "invalid UTF-8 in binary insert".into())
}

fn read_ch_scalar_lit(ty: &str, b: &[u8], pos: &mut usize) -> Result<String, String> {
    let mut t = ty.trim();
    while let Some(inner) = t.strip_prefix("LowCardinality(").and_then(|s| s.strip_suffix(')')) {
        t = inner.trim();
    }
    let tl = t.to_ascii_lowercase();
    fn take<'a>(b: &'a [u8], pos: &mut usize, n: usize) -> Result<&'a [u8], String> {
        let end = pos.checked_add(n).ok_or("offset overflow")?;
        let s = b.get(*pos..end).ok_or("truncated binary value")?;
        *pos = end;
        Ok(s)
    }
    Ok(match tl.as_str() {
        "bool" | "boolean" => if take(b, pos, 1)?[0] != 0 { "true".into() } else { "false".into() },
        "int8" => (take(b, pos, 1)?[0] as i8).to_string(),
        "uint8" => take(b, pos, 1)?[0].to_string(),
        "int16" => i16::from_le_bytes(take(b, pos, 2)?.try_into().unwrap()).to_string(),
        "uint16" => u16::from_le_bytes(take(b, pos, 2)?.try_into().unwrap()).to_string(),
        "int32" => i32::from_le_bytes(take(b, pos, 4)?.try_into().unwrap()).to_string(),
        "uint32" => u32::from_le_bytes(take(b, pos, 4)?.try_into().unwrap()).to_string(),
        "int64" => i64::from_le_bytes(take(b, pos, 8)?.try_into().unwrap()).to_string(),
        "uint64" => u64::from_le_bytes(take(b, pos, 8)?.try_into().unwrap()).to_string(),
        "float32" => {
            let v = f32::from_le_bytes(take(b, pos, 4)?.try_into().unwrap());
            if v.is_finite() { v.to_string() } else { "NULL".into() }
        }
        "float64" => {
            let v = f64::from_le_bytes(take(b, pos, 8)?.try_into().unwrap());
            if v.is_finite() { v.to_string() } else { "NULL".into() }
        }
        "date" => {
            let days = u16::from_le_bytes(take(b, pos, 2)?.try_into().unwrap()) as i64;
            format!("CAST(DATE '1970-01-01' + INTERVAL '{days} days' AS DATE)")
        }
        "date32" => {
            let days = i32::from_le_bytes(take(b, pos, 4)?.try_into().unwrap()) as i64;
            format!("CAST(DATE '1970-01-01' + INTERVAL '{days} days' AS DATE)")
        }
        "datetime" => {
            let secs = u32::from_le_bytes(take(b, pos, 4)?.try_into().unwrap()) as i64;
            format!("to_timestamp({secs})")
        }
        s if s.starts_with("datetime64") => {
            let ms = i64::from_le_bytes(take(b, pos, 8)?.try_into().unwrap());
            format!("to_timestamp_millis({ms})")
        }
        s if s.starts_with("nullable(") && s.ends_with(')') => {
            let inner = &t[9..t.len() - 1];
            if take(b, pos, 1)?[0] != 0 { "NULL".into() } else { read_ch_scalar_lit(inner, b, pos)? }
        }
        _ => {
            let s = read_rb_str(b, pos)?;
            format!("'{}'", s.replace('\'', "''"))
        }
    })
}

fn decode_native_insert(head: &str, b: &[u8], with_block_info: bool) -> Result<(String, Vec<String>), String> {
    let mut pos = 0usize;
    let mut col_names: Vec<String> = Vec::new();
    let mut row_vals: Vec<Vec<String>> = Vec::new();
    while pos < b.len() {
        if with_block_info {
            // Skip ClickHouse BlockInfo fields until field_num == 0
            loop {
                let fid = read_varint(b, &mut pos)?;
                match fid {
                    0 => break,
                    1 => { pos = pos.checked_add(1).ok_or("bad blockinfo")?; }
                    2 => { pos = pos.checked_add(4).ok_or("bad blockinfo")?; }
                    _ => return Err(format!("unknown Native BlockInfo field {fid}")),
                }
            }
        }
        let ncols = read_varint(b, &mut pos)?;
        let nrows = read_varint(b, &mut pos)?;
        if ncols == 0 || nrows == 0 {
            continue;
        }
        let base_row = row_vals.len();
        row_vals.resize_with(base_row + nrows, || Vec::with_capacity(ncols));
        let mut names = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let name = read_rb_str(b, &mut pos)?.to_string();
            let raw_ty = read_rb_str(b, &mut pos)?.to_string();
            names.push(format!("\"{}\"", name.replace('"', "\"\"")));
            let mut ty = raw_ty.trim();
            while let Some(inner) = ty.strip_prefix("LowCardinality(").and_then(|s| s.strip_suffix(')')) {
                ty = inner.trim();
            }
            if let Some(elem_ty) = ty.strip_prefix("Array(").and_then(|s| s.strip_suffix(')')) {
                let mut prev = 0u64;
                let mut lens = Vec::with_capacity(nrows);
                for _ in 0..nrows {
                    let end = pos.checked_add(8).ok_or("bad array offset")?;
                    let off = u64::from_le_bytes(b.get(pos..end).ok_or("truncated array offset")?.try_into().unwrap());
                    pos = end;
                    lens.push(off.saturating_sub(prev) as usize);
                    prev = off;
                }
                for (r, n) in lens.into_iter().enumerate() {
                    let mut items = Vec::with_capacity(n);
                    for _ in 0..n {
                        items.push(read_ch_scalar_lit(elem_ty, b, &mut pos)?);
                    }
                    row_vals[base_row + r].push(format!("[{}]", items.join(", ")));
                }
            } else if let Some(inner_ty) = ty.strip_prefix("Nullable(").and_then(|s| s.strip_suffix(')')) {
                let end = pos.checked_add(nrows).ok_or("bad nullmap")?;
                let nulls = b.get(pos..end).ok_or("truncated nullmap")?;
                pos = end;
                for r in 0..nrows {
                    let lit = read_ch_scalar_lit(inner_ty, b, &mut pos)?;
                    row_vals[base_row + r].push(if nulls[r] != 0 { "NULL".into() } else { lit });
                }
            } else {
                for r in 0..nrows {
                    let lit = read_ch_scalar_lit(ty, b, &mut pos)?;
                    row_vals[base_row + r].push(lit);
                }
            }
        }
        if col_names.is_empty() {
            col_names = names;
        }
    }
    let head_out = if extract_insert_cols(head).is_none() && !col_names.is_empty() {
        format!("{head} ({})", col_names.join(", "))
    } else {
        head.to_string()
    };
    let rows = row_vals.into_iter().map(|vs| format!("({})", vs.join(", "))).collect();
    Ok((head_out, rows))
}

fn decode_rowbinary_nt_insert(head: &str, b: &[u8]) -> Result<(String, Vec<String>), String> {
    let mut pos = 0usize;
    let ncols = read_varint(b, &mut pos)?;
    let mut names = Vec::with_capacity(ncols);
    let mut types = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        names.push(format!("\"{}\"", read_rb_str(b, &mut pos)?.replace('"', "\"\"")));
    }
    for _ in 0..ncols {
        types.push(read_rb_str(b, &mut pos)?.to_string());
    }
    let mut rows = Vec::new();
    while pos < b.len() {
        let mut vals = Vec::with_capacity(ncols);
        for ty in &types {
            vals.push(read_ch_scalar_lit(ty, b, &mut pos)?);
        }
        rows.push(format!("({})", vals.join(", ")));
    }
    let head_out = if extract_insert_cols(head).is_none() && !names.is_empty() {
        format!("{head} ({})", names.join(", "))
    } else {
        head.to_string()
    };
    Ok((head_out, rows))
}

fn try_insert_format(sql_engine: &SqlEngine, role: Role, raw: &str, t0: Instant) -> Option<ChResponse> {
    let lower = raw.to_ascii_lowercase();
    if !lower.starts_with("insert ") {
        return None;
    }
    let pos = lower.find(" format ")?;
    let head = raw[..pos].trim();
    let after = raw[pos + " format ".len()..].trim_start();
    let split = after.find(|c: char| c.is_ascii_whitespace())?;
    let fmt = after[..split].to_ascii_lowercase();
    let payload = after[split..].trim_start_matches([' ', '\t', '\r', '\n']);
    if payload.is_empty() {
        return Some(ChResponse {
            status: "200 OK",
            content_type: "text/plain; charset=UTF-8",
            body: Vec::new(),
            extra_headers: format!("X-ClickHouse-Timezone: UTC\r\nX-ClickHouse-Summary: {{\"read_rows\":\"0\",\"written_rows\":\"0\",\"elapsed_ns\":\"{}\"}}\r\n", t0.elapsed().as_nanos()),
        });
    }

    let (head_out, rows_sql): (String, Result<Vec<String>, String>) = match fmt.as_str() {
        "jsoneachrow" => {
            let cols = extract_insert_cols(head);
            match parse_json_each_row(payload, cols.as_deref()) {
                Ok((inferred_cols, rows)) => {
                    let h = if cols.is_none() && !inferred_cols.is_empty() {
                        format!("{head} ({})", inferred_cols.join(", "))
                    } else {
                        head.to_string()
                    };
                    (h, Ok(rows))
                }
                Err(e) => (head.to_string(), Err(e)),
            }
        }
        "tabseparated" | "tsv" => (head.to_string(), parse_tsv(payload)),
        "csv" => (head.to_string(), parse_csv(payload)),
        _ => return Some(err_resp("400 Bad Request", 73, &format!("unsupported INSERT FORMAT '{fmt}' (use JSONEachRow, TabSeparated, or CSV)"))),
    };
    let rows = match rows_sql {
        Ok(r) => r,
        Err(e) => return Some(err_resp("400 Bad Request", 27, &e)),
    };
    if rows.is_empty() {
        return Some(ChResponse {
            status: "200 OK",
            content_type: "text/plain; charset=UTF-8",
            body: Vec::new(),
            extra_headers: "X-ClickHouse-Timezone: UTC\r\n".into(),
        });
    }
    let full = format!("{head_out} VALUES {}", rows.join(", "));
    match sql_engine.execute_script(&full, role) {
        Ok(_) => Some(ChResponse {
            status: "200 OK",
            content_type: "text/plain; charset=UTF-8",
            body: Vec::new(),
            extra_headers: format!("X-ClickHouse-Timezone: UTC\r\nX-ClickHouse-Summary: {{\"written_rows\":\"{}\",\"elapsed_ns\":\"{}\"}}\r\n", rows.len(), t0.elapsed().as_nanos()),
        }),
        Err(SqlError::Forbidden(m)) => Some(err_resp("403 Forbidden", 497, &m)),
        Err(SqlError::Failed(m)) => Some(err_resp("400 Bad Request", 62, &m)),
    }
}

fn sql_lit_json(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "NULL".into(),
        serde_json::Value::Bool(b) => if *b { "true" } else { "false" }.into(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => format!("'{}'", s.replace('\'', "''")),
        other => format!("'{}'", other.to_string().replace('\'', "''")),
    }
}

fn extract_insert_cols(head: &str) -> Option<Vec<String>> {
    let open = head.find('(')?;
    let close = head.rfind(')')?;
    if close <= open {
        return None;
    }
    let cols: Vec<String> = head[open + 1..close]
        .split(',')
        .map(|s| s.trim().trim_matches(|c| c == '"' || c == '`').to_string())
        .filter(|s| !s.is_empty())
        .collect();
    (!cols.is_empty()).then_some(cols)
}

fn parse_json_each_row(payload: &str, cols: Option<&[String]>) -> Result<(Vec<String>, Vec<String>), String> {
    let mut inferred: Vec<String> = cols.map(|c| c.to_vec()).unwrap_or_default();
    let mut out = Vec::new();
    for (idx, line) in payload.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let v: serde_json::Value = serde_json::from_str(line).map_err(|e| format!("JSONEachRow line {}: {e}", idx + 1))?;
        let obj = v.as_object().ok_or_else(|| format!("JSONEachRow line {}: expected object", idx + 1))?;
        if inferred.is_empty() {
            inferred = obj.keys().cloned().collect();
        }
        let vals: Vec<String> = inferred
            .iter()
            .map(|k| obj.get(k).map_or_else(|| "NULL".into(), sql_lit_json))
            .collect();
        out.push(format!("({})", vals.join(", ")));
    }
    Ok((inferred, out))
}

fn unescape_tsv(s: &str) -> Option<String> {
    if s == "\\N" {
        return None;
    }
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('t') => out.push('\t'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('\\') => out.push('\\'),
                Some(x) => out.push(x),
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    Some(out)
}

fn sql_lit_text(s: Option<String>) -> String {
    match s {
        None => "NULL".into(),
        Some(v) => format!("'{}'", v.replace('\'', "''")),
    }
}

fn parse_tsv(payload: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    for line in payload.lines() {
        if line.is_empty() {
            continue;
        }
        let vals: Vec<String> = line.split('\t').map(|f| sql_lit_text(unescape_tsv(f))).collect();
        out.push(format!("({})", vals.join(", ")));
    }
    Ok(out)
}

fn parse_csv(payload: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let b = payload.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if matches!(b[i], b'\r' | b'\n') {
            i += 1;
            continue;
        }
        let mut fields = Vec::new();
        loop {
            if i < b.len() && b[i] == b'"' {
                i += 1;
                let mut val = String::new();
                let mut closed = false;
                while i < b.len() {
                    if b[i] == b'"' {
                        if i + 1 < b.len() && b[i + 1] == b'"' {
                            val.push('"');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = payload[i..].chars().next().unwrap();
                        val.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return Err("unterminated quoted CSV field".into());
                }
                fields.push(format!("'{}'", val.replace('\'', "''")));
            } else {
                let start = i;
                while i < b.len() && !matches!(b[i], b',' | b'\r' | b'\n') {
                    i += 1;
                }
                let f = &payload[start..i];
                if f == "\\N" {
                    fields.push("NULL".into());
                } else {
                    fields.push(format!("'{}'", f.replace('\'', "''")));
                }
            }
            if i < b.len() && b[i] == b',' {
                i += 1;
            } else {
                if i < b.len() && b[i] == b'\r' {
                    i += 1;
                }
                if i < b.len() && b[i] == b'\n' {
                    i += 1;
                }
                break;
            }
        }
        if !fields.is_empty() {
            out.push(format!("({})", fields.join(", ")));
        }
    }
    Ok(out)
}

/// The answer when a user already runs as many queries as allowed (ClickHouse's code 202).
pub fn too_many(msg: &str) -> ChResponse {
    err_resp("429 Too Many Requests", 202, msg)
}

fn err_resp(status: &'static str, code: u32, msg: &str) -> ChResponse {
    ChResponse {
        status,
        content_type: "text/plain; charset=UTF-8",
        body: format!("Code: {code}. DB::Exception: {msg}\n").into_bytes(),
        extra_headers: format!("X-ClickHouse-Exception-Code: {code}\r\nX-ClickHouse-Timezone: UTC\r\n"),
    }
}

fn put_varint(out: &mut Vec<u8>, mut v: usize) {
    loop {
        let mut b = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        out.push(b);
        if v == 0 {
            break;
        }
    }
}

fn put_rb_str(out: &mut Vec<u8>, s: &str) {
    put_varint(out, s.len());
    out.extend_from_slice(s.as_bytes());
}

fn write_row_binary(out: &SqlOutput, with_header: bool) -> Vec<u8> {
    let opts = FormatOptions::default();
    let mut buf = Vec::with_capacity(256);
    if with_header {
        put_varint(&mut buf, out.schema.fields().len());
        for f in out.schema.fields() {
            put_rb_str(&mut buf, f.name());
        }
        for f in out.schema.fields() {
            let t = ch_type(f.data_type());
            let t = if f.is_nullable() { format!("Nullable({t})") } else { t };
            put_rb_str(&mut buf, &t);
        }
    }
    for b in &out.batches {
        let fmts: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).ok()).collect();
        for r in 0..b.num_rows() {
            for (ci, f) in out.schema.fields().iter().enumerate() {
                let col = b.column(ci);
                if f.is_nullable() {
                    if col.is_null(r) {
                        buf.push(1);
                        continue;
                    }
                    buf.push(0);
                }
                match col.data_type() {
                    DataType::Boolean => buf.push(col.as_any().downcast_ref::<BooleanArray>().unwrap().value(r) as u8),
                    DataType::Int8 => buf.extend_from_slice(&col.as_any().downcast_ref::<Int8Array>().unwrap().value(r).to_le_bytes()),
                    DataType::Int16 => buf.extend_from_slice(&col.as_any().downcast_ref::<Int16Array>().unwrap().value(r).to_le_bytes()),
                    DataType::Int32 => buf.extend_from_slice(&col.as_any().downcast_ref::<Int32Array>().unwrap().value(r).to_le_bytes()),
                    DataType::Int64 => buf.extend_from_slice(&col.as_any().downcast_ref::<Int64Array>().unwrap().value(r).to_le_bytes()),
                    DataType::UInt8 => buf.extend_from_slice(&col.as_any().downcast_ref::<UInt8Array>().unwrap().value(r).to_le_bytes()),
                    DataType::UInt16 => buf.extend_from_slice(&col.as_any().downcast_ref::<UInt16Array>().unwrap().value(r).to_le_bytes()),
                    DataType::UInt32 => buf.extend_from_slice(&col.as_any().downcast_ref::<UInt32Array>().unwrap().value(r).to_le_bytes()),
                    DataType::UInt64 => buf.extend_from_slice(&col.as_any().downcast_ref::<UInt64Array>().unwrap().value(r).to_le_bytes()),
                    DataType::Float32 => buf.extend_from_slice(&col.as_any().downcast_ref::<Float32Array>().unwrap().value(r).to_le_bytes()),
                    DataType::Float64 => buf.extend_from_slice(&col.as_any().downcast_ref::<Float64Array>().unwrap().value(r).to_le_bytes()),
                    DataType::Date32 => buf.extend_from_slice(&col.as_any().downcast_ref::<Date32Array>().unwrap().value(r).to_le_bytes()),
                    DataType::Timestamp(u, _) => {
                        let ms: i64 = match u {
                            TimeUnit::Second => col.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(r) * 1000,
                            TimeUnit::Millisecond => col.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(r),
                            TimeUnit::Microsecond => col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(r) / 1000,
                            TimeUnit::Nanosecond => col.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(r) / 1_000_000,
                        };
                        buf.extend_from_slice(&ms.to_le_bytes());
                    }
                    _ => {
                        let s = fmts[ci].as_ref().map(|fm| fm.value(r).to_string()).unwrap_or_default();
                        put_rb_str(&mut buf, &s);
                    }
                }
            }
        }
    }
    buf
}

fn ch_type(dt: &DataType) -> String {
    match dt {
        DataType::Boolean => "Bool".into(),
        DataType::Int8 => "Int8".into(),
        DataType::Int16 => "Int16".into(),
        DataType::Int32 => "Int32".into(),
        DataType::Int64 => "Int64".into(),
        DataType::UInt8 => "UInt8".into(),
        DataType::UInt16 => "UInt16".into(),
        DataType::UInt32 => "UInt32".into(),
        DataType::UInt64 => "UInt64".into(),
        DataType::Float32 => "Float32".into(),
        DataType::Float64 => "Float64".into(),
        DataType::Date32 | DataType::Date64 => "Date32".into(),
        DataType::Timestamp(_, _) => "DateTime64(3, 'UTC')".into(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "String".into(),
        DataType::Decimal128(p, s) | DataType::Decimal64(p, s) | DataType::Decimal32(p, s) => format!("Decimal({p}, {s})"),
        DataType::List(f) | DataType::LargeList(f) => format!("Array({})", ch_type(f.data_type())),
        other => other.to_string(),
    }
}

fn is_numeric(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
            | DataType::Float32 | DataType::Float64
    )
}

fn fmt_cell_json(col: &dyn Array, row: usize, fmt: &ArrayFormatter) -> String {
    if col.is_null(row) {
        return "null".into();
    }
    match col.data_type() {
        DataType::Boolean => {
            let s = fmt.value(row).to_string();
            if s == "true" { "true".into() } else { "false".into() }
        }
        dt if is_numeric(dt) => {
            let s = fmt.value(row).to_string();
            if s == "NaN" || s == "inf" || s == "-inf" {
                "null".into()
            } else {
                s
            }
        }
        _ => format!("\"{}\"", json_escape(&fmt.value(row).to_string())),
    }
}

fn escape_tsv(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(c),
        }
    }
    out
}

fn escape_csv(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

fn write_native_values(buf: &mut Vec<u8>, col: &dyn Array, opts: &FormatOptions) {
    let fm = ArrayFormatter::try_new(col, opts).ok();
    for r in 0..col.len() {
        let is_null = col.is_null(r);
        match col.data_type() {
            DataType::Boolean => buf.push(if is_null { 0 } else { col.as_any().downcast_ref::<BooleanArray>().unwrap().value(r) as u8 }),
            DataType::Int8 => buf.extend_from_slice(&(if is_null { 0i8 } else { col.as_any().downcast_ref::<Int8Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::Int16 => buf.extend_from_slice(&(if is_null { 0i16 } else { col.as_any().downcast_ref::<Int16Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::Int32 => buf.extend_from_slice(&(if is_null { 0i32 } else { col.as_any().downcast_ref::<Int32Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::Int64 => buf.extend_from_slice(&(if is_null { 0i64 } else { col.as_any().downcast_ref::<Int64Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::UInt8 => buf.extend_from_slice(&(if is_null { 0u8 } else { col.as_any().downcast_ref::<UInt8Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::UInt16 => buf.extend_from_slice(&(if is_null { 0u16 } else { col.as_any().downcast_ref::<UInt16Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::UInt32 => buf.extend_from_slice(&(if is_null { 0u32 } else { col.as_any().downcast_ref::<UInt32Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::UInt64 => buf.extend_from_slice(&(if is_null { 0u64 } else { col.as_any().downcast_ref::<UInt64Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::Float32 => buf.extend_from_slice(&(if is_null { 0f32 } else { col.as_any().downcast_ref::<Float32Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::Float64 => buf.extend_from_slice(&(if is_null { 0f64 } else { col.as_any().downcast_ref::<Float64Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::Date32 => buf.extend_from_slice(&(if is_null { 0i32 } else { col.as_any().downcast_ref::<Date32Array>().unwrap().value(r) }).to_le_bytes()),
            DataType::Timestamp(u, _) => {
                let ms: i64 = if is_null { 0 } else {
                    match u {
                        TimeUnit::Second => col.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(r) * 1000,
                        TimeUnit::Millisecond => col.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(r),
                        TimeUnit::Microsecond => col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(r) / 1000,
                        TimeUnit::Nanosecond => col.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(r) / 1_000_000,
                    }
                };
                buf.extend_from_slice(&ms.to_le_bytes());
            }
            _ => {
                if is_null {
                    buf.push(0);
                } else {
                    let s = fm.as_ref().map(|x| x.value(r).to_string()).unwrap_or_default();
                    put_rb_str(buf, &s);
                }
            }
        }
    }
}

fn write_native(out: &SqlOutput, with_block_info: bool) -> Vec<u8> {
    let opts = FormatOptions::default();
    let total_rows = out.row_count();
    let ncols = out.schema.fields().len();
    let mut buf = Vec::with_capacity(256);
    if total_rows == 0 {
        return buf;
    }
    if with_block_info {
        // ClickHouse BlockInfo: field 1 is_overflows=0 (u8), field 2 bucket_num=-1 (i32), field 0 end
        buf.extend_from_slice(&[1, 0, 2, 0xff, 0xff, 0xff, 0xff, 0]);
    }
    put_varint(&mut buf, ncols);
    put_varint(&mut buf, total_rows);
    for (ci, f) in out.schema.fields().iter().enumerate() {
        put_rb_str(&mut buf, f.name());
        let is_list = matches!(f.data_type(), DataType::List(_) | DataType::LargeList(_));
        let t = ch_type(f.data_type());
        // ClickHouse Native never wraps Array(...) in Nullable(...).
        let t = if f.is_nullable() && !is_list { format!("Nullable({t})") } else { t };
        put_rb_str(&mut buf, &t);
        if is_list {
            // ClickHouse Native Array encoding: u64 cumulative offsets for all rows, then flat elements.
            let mut cum = 0u64;
            let mut elems: Vec<datafusion::arrow::array::ArrayRef> = Vec::new();
            for b in &out.batches {
                let col = b.column(ci);
                if let Some(la) = col.as_any().downcast_ref::<datafusion::arrow::array::ListArray>() {
                    for r in 0..la.len() {
                        if la.is_null(r) {
                            buf.extend_from_slice(&cum.to_le_bytes());
                        } else {
                            let val = la.value(r);
                            cum += val.len() as u64;
                            buf.extend_from_slice(&cum.to_le_bytes());
                            elems.push(val);
                        }
                    }
                } else if let Some(la) = col.as_any().downcast_ref::<datafusion::arrow::array::LargeListArray>() {
                    for r in 0..la.len() {
                        if la.is_null(r) {
                            buf.extend_from_slice(&cum.to_le_bytes());
                        } else {
                            let val = la.value(r);
                            cum += val.len() as u64;
                            buf.extend_from_slice(&cum.to_le_bytes());
                            elems.push(val);
                        }
                    }
                }
            }
            for e in &elems {
                write_native_values(&mut buf, e.as_ref(), &opts);
            }
            continue;
        }
        if f.is_nullable() {
            for b in &out.batches {
                let col = b.column(ci);
                for r in 0..b.num_rows() {
                    buf.push(if col.is_null(r) { 1 } else { 0 });
                }
            }
        }
        for b in &out.batches {
            write_native_values(&mut buf, b.column(ci).as_ref(), &opts);
        }
    }
    buf
}

fn format_output(out: &SqlOutput, fmt: &str, elapsed_s: f64, with_block_info: bool) -> ChResponse {
    let opts = FormatOptions::default();
    let fl = fmt.to_ascii_lowercase();
    let total_rows = out.row_count();
    let extra = format!(
        "X-ClickHouse-Format: {fmt}\r\nX-ClickHouse-Timezone: UTC\r\nX-ClickHouse-Summary: {{\"read_rows\":\"{total_rows}\",\"result_rows\":\"{total_rows}\",\"elapsed_ns\":\"{}\"}}\r\n",
        (elapsed_s * 1e9) as u64
    );

    let (content_type, body): (&'static str, Vec<u8>) = match fl.as_str() {
        "native" => ("application/octet-stream", write_native(out, with_block_info)),
        "rowbinary" => ("application/octet-stream", write_row_binary(out, false)),
        "rowbinarywithnamesandtypes" => ("application/octet-stream", write_row_binary(out, true)),
        "json" | "jsoncompact" => {
            let compact = fl == "jsoncompact";
            let mut s = String::from("{\"meta\":[");
            for (i, f) in out.schema.fields().iter().enumerate() {
                if i > 0 { s.push(','); }
                let t = ch_type(f.data_type());
                let t = if f.is_nullable() { format!("Nullable({t})") } else { t };
                s.push_str(&format!("{{\"name\":\"{}\",\"type\":\"{}\"}}", json_escape(f.name()), json_escape(&t)));
            }
            s.push_str("],\"data\":[");
            let mut first_row = true;
            for b in &out.batches {
                let fmts: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).ok()).collect();
                for r in 0..b.num_rows() {
                    if !first_row { s.push(','); }
                    first_row = false;
                    s.push(if compact { '[' } else { '{' });
                    for (ci, f) in out.schema.fields().iter().enumerate() {
                        if ci > 0 { s.push(','); }
                        if !compact {
                            s.push_str(&format!("\"{}\":", json_escape(f.name())));
                        }
                        match &fmts[ci] {
                            Some(fm) => s.push_str(&fmt_cell_json(b.column(ci).as_ref(), r, fm)),
                            None => s.push_str("null"),
                        }
                    }
                    s.push(if compact { ']' } else { '}' });
                }
            }
            s.push_str(&format!("],\"rows\":{total_rows},\"statistics\":{{\"elapsed\":{elapsed_s:.6},\"rows_read\":{total_rows},\"bytes_read\":0}}}}\n"));
            ("application/json; charset=UTF-8", s.into_bytes())
        }
        "jsoneachrow" => {
            let mut s = String::new();
            for b in &out.batches {
                let fmts: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).ok()).collect();
                for r in 0..b.num_rows() {
                    s.push('{');
                    for (ci, f) in out.schema.fields().iter().enumerate() {
                        if ci > 0 { s.push(','); }
                        s.push_str(&format!("\"{}\":", json_escape(f.name())));
                        match &fmts[ci] {
                            Some(fm) => s.push_str(&fmt_cell_json(b.column(ci).as_ref(), r, fm)),
                            None => s.push_str("null"),
                        }
                    }
                    s.push_str("}\n");
                }
            }
            ("application/x-ndjson; charset=UTF-8", s.into_bytes())
        }
        "tabseparated" | "tsv" | "tabseparatedwithnames" | "tsvwithnames" => {
            let mut s = String::new();
            if fl.ends_with("withnames") {
                for (i, f) in out.schema.fields().iter().enumerate() {
                    if i > 0 { s.push('\t'); }
                    s.push_str(&escape_tsv(f.name()));
                }
                s.push('\n');
            }
            for b in &out.batches {
                let fmts: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).ok()).collect();
                for r in 0..b.num_rows() {
                    for ci in 0..b.num_columns() {
                        if ci > 0 { s.push('\t'); }
                        if b.column(ci).is_null(r) {
                            s.push_str("\\N");
                        } else if let Some(fm) = &fmts[ci] {
                            s.push_str(&escape_tsv(&fm.value(r).to_string()));
                        }
                    }
                    s.push('\n');
                }
            }
            ("text/tab-separated-values; charset=UTF-8", s.into_bytes())
        }
        "csv" | "csvwithnames" => {
            let mut s = String::new();
            if fl.ends_with("withnames") {
                for (i, f) in out.schema.fields().iter().enumerate() {
                    if i > 0 { s.push(','); }
                    s.push_str(&escape_csv(f.name()));
                }
                s.push('\n');
            }
            for b in &out.batches {
                let fmts: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).ok()).collect();
                for r in 0..b.num_rows() {
                    for ci in 0..b.num_columns() {
                        if ci > 0 { s.push(','); }
                        if b.column(ci).is_null(r) {
                            s.push_str("\\N");
                        } else if let Some(fm) = &fmts[ci] {
                            s.push_str(&escape_csv(&fm.value(r).to_string()));
                        }
                    }
                    s.push('\n');
                }
            }
            ("text/csv; charset=UTF-8", s.into_bytes())
        }
        _ => return err_resp("400 Bad Request", 73, &format!("unsupported output FORMAT '{fmt}'")),
    };

    ChResponse { status: "200 OK", content_type, body, extra_headers: extra }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lz4_bodies_of_several_linked_frames_are_read_whole() {
        use std::io::Write;
        let frame = |data: &[u8]| {
            let info = lz4_flex::frame::FrameInfo::new().block_size(lz4_flex::frame::BlockSize::Max64KB).block_mode(lz4_flex::frame::BlockMode::Linked);
            let mut enc = lz4_flex::frame::FrameEncoder::with_frame_info(info, Vec::new());
            enc.write_all(data).unwrap();
            enc.finish().unwrap()
        };
        // repeating text, so later blocks refer back to earlier ones
        let a: Vec<u8> = (0..300_000u32).map(|i| b"abcdefgh"[(i % 7) as usize]).collect();
        let b: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        let mut body = frame(&a);
        body.extend(frame(&b));
        let got = decompress_lz4_frame(&body).unwrap();
        assert_eq!(got.len(), a.len() + b.len());
        assert_eq!(&got[..a.len()], &a[..]);
        assert_eq!(&got[a.len()..], &b[..]);
    }

    #[test]
    fn compressed_bodies_are_capped() {
        let zeros = vec![0u8; MAX_DECOMPRESSED + 10];
        let z = zstd::encode_all(&zeros[..], 3).unwrap();
        assert!(z.len() < 1 << 20);
        assert!(decompress_zstd(&z).unwrap_err().contains("too large"));
        let ok = zstd::encode_all(&b"hello"[..], 3).unwrap();
        assert_eq!(decompress_zstd(&ok).unwrap(), b"hello");
    }

    #[test]
    fn params_keep_text_that_is_not_ascii() {
        let mut p = HashMap::new();
        p.insert("param_id".to_string(), "7".to_string());
        let out = bind_ch_params("SELECT \"Größe\", '{id:UInt32}' FROM t WHERE id = {id:UInt32} -- größe", &p).unwrap();
        assert_eq!(out, "SELECT \"Größe\", '{id:UInt32}' FROM t WHERE id = 7 -- größe");
        let out = bind_ch_params("SELECT \"{id:UInt32}\" FROM t WHERE x = {id:UInt32}", &p).unwrap();
        assert_eq!(out, "SELECT \"{id:UInt32}\" FROM t WHERE x = 7");
        assert_eq!(rewrite_backticks("SELECT `Größe` FROM t"), "SELECT \"Größe\" FROM t");
    }

    #[test]
    fn replacing_keys_made_of_expressions_are_refused() {
        let sql = "CREATE TABLE p (symbol String, ts DateTime, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (symbol, toDate(ts))";
        assert!(translate_ch_create_table(sql).unwrap().unwrap_err().contains("toDate(ts)"));
        let sql = "CREATE TABLE p (symbol String, ts DateTime, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (symbol, ts)";
        assert!(translate_ch_create_table(sql).unwrap().unwrap().contains("replace_key = 'symbol,ts'"));
    }

    #[test]
    fn strip_format_and_auth() {
        assert_eq!(strip_format("SELECT 1 FORMAT JSONCompact;"), ("SELECT 1", Some("JSONCompact".into())));
        assert_eq!(strip_format("SELECT 1, 2"), ("SELECT 1, 2", None));
        let mut h = HashMap::new();
        h.insert("x-clickhouse-key".into(), "secret-tok".into());
        assert_eq!(extract_token(&h, &HashMap::new()).as_deref(), Some("secret-tok"));
        let mut h2 = HashMap::new();
        // "default:pw123" in base64 = ZGVmYXVsdDpwdzEyMw==
        h2.insert("authorization".into(), "Basic ZGVmYXVsdDpwdzEyMw==".into());
        assert_eq!(extract_token(&h2, &HashMap::new()).as_deref(), Some("pw123"));
    }

    #[test]
    fn formats_round_trip_and_insert_jsoneachrow() {
        let e = SqlEngine::new(Some(128)).unwrap();
        let r = handle(&e, Role::Admin, &HashMap::new(), "SELECT 1 AS a, 'hi' AS b FORMAT JSONCompact");
        assert_eq!(r.status, "200 OK");
        let v: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
        assert_eq!(v["rows"], 1);
        assert_eq!(v["data"][0][0], 1);
        assert_eq!(v["data"][0][1], "hi");

        let r2 = handle(&e, Role::Admin, &HashMap::new(), "SELECT 1 AS a, 'hi' AS b FORMAT TabSeparatedWithNames");
        assert_eq!(r2.body, b"a\tb\n1\thi\n");

        // RowBinaryWithNamesAndTypes: 2 cols, names "a","b", types, then row (1i64 LE, "hi")
        let r3 = handle(&e, Role::Admin, &HashMap::new(), "SELECT CAST(42 AS BIGINT) AS a, 'hi' AS b FORMAT RowBinaryWithNamesAndTypes");
        assert_eq!(r3.status, "200 OK");
        assert_eq!(r3.content_type, "application/octet-stream");
        let b = &r3.body;
        assert_eq!(b[0], 2); // 2 columns
        assert_eq!(&b[1..3], &[1, b'a']);
        assert_eq!(&b[3..5], &[1, b'b']);

        // param_<name> binding + SQL injection refusal
        let mut p = HashMap::new();
        p.insert("param_n".into(), "7".into());
        p.insert("param_s".into(), "o'brien".into());
        let bound = bind_ch_params("SELECT {n:Int64}, {s:String}, '{n:Int64}'", &p).unwrap();
        assert_eq!(bound, "SELECT 7, 'o''brien', '{n:Int64}'");
        let mut bad = HashMap::new();
        bad.insert("param_n".into(), "1; DROP TABLE t".into());
        assert!(bind_ch_params("SELECT {n:Int64}", &bad).is_err());
    }

    #[test]
    fn translates_clickhouse_ddl_and_backticks() {
        let sql = "CREATE TABLE IF NOT EXISTS auth_sessions (`token_hash` String, `username` String, `expires_at` DateTime, `revoked` UInt8 DEFAULT 0, `updated_at` DateTime64(3)) ENGINE = ReplacingMergeTree(updated_at) ORDER BY token_hash TTL expires_at + INTERVAL 1 DAY";
        let got = translate_ch_create_table(&rewrite_backticks(sql)).unwrap().unwrap();
        assert_eq!(
            got,
            "CREATE TABLE IF NOT EXISTS auth_sessions (\"token_hash\" VARCHAR, \"username\" VARCHAR, \"expires_at\" TIMESTAMP, \"revoked\" SMALLINT, \"updated_at\" TIMESTAMP) WITH (replace_key = 'token_hash', version = 'updated_at')"
        );
        let q = "SELECT dataset, series_id, start, end, points FROM eia_series WHERE dataset = 'PET'";
        assert_eq!(
            quote_reserved_end(q),
            "SELECT dataset, series_id, start, \"end\", points FROM eia_series WHERE dataset = 'PET'"
        );
        // Non-ClickHouse CREATE TABLE stays untouched for strict PG validation
        assert!(translate_ch_create_table("CREATE TABLE foo (id INT, x INT DEFAULT 0)").is_none());
    }

    #[test]
    fn binary_native_insert_and_system_table_stats() {
        record_table_stats("demo_tbl", 12345, 67890);
        let rewritten = rewrite_system_catalog("SELECT name, total_rows, total_bytes FROM system.tables");
        assert!(rewritten.contains("demo_tbl") && rewritten.contains("12345") && rewritten.contains("67890"));

        // Encode 2 rows of (id: Int64, label: String, tags: Array(String)) in ClickHouse Native format
        let mut bin = Vec::new();
        put_varint(&mut bin, 3); // ncols
        put_varint(&mut bin, 2); // nrows
        put_rb_str(&mut bin, "id");
        put_rb_str(&mut bin, "Int64");
        bin.extend_from_slice(&10i64.to_le_bytes());
        bin.extend_from_slice(&20i64.to_le_bytes());
        put_rb_str(&mut bin, "label");
        put_rb_str(&mut bin, "String");
        put_rb_str(&mut bin, "alpha");
        put_rb_str(&mut bin, "beta");
        put_rb_str(&mut bin, "tags");
        put_rb_str(&mut bin, "Array(String)");
        bin.extend_from_slice(&1u64.to_le_bytes()); // row 0: 1 elem
        bin.extend_from_slice(&3u64.to_le_bytes()); // row 1: 2 elems
        put_rb_str(&mut bin, "x");
        put_rb_str(&mut bin, "y");
        put_rb_str(&mut bin, "z");
        let (head, rows) = decode_native_insert("INSERT INTO t", &bin, false).unwrap();
        assert_eq!(head, "INSERT INTO t (\"id\", \"label\", \"tags\")");
        assert_eq!(rows, vec!["(10, 'alpha', ['x'])", "(20, 'beta', ['y', 'z'])"]);
        // Also verify inline body header format used by clickhouse_connect client.insert()
        let mut framed = b"INSERT INTO t (id, label, tags) FORMAT Native\n".to_vec();
        framed.extend_from_slice(&bin);
        let (hdr, tail) = split_inline_binary_insert(&framed).unwrap();
        assert_eq!(hdr, "INSERT INTO t (id, label, tags) FORMAT Native");
        assert_eq!(tail, bin.as_slice());

        // Real LZ4-framed INSERT captured from clickhouse_connect 1.9.0 default client.insert()
        let lz4_req: &[u8] = b"\x04\"M\x18H@\x80\x00\x00\x00\x00\x00\x00\x00\xa7x\x00\x00\x00\xf21INSERT INTO `t` (`id`, `label`, `v`) FORMAT Native\n\x03\x02\x02id\x05Int64\x01\x00\x01\x00\x12\x02\x07\x00!\x00\x057\x00\xf2\r\x06String\x05alpha\x04beta\x01v\x07Float64)\x00\xa0\xf8?\x00\x00\x00\x00\x00\x00\x06@\x00\x00\x00\x00";
        let dec = decompress_lz4_frame(lz4_req).unwrap();
        let (lh, lt) = split_inline_binary_insert(&dec).unwrap();
        assert_eq!(rewrite_backticks(&lh), "INSERT INTO \"t\" (\"id\", \"label\", \"v\") FORMAT Native");
        let lhead = rewrite_backticks(&lh[..lh.rfind("FORMAT Native").unwrap()].trim());
        let (ho, rs) = decode_native_insert(&lhead, lt, false).unwrap();
        assert_eq!(ho, "INSERT INTO \"t\" (\"id\", \"label\", \"v\")");
        assert_eq!(rs, vec!["(1, 'alpha', 1.5)", "(2, 'beta', 2.75)"]);
    }

    #[test]
    fn describe_table_and_array_tuple_param() {
        let q = translate_ch_describe(&rewrite_backticks("DESCRIBE TABLE `mydb`.`my_tbl`")).unwrap();
        assert!(q.contains("lower(table_name) = lower('my_tbl')"));
        assert!(q.contains("AS codec_expression"));
        assert!(q.contains("Array(String)"));
        assert!(q.contains("Nullable("));
        let mut p = HashMap::new();
        p.insert("param_p".into(), "[('MYS_export_cpo', 'fob'), ('IDN_export_cpo', 'netback')]".into());
        let bound = bind_ch_params("SELECT * FROM t WHERE (route, metric) IN {p:Array(Tuple(String, String))}", &p).unwrap();
        assert_eq!(bound, "SELECT * FROM t WHERE (route, metric) IN [('MYS_export_cpo', 'fob'), ('IDN_export_cpo', 'netback')]");
    }
}
