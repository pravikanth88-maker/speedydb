//! Model Context Protocol: AI assistants list the tables and ask questions in SQL.
//!
//! Tools only, and reading only: every statement runs with the reader's role, whoever asks.
//! Two ways in: `speedydb mcp` over standard input and output (its own tables, or `--url` for a
//! running server), and `POST /mcp` of `speedydb serve`. Speaks 2026-07-28 (no handshake, every
//! request carries its version) and the earlier versions with `initialize`.

use crate::catalog::Role;
use crate::sql::{SqlEngine, SqlError, SqlOutput, json_escape, text_rows};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};

const MODERN: &str = "2026-07-28";
const EARLIER: [&str; 4] = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
const VERSION_KEY: &str = "io.modelcontextprotocol/protocolVersion";
/// Rows an answer has unless asked, at most, and most bytes: an assistant reads all of it.
const ROWS: usize = 100;
const MOST_ROWS: usize = 5000;
const MOST_BYTES: usize = 200_000;
const MOST_TABLES: usize = 200;

const INSTRUCTIONS: &str = "SpeedyDB is an analytics database. Call list_tables, then describe_table for the tables you need, then query with PostgreSQL-style SQL. Only reading is possible. Answers are cut to max_rows: aggregate, filter and use LIMIT rather than fetching raw rows.";

/// An answer: the HTTP status and the message (none for a notification).
pub struct Answer {
    pub status: &'static str,
    pub body: Option<String>,
}

fn fault(id: &Value, status: &'static str, code: i32, message: &str, data: Option<Value>) -> Answer {
    let mut e = json!({"code": code, "message": message});
    if let Some(d) = data {
        e["data"] = d;
    }
    Answer { status, body: Some(json!({"jsonrpc": "2.0", "id": id, "error": e}).to_string()) }
}

fn tools() -> Value {
    let reads = json!({"readOnlyHint": true, "destructiveHint": false, "idempotentHint": true, "openWorldHint": false});
    json!([
        {
            "name": "list_tables",
            "title": "List tables",
            "description": "The database's tables with their number of rows.",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false},
            "annotations": reads
        },
        {
            "name": "describe_table",
            "title": "Describe a table",
            "description": "A table's columns with their types, and its first three rows as a sample.",
            "inputSchema": {"type": "object", "properties": {"table": {"type": "string", "description": "The table's name, as list_tables gives it"}}, "required": ["table"], "additionalProperties": false},
            "annotations": reads
        },
        {
            "name": "query",
            "title": "Run a query",
            "description": "Runs one SQL query (SELECT, WITH, EXPLAIN) and returns its rows as JSON. PostgreSQL-style SQL: joins, window functions, CTEs, date_trunc, date_bin. The data cannot be changed.",
            "inputSchema": {"type": "object", "properties": {
                "sql": {"type": "string", "description": "One SQL statement"},
                "max_rows": {"type": "integer", "minimum": 1, "maximum": MOST_ROWS, "description": format!("Most rows to return, {ROWS} if not given")}
            }, "required": ["sql"], "additionalProperties": false},
            "annotations": reads
        }
    ])
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn ask(db: &SqlEngine, sql: &str) -> Result<SqlOutput, String> {
    db.execute_from("mcp", sql, Role::Reader).map_err(|e| match e {
        SqlError::Forbidden(_) => "only reading is possible here: SELECT, WITH or EXPLAIN".into(),
        SqlError::Failed(m) => m,
    })
}

/// Columns, types and rows as JSON. Numbers keep all their digits; `most` rows, and whole rows
/// up to `MOST_BYTES`.
fn as_json(out: &SqlOutput, most: usize) -> Result<String, String> {
    let fields = out.schema.fields();
    let list = |f: &dyn Fn(usize) -> String| (0..fields.len()).map(|i| format!("\"{}\"", json_escape(&f(i)))).collect::<Vec<_>>().join(",");
    let mut s = format!("{{\"columns\":[{}],\"types\":[{}],\"rows\":[", list(&|i| fields[i].name().clone()), list(&|i| fields[i].data_type().to_string()));
    let (mut n, mut cut) = (0, false);
    'all: for b in &out.batches {
        // (only the rows that go out are written as text)
        let part = SqlOutput { schema: out.schema.clone(), batches: vec![b.slice(0, b.num_rows().min(most - n + 1))], fast_path_aggregates: 0, tag: String::new(), explain: None };
        for row in text_rows(&part)? {
            let cells: Vec<String> = row
                .iter()
                .zip(fields)
                .map(|(v, f)| match v {
                    None => "null".into(),
                    Some(v) if v == "true" || v == "false" => if *f.data_type() == datafusion::arrow::datatypes::DataType::Boolean { v.clone() } else { format!("\"{v}\"") },
                    Some(v) if f.data_type().is_numeric() && serde_json::from_str::<serde_json::Number>(v).is_ok() => v.clone(),
                    Some(v) => format!("\"{}\"", json_escape(v)),
                })
                .collect();
            let row = format!("[{}]", cells.join(","));
            if n == most || s.len() + row.len() > MOST_BYTES {
                cut = true;
                break 'all;
            }
            if n > 0 {
                s.push(',');
            }
            s.push_str(&row);
            n += 1;
        }
    }
    s.push_str(&format!("],\"row_count\":{n},\"more_rows\":{cut}}}"));
    Ok(s)
}

fn call(db: &SqlEngine, name: &str, args: &Map<String, Value>) -> Result<String, String> {
    let text = |k: &str| args.get(k).and_then(Value::as_str).filter(|s| !s.trim().is_empty()).ok_or(format!("`{k}` is missing: a text"));
    match name {
        "query" => {
            let sql = text("sql")?.trim().trim_end_matches(';');
            let most = match args.get("max_rows") {
                None | Some(Value::Null) => ROWS,
                Some(v) => v.as_u64().filter(|n| (1..=MOST_ROWS as u64).contains(n)).ok_or(format!("`max_rows` is a whole number from 1 to {MOST_ROWS}"))? as usize,
            };
            let cut = crate::pgwire::at_most(sql, most + 1);
            as_json(&ask(db, cut.as_deref().unwrap_or(sql))?, most)
        }
        "list_tables" => {
            let names = text_rows(&ask(db, "SELECT table_name FROM information_schema.tables WHERE table_schema <> 'information_schema' ORDER BY table_name")?)?;
            let mut all = Vec::new();
            for n in names.iter().filter_map(|r| r[0].as_deref()).take(MOST_TABLES) {
                // (a table dropped meanwhile: no number)
                let rows = ask(db, &format!("SELECT COUNT(*) FROM {}", quoted(n))).and_then(|o| text_rows(&o)).ok().and_then(|r| r[0][0].clone());
                all.push(format!("{{\"table\":\"{}\",\"rows\":{}}}", json_escape(n), rows.unwrap_or("null".into())));
            }
            Ok(format!("{{\"tables\":[{}],\"more_tables\":{}}}", all.join(","), names.len() > MOST_TABLES))
        }
        "describe_table" => {
            let t = text("table")?;
            let cols = text_rows(&ask(db, &format!("SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema <> 'information_schema' AND table_name = '{}' ORDER BY ordinal_position", t.replace('\'', "''")))?)?;
            if cols.is_empty() {
                return Err(format!("there is no table {t}: list_tables gives the names"));
            }
            let cols: Vec<String> = cols
                .iter()
                .map(|c| {
                    let c: Vec<&str> = c.iter().map(|x| x.as_deref().unwrap_or("")).collect();
                    format!("{{\"name\":\"{}\",\"type\":\"{}\",\"nullable\":{}}}", json_escape(c[0]), json_escape(c[1]), c[2] == "YES")
                })
                .collect();
            let sample = as_json(&ask(db, &format!("SELECT * FROM {} LIMIT 3", quoted(t)))?, 3)?;
            Ok(format!("{{\"table\":\"{}\",\"columns\":[{}],\"sample\":{sample}}}", json_escape(t), cols.join(",")))
        }
        _ => unreachable!("checked by the caller"),
    }
}

/// Answers one message. `headers`: an HTTP request's, by small letters.
pub fn answer(db: &SqlEngine, message: &str, headers: Option<&HashMap<String, String>>) -> Answer {
    const BAD: &str = "400 Bad Request";
    const OK: &str = "200 OK";
    let m: Value = match serde_json::from_str(message) {
        Ok(m) => m,
        Err(e) => return fault(&Value::Null, BAD, -32700, &format!("not JSON: {e}"), None),
    };
    let id = m.get("id").cloned().unwrap_or(Value::Null);
    let (Some(method), true) = (m.get("method").and_then(Value::as_str), m["jsonrpc"] == "2.0") else {
        return fault(&id, BAD, -32600, "one JSON-RPC 2.0 request at a time", None);
    };
    if m.get("id").is_none() {
        return Answer { status: "202 Accepted", body: None }; // a notification
    }
    if !(id.is_string() || id.is_number()) {
        return fault(&Value::Null, BAD, -32600, "`id` is a text or a number", None);
    }
    let none = Map::new();
    let params = m.get("params").and_then(Value::as_object).unwrap_or(&none);
    let asked = params.get("_meta").and_then(|x| x.get(VERSION_KEY));
    let unknown_version = |v: &str| {
        let all: Vec<&str> = [MODERN].into_iter().chain(EARLIER).collect();
        fault(&id, BAD, -32022, "unsupported protocol version", Some(json!({"supported": all, "requested": v})))
    };
    let header = |k: &str| headers.and_then(|h| h.get(k)).map(String::as_str);
    let modern = asked.is_some() || method == "server/discover";
    if modern {
        let v = asked.and_then(Value::as_str).unwrap_or("");
        if v != MODERN {
            return unknown_version(v);
        }
        if headers.is_some() {
            let name = params.get("name").and_then(Value::as_str);
            let wrong = [("mcp-protocol-version", Some(MODERN)), ("mcp-method", Some(method)), ("mcp-name", if method == "tools/call" { name } else { None })]
                .into_iter()
                .find(|(k, want)| want.is_some() && header(k) != *want);
            if let Some((k, _)) = wrong {
                return fault(&id, BAD, -32020, &format!("the header {k} is missing or differs from the message"), None);
            }
        }
    } else if let Some(v) = header("mcp-protocol-version").filter(|v| method != "initialize" && !EARLIER.contains(v)) {
        return unknown_version(v);
    }

    let me = json!({"name": "speedydb", "title": "SpeedyDB", "version": env!("CARGO_PKG_VERSION")});
    let give = |mut r: Value, cacheable: bool| {
        if modern {
            r["resultType"] = json!("complete");
            r["_meta"] = json!({"io.modelcontextprotocol/serverInfo": me});
            if cacheable {
                r["ttlMs"] = json!(3_600_000);
                r["cacheScope"] = json!("public"); // the same for everyone
            }
        }
        Answer { status: OK, body: Some(json!({"jsonrpc": "2.0", "id": id, "result": r}).to_string()) }
    };
    match method {
        "server/discover" => give(json!({"supportedVersions": [MODERN], "capabilities": {"tools": {}}, "instructions": INSTRUCTIONS}), true),
        "initialize" if !modern => {
            let v = params.get("protocolVersion").and_then(Value::as_str).filter(|v| EARLIER.contains(v)).unwrap_or(EARLIER[0]);
            give(json!({"protocolVersion": v, "capabilities": {"tools": {}}, "serverInfo": me, "instructions": INSTRUCTIONS}), false)
        }
        "ping" if !modern => give(json!({}), false),
        "tools/list" => give(json!({"tools": tools()}), true),
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            if !["query", "list_tables", "describe_table"].contains(&name) {
                return fault(&id, OK, -32602, &format!("Unknown tool: {name}"), None);
            }
            let args = params.get("arguments").and_then(Value::as_object).unwrap_or(&none);
            // the assistant can correct a wrong query: it gets the reason as the tool's answer
            let (text, failed) = match call(db, name, args) {
                Ok(t) => (t, false),
                Err(e) => (e, true),
            };
            give(json!({"content": [{"type": "text", "text": text}], "isError": failed}), false)
        }
        _ => fault(&id, if modern { "404 Not Found" } else { OK }, -32601, &format!("no method {method}"), None),
    }
}

/// `speedydb mcp`: messages, one a line, over standard input and output until the input ends.
pub fn over_stdio(answer: impl Fn(&str) -> Option<String>) -> Result<(), String> {
    let mut out = std::io::stdout();
    for line in std::io::stdin().lock().lines() {
        let line = line.map_err(|e| format!("read: {e}"))?;
        if line.trim().is_empty() {
            continue;
        }
        if let Some(a) = answer(line.trim_start_matches('\u{feff}')) {
            writeln!(out, "{a}").and_then(|_| out.flush()).map_err(|e| format!("write: {e}"))?;
        }
    }
    Ok(())
}

/// Passes a message on to a running server on this computer (`http://127.0.0.1:8080`).
pub fn pass_on(url: &str, token: &str, message: &str) -> Option<String> {
    let m: Value = serde_json::from_str(message).unwrap_or(Value::Null);
    let id = m.get("id").cloned();
    let failed = |e: String| id.as_ref().and_then(|id| fault(id, "", -32603, &e, None).body);
    match post(url, token, message, &m) {
        Ok(body) if body.trim().is_empty() => None,
        // (refused before it reached /mcp: not a JSON-RPC message)
        Ok(body) if !body.contains("\"jsonrpc\"") => failed(format!("SpeedyDB at {url}: {body}")),
        Ok(body) => Some(body),
        Err(e) => failed(format!("SpeedyDB at {url}: {e}")),
    }
}

fn post(url: &str, token: &str, body: &str, m: &Value) -> Result<String, String> {
    let host = url.strip_prefix("http://").unwrap_or(url).trim_end_matches('/');
    let mut s = std::net::TcpStream::connect(host).map_err(|e| format!("{e}: is the server running?"))?;
    let mut head = format!("POST /mcp HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\n", body.len());
    let plain = |v: &Value| v.as_str().filter(|s| s.chars().all(|c| c.is_ascii_graphic())).map(str::to_string);
    for (k, v) in [("MCP-Protocol-Version", &m["params"]["_meta"][VERSION_KEY]), ("Mcp-Method", &m["method"]), ("Mcp-Name", &m["params"]["name"])] {
        if let Some(v) = plain(v) {
            head.push_str(&format!("{k}: {v}\r\n"));
        }
    }
    s.write_all(format!("{head}\r\n{body}").as_bytes()).map_err(|e| e.to_string())?;
    let mut r = BufReader::new(s);
    let mut line = String::new();
    while r.read_line(&mut line).map_err(|e| e.to_string())? > 0 && line != "\r\n" {
        line.clear();
    }
    let mut out = String::new();
    r.read_to_string(&mut out).map_err(|e| e.to_string())?; // the server closes after each answer
    Ok(out)
}
