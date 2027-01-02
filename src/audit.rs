//! Audit log: one JSON line per statement in `<data>/audit/<YYYY-MM-DD>.jsonl`.
//!
//! Controlled by `SPEEDYDB_AUDIT=ddl|write|all` (default: off for ordinary statements; failed
//! logins and refused rights are always logged when a data directory is set). No values and no
//! passwords are ever written. If an audit entry cannot be written, the statement fails.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditLevel {
    Off,
    Ddl,
    Write,
    All,
}

impl AuditLevel {
    pub fn from_env() -> Self {
        match std::env::var("SPEEDYDB_AUDIT").unwrap_or_default().trim().to_ascii_lowercase().as_str() {
            "ddl" => AuditLevel::Ddl,
            "write" => AuditLevel::Write,
            "all" => AuditLevel::All,
            _ => AuditLevel::Off,
        }
    }

    pub fn records(self, kind: &str) -> bool {
        match self {
            AuditLevel::Off => false,
            AuditLevel::Ddl => matches!(kind, "ddl" | "auth" | "denied" | "login_failed"),
            AuditLevel::Write => matches!(kind, "ddl" | "write" | "auth" | "denied" | "login_failed"),
            AuditLevel::All => true,
        }
    }
}

static AUDIT_LOCK: Mutex<()> = Mutex::new(());

fn json_esc(s: &str) -> String {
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

/// Returns `(ISO-8601 UTC timestamp, YYYY-MM-DD day)`.
pub fn utc_now() -> (String, String) {
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let (h, m, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    // Howard Hinnant's civil_from_days algorithm.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let yr = if mo <= 2 { y + 1 } else { y };
    let day = format!("{yr:04}-{mo:02}-{d:02}");
    let ts = format!("{day}T{h:02}:{m:02}:{s:02}Z");
    (ts, day)
}

pub fn audit_path(data_dir: &Path, day: &str) -> PathBuf {
    data_dir.join("audit").join(format!("{day}.jsonl"))
}

pub struct AuditEvent<'a> {
    pub user: &'a str,
    pub addr: &'a str,
    pub kind: &'a str,
    pub tables: &'a [String],
    pub rows: Option<u64>,
    pub result: &'a str,
    pub ms: f64,
}

/// Appends one JSON audit line. Returns `Err` if the directory or file cannot be written.
pub fn write_event(data_dir: &Path, ev: &AuditEvent<'_>) -> Result<(), String> {
    let (ts, day) = utc_now();
    let dir = data_dir.join("audit");
    let _g = AUDIT_LOCK.lock().unwrap();
    fs::create_dir_all(&dir).map_err(|e| format!("audit dir {}: {e}", dir.display()))?;
    let path = dir.join(format!("{day}.jsonl"));
    let tables_json: Vec<String> = ev.tables.iter().map(|t| format!("\"{}\"", json_esc(t))).collect();
    let rows_json = match ev.rows {
        Some(n) => n.to_string(),
        None => "null".to_string(),
    };
    let line = format!(
        "{{\"time\":\"{ts}\",\"user\":\"{}\",\"addr\":\"{}\",\"kind\":\"{}\",\"tables\":[{}],\"rows\":{rows_json},\"result\":\"{}\",\"ms\":{:.3}}}\n",
        json_esc(ev.user),
        json_esc(ev.addr),
        json_esc(ev.kind),
        tables_json.join(","),
        json_esc(ev.result),
        ev.ms,
    );
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .map_err(|e| format!("audit open {}: {e}", path.display()))?;
    f.write_all(line.as_bytes()).map_err(|e| format!("audit write {}: {e}", path.display()))?;
    f.sync_all().map_err(|e| format!("audit sync {}: {e}", path.display()))
}

/// Logs a failed login or denied privilege unconditionally when `data_dir` is known.
pub fn always_log(data_dir: Option<&Path>, user: &str, addr: &str, kind: &str, tables: &[String], result: &str) {
    if let Some(d) = data_dir {
        let _ = write_event(
            d,
            &AuditEvent { user, addr, kind, tables, rows: None, result, ms: 0.0 },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_writes_valid_json_line() {
        let dir = std::env::temp_dir().join(format!("speedydb_audit_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let tables = vec!["orders".to_string()];
        write_event(
            &dir,
            &AuditEvent { user: "alice", addr: "127.0.0.1", kind: "write", tables: &tables, rows: Some(3), result: "ok", ms: 1.25 },
        )
        .unwrap();
        let (_, day) = utc_now();
        let txt = fs::read_to_string(audit_path(&dir, &day)).unwrap();
        let v: serde_json::Value = serde_json::from_str(txt.trim()).unwrap();
        assert_eq!(v["user"], "alice");
        assert_eq!(v["kind"], "write");
        assert_eq!(v["tables"][0], "orders");
        assert_eq!(v["rows"], 3);
        assert_eq!(v["result"], "ok");
        let _ = fs::remove_dir_all(&dir);
    }
}
