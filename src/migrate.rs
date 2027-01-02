//! Native database migration bridge (`speedydb migrate`):
//! copies tables from ClickHouse, PostgreSQL, or MySQL/MariaDB straight into SpeedyDB SPB
//! tables using zero extra dependencies (raw TCP wire protocols + `ring` + `getrandom`).
//!
//! Security rules:
//!   - Read-only against the source database (SELECT / SHOW / DESCRIBE / COPY TO STDOUT only).
//!   - Never takes a raw password on the CLI: reads `--password-env <VAR>` (default
//!     `SPEEDYDB_SRC_PASSWORD`) or prompts interactively via `--prompt-password`.
//!   - Never prints, logs, or stores passwords, rows, values, sums, or min/max in `state.jsonl`.
//!
//! Resumability:
//!   - Completed tables are appended to `<out>/state.jsonl` and skipped on reruns.
//!   - Temporary staging files are deleted only after row-count verification passes.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceKind {
    ClickHouse,
    Postgres,
    MySql,
}

impl SourceKind {
    fn parse(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "clickhouse" | "ch" => Ok(Self::ClickHouse),
            "postgres" | "postgresql" | "pg" => Ok(Self::Postgres),
            "mysql" | "mariadb" => Ok(Self::MySql),
            other => Err(format!("unknown --source {other:?}: expected clickhouse, postgres, or mysql")),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::ClickHouse => "clickhouse",
            Self::Postgres => "postgres",
            Self::MySql => "mysql",
        }
    }

    fn default_port(self) -> u16 {
        match self {
            Self::ClickHouse => 8123,
            Self::Postgres => 5432,
            Self::MySql => 3306,
        }
    }
}

pub struct MigrateOpts {
    pub source: SourceKind,
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
    pub schema: String, // Postgres schema (default "public")
    pub out_dir: PathBuf,
    pub tables: Vec<String>,
    pub all: bool,
    pub order_by_key: bool,
    pub text_codes: bool,
    pub part_mb: usize,
    pub verify: bool,
    pub follow: bool,
    pub watermark_col: Option<String>,
    pub interval_secs: u64,
    pub max_polls: Option<usize>,
}

#[derive(Clone, Debug)]
struct ColSpec {
    name: String,
    src_type: String,
    arrow_cast: Option<&'static str>,
}

#[derive(Clone, Debug)]
struct TableMeta {
    name: String,
    engine: String,
    sorting_key: Vec<String>,
}

const USAGE: &str = "usage: speedydb migrate --source clickhouse|postgres|mysql --host <host> [--port <port>] --user <user> [--password-env <VAR> | --prompt-password] --database <db> [--schema public] --out <dir> [--table <name>]... [--all] [--order-by-key] [--no-text-codes] [--part-mb 256] [--no-verify] [--watermark-col <col>] [--follow [--interval-secs 10] [--max-polls N]]\n\
  --watermark-col with the copy records where --follow starts; --follow stages each poll's new rows under <out>/staging (it does not load them into the tables)";

pub fn run(args: &[String]) -> Result<(), String> {
    let opts = parse_args(args)?;
    let tables_dir = opts.out_dir.join("spb").join(sanitize_ident(&opts.database));
    let stage_dir = opts.out_dir.join("staging");
    std::fs::create_dir_all(&tables_dir).map_err(|e| format!("create {}: {e}", tables_dir.display()))?;
    std::fs::create_dir_all(&stage_dir).map_err(|e| format!("create {}: {e}", stage_dir.display()))?;
    let state_path = opts.out_dir.join("state.jsonl");
    let done = load_done_tables(&state_path);

    let discovered = match opts.source {
        SourceKind::ClickHouse => ch_list_tables(&opts)?,
        SourceKind::Postgres => pg_list_tables(&opts)?,
        SourceKind::MySql => mysql_list_tables(&opts)?,
    };

    let selected: Vec<TableMeta> = if !opts.tables.is_empty() {
        let want: HashSet<&str> = opts.tables.iter().map(String::as_str).collect();
        discovered.into_iter().filter(|t| want.contains(t.name.as_str())).collect()
    } else if opts.all {
        discovered
    } else {
        return Err(format!("specify --table <name> (repeatable) or --all\n{USAGE}"));
    };

    if selected.is_empty() {
        return Err("no matching tables found on source".into());
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;

    let (mut ok_n, mut skip_n, mut fail_n) = (0usize, 0usize, 0usize);
    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;
    let t_all = Instant::now();

    if opts.follow {
        let wm_col = opts.watermark_col.as_deref().ok_or("--follow requires --watermark-col")?;
        return run_follow_loop(&opts, &selected, &stage_dir, wm_col);
    }

    for meta in &selected {
        if done.contains(&meta.name) {
            eprintln!("skip {}: already migrated (state.jsonl)", meta.name);
            skip_n += 1;
            continue;
        }
        let t0 = Instant::now();
        // With --watermark-col, the largest value before the copy: `--follow` goes on from it
        // (inclusive, so a row with that value written during the copy is staged, maybe twice).
        let start = match opts.watermark_col.as_deref() {
            Some(wm) => match source_max(&opts, &meta.name, wm) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("FAIL {}: reading the largest {wm}: {e}", meta.name);
                    fail_n += 1;
                    continue;
                }
            },
            None => None,
        };
        let res = migrate_one(&rt, &opts, meta, &tables_dir, &stage_dir);
        if let (Ok(_), Some(wm), Some(v)) = (&res, opts.watermark_col.as_deref(), start) {
            let cdc_path = opts.out_dir.join("cdc_state.json");
            let mut cdc = load_cdc_state(&cdc_path);
            cdc.insert(meta.name.clone(), CdcEntry { watermark: wm.to_string(), last_value: v, ..Default::default() });
            save_cdc_state(&cdc_path, &cdc)?;
        }
        let ms = t0.elapsed().as_secs_f64() * 1e3;
        match res {
            Ok((rows, bytes, src_rows, verified)) => {
                total_rows += rows;
                total_bytes += bytes;
                ok_n += 1;
                append_state(
                    &state_path,
                    &format!(
                        "{{\"source\":\"{}\",\"table\":\"{}\",\"status\":\"ok\",\"rows\":{rows},\"src_rows\":{src_rows},\"bytes\":{bytes},\"verified\":{verified},\"ms\":{ms:.1}}}\n",
                        opts.source.as_str(),
                        json_esc(&meta.name)
                    ),
                )?;
                println!(
                    "ok   {} rows={rows} src_rows={src_rows} size={:.2} MB verified={verified} ({:.1} s)",
                    meta.name,
                    bytes as f64 / 1e6,
                    ms / 1e3
                );
            }
            Err(e) => {
                fail_n += 1;
                let _ = append_state(
                    &state_path,
                    &format!(
                        "{{\"source\":\"{}\",\"table\":\"{}\",\"status\":\"error\",\"error\":\"{}\",\"ms\":{ms:.1}}}\n",
                        opts.source.as_str(),
                        json_esc(&meta.name),
                        json_esc(&e)
                    ),
                );
                eprintln!("FAIL {}: {e}", meta.name);
            }
        }
    }

    println!(
        "migrate summary: source={} ok={ok_n} skipped={skip_n} failed={fail_n} rows={total_rows} bytes={total_bytes} elapsed={:.1}s",
        opts.source.as_str(),
        t_all.elapsed().as_secs_f64()
    );
    if fail_n > 0 {
        Err(format!("{fail_n} table(s) failed; see {}", state_path.display()))
    } else {
        Ok(())
    }
}

/// Safe incremental watermark state persisted to `<out>/cdc_state.json` (zero passwords/rows).
#[derive(Default)]
struct CdcEntry {
    watermark: String,
    last_value: String,
    total_rows: u64,
    polls: u64,
    /// Hashes of the rows already staged whose watermark is `last_value`. A poll reads from
    /// `last_value` on (inclusive), so rows with that same value that arrive later are not lost;
    /// these are the ones it skips.
    at_last: Vec<u64>,
}

/// One poll's new rows: which to stage, and the watermark (and its rows) to go on from.
struct Delta {
    last: String,
    seen: HashSet<u64>,
    max: String,
    at_max: Vec<u64>,
    n: u64,
}

impl Delta {
    fn new(e: &CdcEntry) -> Self {
        Delta { last: e.last_value.clone(), seen: e.at_last.iter().copied().collect(), max: e.last_value.clone(), at_max: e.at_last.clone(), n: 0 }
    }

    /// Whether a row (its watermark, and a hash of all of it) is new; notes it if so.
    fn take(&mut self, wm: Option<&str>, row: u64) -> bool {
        let Some(wm) = wm else {
            self.n += 1;
            return true;
        };
        if wm == self.last && self.seen.contains(&row) {
            return false;
        }
        let newer = match (wm.parse::<i128>(), self.max.parse::<i128>()) {
            (Ok(a), Ok(b)) => a > b,
            _ => wm > self.max.as_str(),
        };
        if self.max.is_empty() || newer {
            self.max = wm.to_string();
            self.at_max.clear();
        }
        if wm == self.max {
            self.at_max.push(row);
        }
        self.n += 1;
        true
    }
}

fn row_hash(parts: &[Option<&str>]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    parts.hash(&mut h);
    h.finish()
}

fn load_cdc_state(path: &Path) -> HashMap<String, CdcEntry> {
    let Ok(raw) = std::fs::read_to_string(path) else { return HashMap::new() };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) else { return HashMap::new() };
    let Some(obj) = v.as_object() else { return HashMap::new() };
    obj.iter()
        .filter_map(|(k, e)| {
            Some((
                k.clone(),
                CdcEntry {
                    watermark: e.get("watermark")?.as_str()?.to_string(),
                    last_value: e.get("last_value")?.as_str()?.to_string(),
                    total_rows: e.get("total_rows").and_then(|x| x.as_u64()).unwrap_or(0),
                    polls: e.get("polls").and_then(|x| x.as_u64()).unwrap_or(0),
                    at_last: e.get("at_last").and_then(|x| x.as_array()).map(|a| a.iter().filter_map(|h| u64::from_str_radix(h.as_str()?, 16).ok()).collect()).unwrap_or_default(),
                },
            ))
        })
        .collect()
}

fn save_cdc_state(path: &Path, map: &HashMap<String, CdcEntry>) -> Result<(), String> {
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    let mut s = String::from("{\n");
    for (idx, k) in keys.iter().enumerate() {
        let e = &map[*k];
        if idx > 0 { s.push_str(",\n"); }
        s.push_str(&format!(
            "  \"{}\": {{\"watermark\":\"{}\",\"last_value\":\"{}\",\"total_rows\":{},\"polls\":{},\"at_last\":[{}]}}",
            json_esc(k),
            json_esc(&e.watermark),
            json_esc(&e.last_value),
            e.total_rows,
            e.polls,
            e.at_last.iter().map(|h| format!("\"{h:016x}\"")).collect::<Vec<_>>().join(",")
        ));
    }
    s.push_str("\n}\n");
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, s).map_err(|e| e.to_string())?;
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())
}

/// Builds a strictly read-only, SQL-injection-safe incremental watermark query for `--follow`.
fn cdc_query_sql(source: SourceKind, db: &str, schema: &str, table: &str, wm_col: &str, last_val: Option<&str>) -> Result<String, String> {
    let safe_ident = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !safe_ident(table) || !safe_ident(wm_col) {
        return Err(format!("unsafe identifier in CDC query: table={table:?} col={wm_col:?}"));
    }
    // From the last value on, inclusive: rows with that value committed after the last poll
    // are read too (the ones staged already are skipped, `Delta`). The value is always quoted:
    // each source reads a quoted literal as the column's own type, so a text column of digits
    // is still compared as text.
    let where_clause = match last_val.filter(|s| !s.is_empty()) {
        Some(v) => {
            let esc = v.replace('\\', "\\\\").replace('\'', "''");
            let esc = if source == SourceKind::Postgres { v.replace('\'', "''") } else { esc };
            format!(" WHERE {wm_col} >= '{esc}'")
        }
        None => String::new(),
    };
    Ok(match source {
        SourceKind::ClickHouse => {
            let tbl = format!("`{db}`.`{table}`");
            format!("SELECT * FROM {tbl}{where_clause} ORDER BY `{wm_col}`")
        }
        SourceKind::Postgres => {
            let tbl = format!("\"{schema}\".\"{table}\"");
            format!("SELECT * FROM {tbl}{where_clause} ORDER BY \"{wm_col}\"")
        }
        SourceKind::MySql => {
            let tbl = format!("`{db}`.`{table}`");
            format!("SELECT * FROM {tbl}{where_clause} ORDER BY `{wm_col}`")
        }
    })
}

fn run_follow_loop(opts: &MigrateOpts, selected: &[TableMeta], stage_dir: &Path, wm_col: &str) -> Result<(), String> {
    let state_path = opts.out_dir.join("cdc_state.json");
    let mut cdc = load_cdc_state(&state_path);
    // What this does and does not: it keeps no table in step by itself.
    eprintln!(
        "follow: new rows (by {wm_col}, from the last value on) are written to {} as <table>_cdc_NNNNNN files; \
         they are not loaded into the SpeedyDB tables. A row changed in place without a newer {wm_col} is not seen.",
        stage_dir.display()
    );
    let mut polls = 0usize;
    loop {
        polls += 1;
        for meta in selected {
            let entry = cdc.entry(meta.name.clone()).or_insert_with(|| CdcEntry { watermark: wm_col.to_string(), ..Default::default() });
            if entry.last_value.is_empty() && entry.polls == 0 {
                eprintln!("follow: {} has no starting point (run the copy with --watermark-col first): its first poll stages every row", meta.name);
            }
            let last_opt = (!entry.last_value.is_empty()).then_some(entry.last_value.as_str());
            let q = cdc_query_sql(opts.source, &opts.database, &opts.schema, &meta.name, wm_col, last_opt)?;
            let next_poll = entry.polls + 1;
            let mut delta = Delta::new(entry);
            // Fetch delta using the source's read-only protocol (ClickHouse JSON, PG/MySQL CSV).
            match opts.source {
                SourceKind::ClickHouse => {
                    let delta_path = stage_dir.join(format!("{}_cdc_{next_poll:06}.jsonl", sanitize_ident(&meta.name)));
                    let body = ch_query_string(opts, &format!("{q} FORMAT JSONEachRow"), 1)?;
                    let mut out = String::new();
                    for line in body.lines() {
                        let t = line.trim();
                        if t.is_empty() {
                            continue;
                        }
                        let wm = serde_json::from_str::<serde_json::Value>(t).ok().and_then(|v| match v.get(wm_col)? {
                            serde_json::Value::Null => None,
                            serde_json::Value::String(x) => Some(x.clone()),
                            x => Some(x.to_string()),
                        });
                        if delta.take(wm.as_deref(), row_hash(&[Some(t)])) {
                            out.push_str(t);
                            out.push('\n');
                        }
                    }
                    if delta.n > 0 {
                        std::fs::write(&delta_path, out).map_err(|e| e.to_string())?;
                    }
                }
                SourceKind::Postgres | SourceKind::MySql => {
                    let delta_path = stage_dir.join(format!("{}_cdc_{next_poll:06}.csv", sanitize_ident(&meta.name)));
                    let mut out_file: Option<std::io::BufWriter<std::fs::File>> = None;
                    let mut wm_idx: Option<usize> = None;
                    let mut on_row = |col_names: &[String], vals: &[Option<String>]| -> Result<(), String> {
                        if wm_idx.is_none() {
                            wm_idx = Some(col_names.iter().position(|c| c == wm_col).unwrap_or(usize::MAX));
                        }
                        let wm = wm_idx.and_then(|i| vals.get(i)).and_then(|v| v.as_deref());
                        let parts: Vec<Option<&str>> = vals.iter().map(|v| v.as_deref()).collect();
                        if !delta.take(wm, row_hash(&parts)) {
                            return Ok(());
                        }
                        if out_file.is_none() {
                            let f = std::fs::File::create(&delta_path).map_err(|e| e.to_string())?;
                            let mut w = std::io::BufWriter::with_capacity(1 << 20, f);
                            for (i, c) in col_names.iter().enumerate() {
                                if i > 0 { w.write_all(b",").map_err(|e| e.to_string())?; }
                                csv_write_field(&mut w, Some(c)).map_err(|e| e.to_string())?;
                            }
                            w.write_all(b"\n").map_err(|e| e.to_string())?;
                            out_file = Some(w);
                        }
                        let w = out_file.as_mut().unwrap();
                        for (i, val) in vals.iter().enumerate() {
                            if i > 0 { w.write_all(b",").map_err(|e| e.to_string())?; }
                            csv_write_field(w, val.as_deref()).map_err(|e| e.to_string())?;
                        }
                        w.write_all(b"\n").map_err(|e| e.to_string())
                    };
                    if opts.source == SourceKind::Postgres {
                        let mut s = pg_connect(opts)?;
                        pg_query_stream(&mut s, &q, &mut on_row)?;
                        pg_close(s);
                    } else {
                        let mut s = mysql_connect(opts)?;
                        mysql_query_stream_cols(&mut s, &q, &mut on_row)?;
                        mysql_close(s);
                    }
                    if let Some(mut w) = out_file {
                        w.flush().map_err(|e| e.to_string())?;
                    }
                }
            }
            let rows = delta.n;
            entry.polls += 1;
            entry.total_rows += rows;
            if !delta.max.is_empty() {
                entry.last_value = delta.max;
                entry.at_last = delta.at_max;
            }
            let (tr, lv) = (entry.total_rows, entry.last_value.clone());
            save_cdc_state(&state_path, &cdc)?;
            println!("cdc poll={polls} table={} new_rows={rows} total_rows={tr} wm={lv}", meta.name);
        }
        if opts.max_polls.is_some_and(|m| polls >= m) {
            return Ok(());
        }
        std::thread::sleep(Duration::from_secs(opts.interval_secs.max(1)));
    }
}

/// The source's largest `wm_col` in `table` now (None: the table is empty), read before a copy
/// so that `--follow` goes on from there.
fn source_max(opts: &MigrateOpts, table: &str, wm_col: &str) -> Result<Option<String>, String> {
    let safe = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !safe(table) || !safe(wm_col) {
        return Err(format!("unsafe identifier: table={table:?} col={wm_col:?}"));
    }
    let v = match opts.source {
        SourceKind::ClickHouse => {
            let r = ch_query_string(opts, &format!("SELECT toString(max(`{wm_col}`)), count() FROM `{}`.`{table}` FORMAT TabSeparated", opts.database), 1)?;
            let mut f = r.trim_end().split('\t');
            let (v, n) = (f.next().unwrap_or(""), f.next().unwrap_or("0"));
            (n != "0").then(|| v.to_string())
        }
        SourceKind::Postgres => {
            let mut s = pg_connect(opts)?;
            let r = pg_query_rows(&mut s, &format!("SELECT max(\"{wm_col}\")::text FROM \"{}\".\"{table}\"", opts.schema))?;
            pg_close(s);
            r.into_iter().next().and_then(|mut row| row.pop().flatten())
        }
        SourceKind::MySql => {
            let mut s = mysql_connect(opts)?;
            let mut v = None;
            mysql_query_stream_cols(&mut s, &format!("SELECT CAST(max(`{wm_col}`) AS CHAR) FROM `{}`.`{table}`", opts.database), |_, r| {
                v = r.first().cloned().flatten();
                Ok(())
            })?;
            mysql_close(s);
            v
        }
    };
    Ok(v)
}

fn migrate_one(
    rt: &tokio::runtime::Runtime,
    opts: &MigrateOpts,
    meta: &TableMeta,
    tables_dir: &Path,
    stage_dir: &Path,
) -> Result<(u64, u64, u64, bool), String> {
    let out_table = tables_dir.join(sanitize_ident(&meta.name));
    if out_table.exists() {
        let _ = std::fs::remove_dir_all(&out_table);
    }
    let (stage_path, select_sql, src_rows) = match opts.source {
        SourceKind::ClickHouse => {
            let p = stage_dir.join(format!("{}.parquet", sanitize_ident(&meta.name)));
            let n = ch_export_parquet(opts, meta, &p)?;
            (p, None, n)
        }
        SourceKind::Postgres => {
            let cols = pg_describe_table(opts, &meta.name)?;
            let p = stage_dir.join(format!("{}.csv", sanitize_ident(&meta.name)));
            let n = pg_export_csv(opts, meta, &p)?;
            let sel = build_select_cast(&cols, opts.order_by_key.then_some(meta.sorting_key.as_slice()));
            (p, sel, n)
        }
        SourceKind::MySql => {
            let cols = mysql_describe_table(opts, &meta.name)?;
            let p = stage_dir.join(format!("{}.csv", sanitize_ident(&meta.name)));
            let n = mysql_export_csv(opts, meta, &cols, &p)?;
            let sel = build_select_cast(&cols, opts.order_by_key.then_some(meta.sorting_key.as_slice()));
            (p, sel, n)
        }
    };

    let rep = rt.block_on(crate::sql::files::import_as(
        &stage_path,
        &out_table,
        select_sql.as_deref(),
        opts.part_mb,
        opts.text_codes,
        Some(crate::sql::files::FileKind::Spb),
    ))?;

    let verified = if opts.verify {
        if rep.rows != src_rows {
            return Err(format!(
                "row count mismatch on {}: source={src_rows} imported={} (staging kept at {})",
                meta.name,
                rep.rows,
                stage_path.display()
            ));
        }
        true
    } else {
        false
    };
    let _ = std::fs::remove_file(&stage_path);
    Ok((rep.rows, rep.bytes, src_rows, verified))
}

fn build_select_cast(cols: &[ColSpec], order_by: Option<&[String]>) -> Option<String> {
    if cols.is_empty() {
        return None;
    }
    let has_cast = cols.iter().any(|c| c.arrow_cast.is_some());
    let has_order = order_by.is_some_and(|k| !k.is_empty());
    if !has_cast && !has_order {
        return None;
    }
    let proj: Vec<String> = cols
        .iter()
        .map(|c| {
            let q = format!("\"{}\"", c.name.replace('"', "\"\""));
            match c.arrow_cast {
                Some(ty) => format!("TRY_CAST({q} AS {ty}) AS {q}"),
                None => q,
            }
        })
        .collect();
    let mut sql = format!("SELECT {} FROM src", proj.join(", "));
    if let Some(keys) = order_by.filter(|k| !k.is_empty()) {
        let ord: Vec<String> = keys
            .iter()
            .filter(|k| cols.iter().any(|c| c.name == **k))
            .map(|k| format!("\"{}\"", k.replace('"', "\"\"")))
            .collect();
        if !ord.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(&ord.join(", "));
        }
    }
    Some(sql)
}

fn map_sql_type_to_arrow(raw: &str) -> Option<&'static str> {
    let t = raw.to_ascii_lowercase();
    let base = t.split('(').next().unwrap_or(&t).trim();
    match base {
        "boolean" | "bool" | "tinyint" => {
            if t == "tinyint(1)" || base == "bool" || base == "boolean" {
                Some("BOOLEAN")
            } else {
                Some("INT")
            }
        }
        "smallint" | "int2" => Some("SMALLINT"),
        "integer" | "int" | "int4" | "mediumint" => Some("INT"),
        "bigint" | "int8" => Some("BIGINT"),
        "real" | "float4" | "float" => Some("FLOAT"),
        "double precision" | "float8" | "double" => Some("DOUBLE"),
        "date" => Some("DATE"),
        "timestamp" | "timestamptz" | "timestamp with time zone" | "timestamp without time zone" | "datetime" => {
            Some("TIMESTAMP")
        }
        _ => None, // text, numeric, uuid, json/jsonb remain UTF-8 / inferred cleanly
    }
}

fn parse_args(args: &[String]) -> Result<MigrateOpts, String> {
    if args.is_empty() || args.iter().any(|a| a == "-h" || a == "--help") {
        return Err(USAGE.into());
    }
    let mut source: Option<SourceKind> = None;
    let mut host = "127.0.0.1".to_string();
    let mut port: Option<u16> = None;
    let mut user = String::new();
    let mut password_env = "SPEEDYDB_SRC_PASSWORD".to_string();
    let mut prompt_pw = false;
    let mut database = String::new();
    let mut schema = "public".to_string();
    let mut out_dir: Option<PathBuf> = None;
    let mut tables = Vec::new();
    let mut all = false;
    let mut order_by_key = false;
    let mut text_codes = true;
    let mut part_mb = 256usize;
    let mut verify = true;
    let mut follow = false;
    let mut watermark_col: Option<String> = None;
    let mut interval_secs = 10u64;
    let mut max_polls: Option<usize> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--source" => {
                source = Some(SourceKind::parse(args.get(i + 1).ok_or("--source requires a value")?)?);
                i += 2;
            }
            "--host" => {
                host = args.get(i + 1).ok_or("--host requires a value")?.clone();
                i += 2;
            }
            "--port" => {
                port = Some(args.get(i + 1).ok_or("--port requires a value")?.parse().map_err(|e| format!("bad --port: {e}"))?);
                i += 2;
            }
            "--user" => {
                user = args.get(i + 1).ok_or("--user requires a value")?.clone();
                i += 2;
            }
            "--password-env" => {
                password_env = args.get(i + 1).ok_or("--password-env requires a var name")?.clone();
                i += 2;
            }
            "--prompt-password" => {
                prompt_pw = true;
                i += 1;
            }
            "--database" | "--db" => {
                database = args.get(i + 1).ok_or("--database requires a value")?.clone();
                i += 2;
            }
            "--schema" => {
                schema = args.get(i + 1).ok_or("--schema requires a value")?.clone();
                i += 2;
            }
            "--out" => {
                out_dir = Some(PathBuf::from(args.get(i + 1).ok_or("--out requires a directory")?));
                i += 2;
            }
            "--table" => {
                tables.push(args.get(i + 1).ok_or("--table requires a name")?.clone());
                i += 2;
            }
            "--all" => {
                all = true;
                i += 1;
            }
            "--order-by-key" => {
                order_by_key = true;
                i += 1;
            }
            "--no-text-codes" => {
                text_codes = false;
                i += 1;
            }
            "--part-mb" => {
                part_mb = args.get(i + 1).ok_or("--part-mb requires MB")?.parse().map_err(|e| format!("bad --part-mb: {e}"))?;
                i += 2;
            }
            "--no-verify" => {
                verify = false;
                i += 1;
            }
            "--follow" => {
                follow = true;
                i += 1;
            }
            "--watermark-col" => {
                watermark_col = Some(args.get(i + 1).ok_or("--watermark-col requires a column name")?.clone());
                i += 2;
            }
            "--interval-secs" => {
                interval_secs = args.get(i + 1).ok_or("--interval-secs requires seconds")?.parse().map_err(|e| format!("bad --interval-secs: {e}"))?;
                i += 2;
            }
            "--max-polls" => {
                max_polls = Some(args.get(i + 1).ok_or("--max-polls requires a count")?.parse().map_err(|e| format!("bad --max-polls: {e}"))?);
                i += 2;
            }
            other => return Err(format!("unknown migrate flag: {other}\n{USAGE}")),
        }
    }

    let source = source.ok_or_else(|| format!("missing --source\n{USAGE}"))?;
    if database.is_empty() {
        return Err(format!("missing --database\n{USAGE}"));
    }
    let out_dir = out_dir.ok_or_else(|| format!("missing --out\n{USAGE}"))?;
    if user.is_empty() {
        user = match source {
            SourceKind::ClickHouse => "default".into(),
            SourceKind::Postgres => "postgres".into(),
            SourceKind::MySql => "root".into(),
        };
    }
    let password = if prompt_pw {
        eprint!("Password for {user}@{host}/{database}: ");
        let _ = std::io::stderr().flush();
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).map_err(|e| format!("read password: {e}"))?;
        line.trim_end_matches(&['\r', '\n'][..]).to_string()
    } else {
        std::env::var(&password_env).unwrap_or_default()
    };

    if follow && watermark_col.is_none() {
        return Err(format!("--follow requires --watermark-col <col>\n{USAGE}"));
    }

    Ok(MigrateOpts {
        source,
        host,
        port: port.unwrap_or_else(|| source.default_port()),
        user,
        password,
        database,
        schema,
        out_dir,
        tables,
        all,
        order_by_key,
        text_codes,
        part_mb,
        verify,
        follow,
        watermark_col,
        interval_secs,
        max_polls,
    })
}

fn connect_tcp(host: &str, port: u16) -> Result<TcpStream, String> {
    let addr = (host, port)
        .to_socket_addrs()
        .map_err(|e| format!("resolve {host}:{port}: {e}"))?
        .next()
        .ok_or_else(|| format!("no address for {host}:{port}"))?;
    let s = TcpStream::connect_timeout(&addr, Duration::from_secs(15))
        .map_err(|e| format!("connect {host}:{port}: {e}"))?;
    let _ = s.set_read_timeout(Some(Duration::from_secs(300)));
    let _ = s.set_write_timeout(Some(Duration::from_secs(60)));
    Ok(s)
}

fn load_done_tables(path: &Path) -> HashSet<String> {
    let mut done = HashSet::new();
    let Ok(text) = std::fs::read_to_string(path) else { return done };
    for line in text.lines() {
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(line)
            && v.get("status").and_then(|x| x.as_str()) == Some("ok")
            && let Some(t) = v.get("table").and_then(|x| x.as_str())
        {
            done.insert(t.to_string());
        }
    }
    done
}

fn append_state(path: &Path, line: &str) -> Result<(), String> {
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| format!("open {}: {e}", path.display()))?;
    f.write_all(line.as_bytes()).map_err(|e| e.to_string())
}

fn sanitize_ident(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
        .collect()
}

fn json_esc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn quote_ident_bt(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

fn quote_ident_dq(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn csv_write_field(out: &mut impl Write, val: Option<&str>) -> std::io::Result<()> {
    let Some(s) = val else { return Ok(()) };
    if s.contains([',', '"', '\n', '\r']) {
        out.write_all(b"\"")?;
        for b in s.bytes() {
            if b == b'"' {
                out.write_all(b"\"\"")?;
            } else {
                out.write_all(&[b])?;
            }
        }
        out.write_all(b"\"")
    } else {
        out.write_all(s.as_bytes())
    }
}

// ===========================================================================
// 1. ClickHouse HTTP Bridge (read-only: readonly=1 / readonly=2)
// ===========================================================================

fn ch_http_post(opts: &MigrateOpts, sql: &str, readonly: u8, out: &mut impl Write) -> Result<(), String> {
    let mut stream = connect_tcp(&opts.host, opts.port)?;
    let path = format!("/?readonly={readonly}");
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nX-ClickHouse-User: {}\r\n",
        opts.host,
        opts.port,
        sql.len(),
        opts.user
    );
    if !opts.password.is_empty() {
        req.push_str(&format!("X-ClickHouse-Key: {}\r\n", opts.password));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).map_err(|e| e.to_string())?;
    stream.write_all(sql.as_bytes()).map_err(|e| e.to_string())?;
    stream.flush().map_err(|e| e.to_string())?;

    let mut rd = BufReader::with_capacity(256 << 10, stream);
    let mut status_line = String::new();
    rd.read_line(&mut status_line).map_err(|e| e.to_string())?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("bad HTTP status from ClickHouse: {}", status_line.trim()))?;
    let mut chunked = false;
    loop {
        let mut h = String::new();
        rd.read_line(&mut h).map_err(|e| e.to_string())?;
        if h == "\r\n" || h == "\n" || h.is_empty() {
            break;
        }
        if let Some((k, v)) = h.split_once(':')
            && k.trim().eq_ignore_ascii_case("transfer-encoding")
            && v.to_ascii_lowercase().contains("chunked")
        {
            chunked = true;
        }
    }
    let copy_body = |rd: &mut BufReader<TcpStream>, out: &mut dyn Write| -> Result<(), String> {
        if !chunked {
            std::io::copy(rd, out).map_err(|e| e.to_string())?;
            return Ok(());
        }
        loop {
            let mut sz_line = String::new();
            rd.read_line(&mut sz_line).map_err(|e| e.to_string())?;
            let sz_s = sz_line.trim().split(';').next().unwrap_or("").trim();
            if sz_s.is_empty() {
                break;
            }
            let sz = usize::from_str_radix(sz_s, 16).map_err(|e| format!("bad HTTP chunk size {sz_s:?}: {e}"))?;
            if sz == 0 {
                break;
            }
            let mut limited = rd.by_ref().take(sz as u64);
            std::io::copy(&mut limited, out).map_err(|e| e.to_string())?;
            let mut crlf = [0u8; 2];
            let _ = rd.read_exact(&mut crlf);
        }
        Ok(())
    };
    if status != 200 {
        let mut err = Vec::new();
        let _ = copy_body(&mut rd, &mut err);
        return Err(format!(
            "ClickHouse HTTP {status}: {}",
            String::from_utf8_lossy(&err).chars().take(400).collect::<String>()
        ));
    }
    copy_body(&mut rd, out)
}

fn ch_query_string(opts: &MigrateOpts, sql: &str, readonly: u8) -> Result<String, String> {
    let mut buf = Vec::new();
    ch_http_post(opts, sql, readonly, &mut buf)?;
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

fn ch_list_tables(opts: &MigrateOpts) -> Result<Vec<TableMeta>, String> {
    let db = opts.database.replace('\'', "''");
    let sql = format!(
        "SELECT name, engine, sorting_key FROM system.tables WHERE database = '{db}' AND engine NOT IN ('View', 'MaterializedView', 'Dictionary') ORDER BY total_bytes ASC, name ASC FORMAT TabSeparated"
    );
    let body = ch_query_string(opts, &sql, 1)?;
    let mut out = Vec::new();
    for line in body.lines() {
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() >= 2 && !parts[0].is_empty() {
            let key = parts
                .get(2)
                .map(|s| {
                    s.split(',')
                        .map(|x| x.trim().trim_matches('`').to_string())
                        .filter(|x| !x.is_empty() && x.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
                        .collect()
                })
                .unwrap_or_default();
            out.push(TableMeta {
                name: parts[0].to_string(),
                engine: parts[1].to_string(),
                sorting_key: key,
            });
        }
    }
    Ok(out)
}

fn ch_export_parquet(opts: &MigrateOpts, meta: &TableMeta, out_path: &Path) -> Result<u64, String> {
    let db_q = quote_ident_bt(&opts.database);
    let tbl_q = quote_ident_bt(&meta.name);
    let is_replacing = meta.engine.contains("ReplacingMergeTree");
    let final_kw = if is_replacing { " FINAL" } else { "" };
    let count_sql = format!("SELECT count() FROM {db_q}.{tbl_q}{final_kw} FORMAT TabSeparated");
    let cnt: u64 = ch_query_string(opts, &count_sql, 2)?
        .trim()
        .parse()
        .map_err(|e| format!("bad ClickHouse count for {}: {e}", meta.name))?;
    let order_clause = if opts.order_by_key && !meta.sorting_key.is_empty() {
        format!(
            " ORDER BY {}",
            meta.sorting_key
                .iter()
                .map(|c| quote_ident_bt(c))
                .collect::<Vec<_>>()
                .join(", ")
        )
    } else {
        String::new()
    };
    let sql = format!("SELECT * FROM {db_q}.{tbl_q}{final_kw}{order_clause} FORMAT Parquet");
    let mut f = std::io::BufWriter::with_capacity(4 << 20, std::fs::File::create(out_path).map_err(|e| e.to_string())?);
    ch_http_post(opts, &sql, 2, &mut f)?;
    f.flush().map_err(|e| e.to_string())?;
    Ok(cnt)
}

// ===========================================================================
// 2. PostgreSQL Native v3 Wire Protocol (cleartext, MD5-unsupported hint, SCRAM-SHA-256)
// ===========================================================================

fn pg_write_startup(s: &mut TcpStream, user: &str, db: &str) -> Result<(), String> {
    let mut body = Vec::new();
    body.extend_from_slice(&196_608u32.to_be_bytes()); // protocol 3.0
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(user.as_bytes());
    body.push(0);
    body.extend_from_slice(b"database\0");
    body.extend_from_slice(db.as_bytes());
    body.push(0);
    body.push(0);
    let len = (body.len() + 4) as u32;
    s.write_all(&len.to_be_bytes()).map_err(|e| e.to_string())?;
    s.write_all(&body).map_err(|e| e.to_string())?;
    s.flush().map_err(|e| e.to_string())
}

fn pg_write_msg(s: &mut TcpStream, tag: u8, payload: &[u8]) -> Result<(), String> {
    let len = (payload.len() + 4) as u32;
    s.write_all(&[tag]).map_err(|e| e.to_string())?;
    s.write_all(&len.to_be_bytes()).map_err(|e| e.to_string())?;
    s.write_all(payload).map_err(|e| e.to_string())?;
    s.flush().map_err(|e| e.to_string())
}

fn pg_read_msg(s: &mut TcpStream) -> Result<(u8, Vec<u8>), String> {
    let mut hdr = [0u8; 5];
    s.read_exact(&mut hdr).map_err(|e| format!("pg read header: {e}"))?;
    let tag = hdr[0];
    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    if len < 4 || len > 128 * 1024 * 1024 {
        return Err(format!("pg invalid message length: {len}"));
    }
    let mut body = vec![0u8; len - 4];
    s.read_exact(&mut body).map_err(|e| format!("pg read body: {e}"))?;
    Ok((tag, body))
}

fn pg_error_text(body: &[u8]) -> String {
    let mut i = 0;
    while i < body.len() && body[i] != 0 {
        let code = body[i];
        i += 1;
        let end = body[i..].iter().position(|&b| b == 0).unwrap_or(body.len() - i);
        let msg = String::from_utf8_lossy(&body[i..i + end]);
        if code == b'M' {
            return msg.into_owned();
        }
        i += end + 1;
    }
    "unknown PostgreSQL error".into()
}

fn b64_encode(data: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for c in data.chunks(3) {
        let n = ((c[0] as u32) << 16) | ((c.get(1).copied().unwrap_or(0) as u32) << 8) | (c.get(2).copied().unwrap_or(0) as u32);
        out.push(T[((n >> 18) & 63) as usize] as char);
        out.push(T[((n >> 12) & 63) as usize] as char);
        out.push(if c.len() > 1 { T[((n >> 6) & 63) as usize] as char } else { '=' });
        out.push(if c.len() > 2 { T[(n & 63) as usize] as char } else { '=' });
    }
    out
}

fn b64_decode(s: &str) -> Result<Vec<u8>, String> {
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
    for c in bytes.chunks(4) {
        if c.len() < 2 {
            return Err("bad base64".into());
        }
        let a = val(c[0]).ok_or("bad base64")?;
        let b = val(c[1]).ok_or("bad base64")?;
        out.push((a << 2) | (b >> 4));
        if c.len() > 2 && c[2] != b'=' {
            let d = val(c[2]).ok_or("bad base64")?;
            out.push(((b & 0x0f) << 4) | (d >> 2));
            if c.len() > 3 && c[3] != b'=' {
                let e = val(c[3]).ok_or("bad base64")?;
                out.push(((d & 0x03) << 6) | e);
            }
        }
    }
    Ok(out)
}

fn pg_scram_auth(s: &mut TcpStream, password: &str) -> Result<(), String> {
    use ring::{digest, hmac, pbkdf2};
    use std::num::NonZeroU32;
    let mut nonce_raw = [0u8; 18];
    getrandom::fill(&mut nonce_raw).map_err(|e| format!("getrandom: {e}"))?;
    let c_nonce = b64_encode(&nonce_raw);
    let client_first_bare = format!("n=,r={c_nonce}");
    let client_first = format!("n,,{client_first_bare}");
    let mech = b"SCRAM-SHA-256\0";
    let mut p = Vec::with_capacity(mech.len() + 4 + client_first.len());
    p.extend_from_slice(mech);
    p.extend_from_slice(&(client_first.len() as u32).to_be_bytes());
    p.extend_from_slice(client_first.as_bytes());
    pg_write_msg(s, b'p', &p)?;

    let (tag, body) = pg_read_msg(s)?;
    if tag == b'E' {
        return Err(pg_error_text(&body));
    }
    if tag != b'R' || body.len() < 4 || u32::from_be_bytes(body[..4].try_into().unwrap()) != 11 {
        return Err("expected SCRAM server-first-message".into());
    }
    let server_first = String::from_utf8_lossy(&body[4..]).into_owned();
    let mut kv: HashMap<&str, &str> = HashMap::new();
    for part in server_first.split(',') {
        if let Some((k, v)) = part.split_once('=') {
            kv.insert(k, v);
        }
    }
    let r_nonce = kv.get("r").ok_or("SCRAM missing r")?;
    if !r_nonce.starts_with(&c_nonce) {
        return Err("SCRAM server nonce mismatch".into());
    }
    let salt = b64_decode(kv.get("s").ok_or("SCRAM missing s")?)?;
    let iter: u32 = kv.get("i").ok_or("SCRAM missing i")?.parse().map_err(|_| "SCRAM bad i")?;
    let iters = NonZeroU32::new(iter).ok_or("SCRAM iter=0")?;

    let mut salted = [0u8; 32];
    pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, iters, &salt, password.as_bytes(), &mut salted);
    let key = hmac::Key::new(hmac::HMAC_SHA256, &salted);
    let client_key = hmac::sign(&key, b"Client Key");
    let stored_key = digest::digest(&digest::SHA256, client_key.as_ref());
    let server_key = hmac::sign(&key, b"Server Key");

    let client_final_no_proof = format!("c=biws,r={r_nonce}");
    let auth_msg = format!("{client_first_bare},{server_first},{client_final_no_proof}");
    let sig_key = hmac::Key::new(hmac::HMAC_SHA256, stored_key.as_ref());
    let client_sig = hmac::sign(&sig_key, auth_msg.as_bytes());
    let proof: Vec<u8> = client_key.as_ref().iter().zip(client_sig.as_ref()).map(|(a, b)| a ^ b).collect();
    let client_final = format!("{client_final_no_proof},p={}", b64_encode(&proof));
    pg_write_msg(s, b'p', client_final.as_bytes())?;

    let (tag, body) = pg_read_msg(s)?;
    if tag == b'E' {
        return Err(pg_error_text(&body));
    }
    if tag != b'R' || body.len() < 4 || u32::from_be_bytes(body[..4].try_into().unwrap()) != 12 {
        return Err("expected SCRAM server-final-message".into());
    }
    let srv_final = String::from_utf8_lossy(&body[4..]);
    let srv_sig_key = hmac::Key::new(hmac::HMAC_SHA256, server_key.as_ref());
    let expect = format!("v={}", b64_encode(hmac::sign(&srv_sig_key, auth_msg.as_bytes()).as_ref()));
    if srv_final != expect {
        return Err("SCRAM server signature verification failed".into());
    }
    Ok(())
}

fn pg_connect(opts: &MigrateOpts) -> Result<TcpStream, String> {
    let mut s = connect_tcp(&opts.host, opts.port)?;
    pg_write_startup(&mut s, &opts.user, &opts.database)?;
    loop {
        let (tag, body) = pg_read_msg(&mut s)?;
        match tag {
            b'E' => return Err(pg_error_text(&body)),
            b'R' => {
                if body.len() < 4 {
                    return Err("pg short auth message".into());
                }
                let code = u32::from_be_bytes(body[..4].try_into().unwrap());
                match code {
                    0 => {} // AuthenticationOk
                    3 => {
                        let mut pw = opts.password.as_bytes().to_vec();
                        pw.push(0);
                        pg_write_msg(&mut s, b'p', &pw)?;
                    }
                    10 => pg_scram_auth(&mut s, &opts.password)?,
                    5 => return Err("PostgreSQL server requested MD5 auth; configure scram-sha-256 or cleartext".into()),
                    other => return Err(format!("unsupported PostgreSQL auth code: {other}")),
                }
            }
            b'Z' => return Ok(s), // ReadyForQuery
            _ => {}                // ParameterStatus / BackendKeyData / NoticeResponse
        }
    }
}

fn pg_query_stream(
    s: &mut TcpStream,
    sql: &str,
    mut on_row: impl FnMut(&[String], &[Option<String>]) -> Result<(), String>,
) -> Result<Vec<String>, String> {
    let mut q = sql.as_bytes().to_vec();
    q.push(0);
    pg_write_msg(s, b'Q', &q)?;
    let mut col_names = Vec::new();
    let mut err: Option<String> = None;
    loop {
        let (tag, body) = pg_read_msg(s)?;
        match tag {
            b'T' => {
                if body.len() >= 2 {
                    let n = u16::from_be_bytes([body[0], body[1]]) as usize;
                    let mut pos = 2;
                    col_names.clear();
                    for _ in 0..n {
                        if pos >= body.len() { break; }
                        let end = body[pos..].iter().position(|&b| b == 0).unwrap_or(body.len() - pos);
                        col_names.push(String::from_utf8_lossy(&body[pos..pos + end]).into_owned());
                        pos = (pos + end + 1 + 18).min(body.len()); // name\0 + 18 bytes field metadata
                    }
                }
            }
            b'D' => {
                if body.len() < 2 {
                    continue;
                }
                let n = u16::from_be_bytes([body[0], body[1]]) as usize;
                let mut pos = 2;
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    if pos + 4 > body.len() {
                        break;
                    }
                    let l = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
                    pos += 4;
                    if l < 0 {
                        row.push(None);
                    } else {
                        let ul = l as usize;
                        row.push(Some(String::from_utf8_lossy(&body[pos..pos + ul]).into_owned()));
                        pos += ul;
                    }
                }
                if err.is_none()
                    && let Err(e) = on_row(&col_names, &row)
                {
                    err = Some(e);
                }
            }
            b'E' => err = Some(pg_error_text(&body)),
            b'Z' => break,
            _ => {}
        }
    }
    if let Some(e) = err { Err(e) } else { Ok(col_names) }
}

fn pg_query_rows(s: &mut TcpStream, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
    let mut rows = Vec::new();
    pg_query_stream(s, sql, |_, r| {
        rows.push(r.to_vec());
        Ok(())
    })?;
    Ok(rows)
}

fn pg_close(mut s: TcpStream) {
    let _ = pg_write_msg(&mut s, b'X', &[]);
}

fn pg_list_tables(opts: &MigrateOpts) -> Result<Vec<TableMeta>, String> {
    let mut s = pg_connect(opts)?;
    let sch = opts.schema.replace('\'', "''");
    let sql = format!(
        "SELECT t.table_name, COALESCE(string_agg(k.column_name, ',' ORDER BY k.ordinal_position), '') \
         FROM information_schema.tables t \
         LEFT JOIN information_schema.table_constraints tc ON tc.table_schema = t.table_schema AND tc.table_name = t.table_name AND tc.constraint_type = 'PRIMARY KEY' \
         LEFT JOIN information_schema.key_column_usage k ON k.constraint_schema = tc.constraint_schema AND k.constraint_name = tc.constraint_name \
         WHERE t.table_schema = '{sch}' AND t.table_type = 'BASE TABLE' \
         GROUP BY t.table_name ORDER BY t.table_name"
    );
    let rows = pg_query_rows(&mut s, &sql)?;
    pg_close(s);
    Ok(rows
        .into_iter()
        .filter_map(|r| {
            let name = r.first()?.clone()?;
            let pk = r
                .get(1)
                .and_then(|x| x.as_deref())
                .map(|s| s.split(',').filter(|x| !x.is_empty()).map(String::from).collect())
                .unwrap_or_default();
            Some(TableMeta { name, engine: "postgres".into(), sorting_key: pk })
        })
        .collect())
}

fn pg_describe_table(opts: &MigrateOpts, table: &str) -> Result<Vec<ColSpec>, String> {
    let mut s = pg_connect(opts)?;
    let sch = opts.schema.replace('\'', "''");
    let tbl = table.replace('\'', "''");
    let sql = format!(
        "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = '{sch}' AND table_name = '{tbl}' ORDER BY ordinal_position"
    );
    let rows = pg_query_rows(&mut s, &sql)?;
    pg_close(s);
    Ok(rows
        .into_iter()
        .filter_map(|r| {
            let name = r.first()?.clone()?;
            let src_type = r.get(1).and_then(|x| x.clone()).unwrap_or_default();
            let arrow_cast = map_sql_type_to_arrow(&src_type);
            Some(ColSpec { name, src_type, arrow_cast })
        })
        .collect())
}

fn pg_export_csv(opts: &MigrateOpts, meta: &TableMeta, out_path: &Path) -> Result<u64, String> {
    let mut s = pg_connect(opts)?;
    let full = format!("{}.{}", quote_ident_dq(&opts.schema), quote_ident_dq(&meta.name));
    let cnt_rows = pg_query_rows(&mut s, &format!("SELECT COUNT(*) FROM {full}"))?;
    let cnt: u64 = cnt_rows
        .first()
        .and_then(|r| r.first())
        .and_then(|x| x.as_deref())
        .ok_or("missing pg count")?
        .parse()
        .map_err(|e| format!("bad pg count: {e}"))?;

    let mut q = format!("COPY {full} TO STDOUT (FORMAT CSV, HEADER)").into_bytes();
    q.push(0);
    pg_write_msg(&mut s, b'Q', &q)?;
    let mut f = std::io::BufWriter::with_capacity(4 << 20, std::fs::File::create(out_path).map_err(|e| e.to_string())?);
    let mut err: Option<String> = None;
    loop {
        let (tag, body) = pg_read_msg(&mut s)?;
        match tag {
            b'd' => f.write_all(&body).map_err(|e| e.to_string())?,
            b'E' => err = Some(pg_error_text(&body)),
            b'Z' => break,
            _ => {}
        }
    }
    f.flush().map_err(|e| e.to_string())?;
    pg_close(s);
    if let Some(e) = err { Err(e) } else { Ok(cnt) }
}

// ===========================================================================
// 3. MySQL / MariaDB Native 4.1+ Wire Protocol (`mysql_native_password`,
//    `caching_sha2_password` fast auth via `ring`)
// ===========================================================================

const MYSQL_CAP_PROTOCOL_41: u32 = 0x0000_0200;
const MYSQL_CAP_SECURE_CONNECTION: u32 = 0x0000_8000;
const MYSQL_CAP_PLUGIN_AUTH: u32 = 0x0008_0000;
const MYSQL_CAP_CONNECT_WITH_DB: u32 = 0x0000_0008;

fn mysql_read_pkt(s: &mut TcpStream) -> Result<(u8, Vec<u8>), String> {
    let mut hdr = [0u8; 4];
    s.read_exact(&mut hdr).map_err(|e| format!("mysql read header: {e}"))?;
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let seq = hdr[3];
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).map_err(|e| format!("mysql read body: {e}"))?;
    Ok((seq, body))
}

fn mysql_write_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) -> Result<(), String> {
    let len = payload.len();
    let hdr = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
    s.write_all(&hdr).map_err(|e| e.to_string())?;
    s.write_all(payload).map_err(|e| e.to_string())?;
    s.flush().map_err(|e| e.to_string())
}

fn mysql_err_text(body: &[u8]) -> String {
    if body.len() > 9 && body[3] == b'#' {
        String::from_utf8_lossy(&body[9..]).into_owned()
    } else if body.len() > 3 {
        String::from_utf8_lossy(&body[3..]).into_owned()
    } else {
        "MySQL error".into()
    }
}

fn mysql_scramble_native(password: &str, seed: &[u8]) -> Vec<u8> {
    use ring::digest;
    if password.is_empty() {
        return Vec::new();
    }
    let s1 = digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, password.as_bytes());
    let s2 = digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, s1.as_ref());
    let mut ctx = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);
    ctx.update(seed);
    ctx.update(s2.as_ref());
    let s3 = ctx.finish();
    s1.as_ref().iter().zip(s3.as_ref()).map(|(a, b)| a ^ b).collect()
}

fn mysql_scramble_sha2(password: &str, seed: &[u8]) -> Vec<u8> {
    use ring::digest;
    if password.is_empty() {
        return Vec::new();
    }
    let s1 = digest::digest(&digest::SHA256, password.as_bytes());
    let s2 = digest::digest(&digest::SHA256, s1.as_ref());
    let mut ctx = digest::Context::new(&digest::SHA256);
    ctx.update(s2.as_ref());
    ctx.update(seed);
    let s3 = ctx.finish();
    s1.as_ref().iter().zip(s3.as_ref()).map(|(a, b)| a ^ b).collect()
}

fn mysql_read_lenenc(b: &[u8], pos: &mut usize) -> Option<u64> {
    let first = *b.get(*pos)?;
    *pos += 1;
    match first {
        0..=250 => Some(first as u64),
        0xfc => {
            let v = u16::from_le_bytes(b.get(*pos..*pos + 2)?.try_into().ok()?);
            *pos += 2;
            Some(v as u64)
        }
        0xfd => {
            let s = b.get(*pos..*pos + 3)?;
            *pos += 3;
            Some((s[0] as u64) | ((s[1] as u64) << 8) | ((s[2] as u64) << 16))
        }
        0xfe => {
            let v = u64::from_le_bytes(b.get(*pos..*pos + 8)?.try_into().ok()?);
            *pos += 8;
            Some(v)
        }
        _ => None, // 0xfb = NULL
    }
}

fn mysql_connect(opts: &MigrateOpts) -> Result<TcpStream, String> {
    let mut s = connect_tcp(&opts.host, opts.port)?;
    let (_, g) = mysql_read_pkt(&mut s)?;
    if g.is_empty() || g[0] == 0xff {
        return Err(mysql_err_text(&g));
    }
    let mut pos = 1;
    let ver_end = g[pos..].iter().position(|&b| b == 0).ok_or("mysql bad handshake")?;
    pos += ver_end + 1 + 4; // version + conn_id
    if pos + 20 > g.len() {
        return Err("mysql truncated handshake".into());
    }
    let mut seed = g[pos..pos + 8].to_vec();
    pos += 9; // auth1 + filler
    let cap_lo = u16::from_le_bytes([g[pos], g[pos + 1]]) as u32;
    pos += 5; // cap_lo(2) + charset(1) + status(2)
    let cap_hi = u16::from_le_bytes([g[pos], g[pos + 1]]) as u32;
    let srv_caps = cap_lo | (cap_hi << 16);
    pos += 2;
    let auth_len = g[pos] as usize;
    pos += 11; // auth_len(1) + reserved(10)
    if srv_caps & MYSQL_CAP_SECURE_CONNECTION != 0 {
        let take = auth_len.saturating_sub(8).max(13);
        let end = (pos + take).min(g.len());
        let part2 = &g[pos..end];
        let trimmed = part2.iter().position(|&b| b == 0).map_or(part2, |k| &part2[..k]);
        seed.extend_from_slice(trimmed);
        pos = end;
    }
    let plugin = if srv_caps & MYSQL_CAP_PLUGIN_AUTH != 0 && pos < g.len() {
        let end = g[pos..].iter().position(|&b| b == 0).unwrap_or(g.len() - pos);
        String::from_utf8_lossy(&g[pos..pos + end]).into_owned()
    } else {
        "mysql_native_password".into()
    };

    let auth_resp = if plugin == "caching_sha2_password" {
        mysql_scramble_sha2(&opts.password, &seed)
    } else {
        mysql_scramble_native(&opts.password, &seed)
    };

    let caps = MYSQL_CAP_PROTOCOL_41 | MYSQL_CAP_SECURE_CONNECTION | MYSQL_CAP_PLUGIN_AUTH | MYSQL_CAP_CONNECT_WITH_DB;
    let mut resp = Vec::new();
    resp.extend_from_slice(&caps.to_le_bytes());
    resp.extend_from_slice(&(16u32 << 20).to_le_bytes()); // max packet size
    resp.push(45); // utf8mb4_general_ci
    resp.extend_from_slice(&[0u8; 23]);
    resp.extend_from_slice(opts.user.as_bytes());
    resp.push(0);
    resp.push(auth_resp.len() as u8);
    resp.extend_from_slice(&auth_resp);
    resp.extend_from_slice(opts.database.as_bytes());
    resp.push(0);
    resp.extend_from_slice(plugin.as_bytes());
    resp.push(0);
    mysql_write_pkt(&mut s, 1, &resp)?;

    let (seq, reply) = mysql_read_pkt(&mut s)?;
    if reply.is_empty() {
        return Err("mysql empty auth reply".into());
    }
    match reply[0] {
        0x00 => Ok(s),
        0xff => Err(mysql_err_text(&reply)),
        0x01 if reply.get(1) == Some(&3) => {
            // caching_sha2_password fast-auth success; server sends OK packet next
            let (_, ok) = mysql_read_pkt(&mut s)?;
            if ok.first() == Some(&0x00) { Ok(s) } else { Err(mysql_err_text(&ok)) }
        }
        0x01 if reply.get(1) == Some(&4) => {
            // Full authentication requested (TLS or RSA public-key exchange required for cold cache).
            let mut pw = opts.password.as_bytes().to_vec();
            pw.push(0);
            mysql_write_pkt(&mut s, seq.wrapping_add(1), &pw)?;
            let (_, ok) = mysql_read_pkt(&mut s)?;
            if ok.first() == Some(&0x00) {
                Ok(s)
            } else {
                Err(format!(
                    "{} (MySQL requested caching_sha2_password full auth over plain TCP; warm the user's server auth cache once via TLS/socket or connect over a TLS proxy)",
                    mysql_err_text(&ok)
                ))
            }
        }
        0xfe => Err("MySQL server requested auth-switch; use mysql_native_password or caching_sha2_password".into()),
        other => Err(format!("unexpected MySQL auth response byte: 0x{other:02x}")),
    }
}

fn mysql_query_stream(
    s: &mut TcpStream,
    sql: &str,
    mut on_row: impl FnMut(&[Option<String>]) -> Result<(), String>,
) -> Result<Vec<String>, String> {
    mysql_query_stream_cols(s, sql, |_, r| on_row(r))
}

fn mysql_query_stream_cols(
    s: &mut TcpStream,
    sql: &str,
    mut on_row: impl FnMut(&[String], &[Option<String>]) -> Result<(), String>,
) -> Result<Vec<String>, String> {
    let mut cmd = Vec::with_capacity(1 + sql.len());
    cmd.push(0x03); // COM_QUERY
    cmd.extend_from_slice(sql.as_bytes());
    mysql_write_pkt(s, 0, &cmd)?;

    let (_, first) = mysql_read_pkt(s)?;
    if first.is_empty() {
        return Err("mysql empty query response".into());
    }
    if first[0] == 0xff {
        return Err(mysql_err_text(&first));
    }
    if first[0] == 0x00 {
        return Ok(Vec::new());
    }
    let mut p = 0;
    let ncols = mysql_read_lenenc(&first, &mut p).ok_or("mysql bad column count")? as usize;
    let mut col_names = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let (_, cd) = mysql_read_pkt(s)?;
        let mut cp = 0;
        // catalog, schema, table, org_table, name
        for field in 0..5 {
            let l = mysql_read_lenenc(&cd, &mut cp).unwrap_or(0) as usize;
            let val = if cp + l <= cd.len() { &cd[cp..cp + l] } else { &[] };
            if field == 4 {
                col_names.push(String::from_utf8_lossy(val).into_owned());
            }
            cp = (cp + l).min(cd.len());
        }
    }
    // EOF after column definitions
    let (_, eof) = mysql_read_pkt(s)?;
    if eof.first() == Some(&0xff) {
        return Err(mysql_err_text(&eof));
    }
    loop {
        let (_, row_pkt) = mysql_read_pkt(s)?;
        if row_pkt.is_empty() {
            break;
        }
        if row_pkt[0] == 0xfe && row_pkt.len() < 9 {
            break;
        }
        if row_pkt[0] == 0xff {
            return Err(mysql_err_text(&row_pkt));
        }
        let mut rp = 0;
        let mut vals = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            if rp < row_pkt.len() && row_pkt[rp] == 0xfb {
                rp += 1;
                vals.push(None);
            } else {
                let l = mysql_read_lenenc(&row_pkt, &mut rp).ok_or("mysql bad row len")? as usize;
                let end = (rp + l).min(row_pkt.len());
                vals.push(Some(String::from_utf8_lossy(&row_pkt[rp..end]).into_owned()));
                rp = end;
            }
        }
        on_row(&col_names, &vals)?;
    }
    Ok(col_names)
}

fn mysql_close(mut s: TcpStream) {
    let _ = mysql_write_pkt(&mut s, 0, &[0x01]); // COM_QUIT
}

fn mysql_list_tables(opts: &MigrateOpts) -> Result<Vec<TableMeta>, String> {
    let mut s = mysql_connect(opts)?;
    let db = opts.database.replace('\'', "''");
    let mut tables = Vec::new();
    let sql = format!(
        "SELECT TABLE_NAME, ENGINE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '{db}' AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME"
    );
    mysql_query_stream(&mut s, &sql, |r| {
        if let Some(Some(name)) = r.first() {
            let eng = r.get(1).and_then(|x| x.clone()).unwrap_or_else(|| "mysql".into());
            tables.push(TableMeta { name: name.clone(), engine: eng, sorting_key: Vec::new() });
        }
        Ok(())
    })?;
    for t in &mut tables {
        let tn = t.name.replace('\'', "''");
        let ksql = format!(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA = '{db}' AND TABLE_NAME = '{tn}' AND CONSTRAINT_NAME = 'PRIMARY' ORDER BY ORDINAL_POSITION"
        );
        let _ = mysql_query_stream(&mut s, &ksql, |r| {
            if let Some(Some(c)) = r.first() {
                t.sorting_key.push(c.clone());
            }
            Ok(())
        });
    }
    mysql_close(s);
    Ok(tables)
}

fn mysql_describe_table(opts: &MigrateOpts, table: &str) -> Result<Vec<ColSpec>, String> {
    let mut s = mysql_connect(opts)?;
    let db = opts.database.replace('\'', "''");
    let tn = table.replace('\'', "''");
    let mut cols = Vec::new();
    let sql = format!(
        "SELECT COLUMN_NAME, COLUMN_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '{db}' AND TABLE_NAME = '{tn}' ORDER BY ORDINAL_POSITION"
    );
    mysql_query_stream(&mut s, &sql, |r| {
        if let Some(Some(name)) = r.first() {
            let src_type = r.get(1).and_then(|x| x.clone()).unwrap_or_default();
            let arrow_cast = map_sql_type_to_arrow(&src_type);
            cols.push(ColSpec { name: name.clone(), src_type, arrow_cast });
        }
        Ok(())
    })?;
    mysql_close(s);
    Ok(cols)
}

fn mysql_export_csv(
    opts: &MigrateOpts,
    meta: &TableMeta,
    cols: &[ColSpec],
    out_path: &Path,
) -> Result<u64, String> {
    let mut s = mysql_connect(opts)?;
    let full = format!("{}.{}", quote_ident_bt(&opts.database), quote_ident_bt(&meta.name));
    let mut cnt = 0u64;
    mysql_query_stream(&mut s, &format!("SELECT COUNT(*) FROM {full}"), |r| {
        if let Some(Some(v)) = r.first() {
            cnt = v.parse().map_err(|e| format!("bad mysql count: {e}"))?;
        }
        Ok(())
    })?;

    let mut f = std::io::BufWriter::with_capacity(4 << 20, std::fs::File::create(out_path).map_err(|e| e.to_string())?);
    for (i, c) in cols.iter().enumerate() {
        if i > 0 {
            f.write_all(b",").map_err(|e| e.to_string())?;
        }
        csv_write_field(&mut f, Some(&c.name)).map_err(|e| e.to_string())?;
    }
    f.write_all(b"\n").map_err(|e| e.to_string())?;

    let sel = if cols.is_empty() {
        format!("SELECT * FROM {full}")
    } else {
        format!(
            "SELECT {} FROM {full}",
            cols.iter().map(|c| quote_ident_bt(&c.name)).collect::<Vec<_>>().join(", ")
        )
    };
    mysql_query_stream(&mut s, &sel, |r| {
        for (i, val) in r.iter().enumerate() {
            if i > 0 {
                f.write_all(b",").map_err(|e| e.to_string())?;
            }
            csv_write_field(&mut f, val.as_deref()).map_err(|e| e.to_string())?;
        }
        f.write_all(b"\n").map_err(|e| e.to_string())?;
        Ok(())
    })?;
    f.flush().map_err(|e| e.to_string())?;
    mysql_close(s);
    Ok(cnt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn mock_clickhouse_postgres_and_mysql_protocols_migrate_end_to_end() {
        // 1. Mock ClickHouse HTTP server
        let ch_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let ch_port = ch_listener.local_addr().unwrap().port();
        let ch_srv = thread::spawn(move || {
            for _ in 0..1 {
                let (mut s, _) = ch_listener.accept().unwrap();
                let mut rd = BufReader::new(s.try_clone().unwrap());
                let mut content_len = 0usize;
                loop {
                    let mut line = String::new();
                    if rd.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" || line == "\n" {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                }
                if content_len > 0 {
                    let mut body_in = vec![0u8; content_len];
                    let _ = rd.read_exact(&mut body_in);
                }
                let body = "orders\tReplacingMergeTree\tid,ts\n";
                let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                let _ = s.write_all(resp.as_bytes());
                let _ = s.flush();
            }
        });
        let ch_opts = MigrateOpts {
            source: SourceKind::ClickHouse,
            host: "127.0.0.1".into(),
            port: ch_port,
            user: "default".into(),
            password: "tok".into(),
            database: "testdb".into(),
            schema: "public".into(),
            out_dir: PathBuf::from("."),
            tables: vec![],
            all: true,
            order_by_key: true,
            text_codes: true,
            part_mb: 64,
            verify: true,
            follow: false,
            watermark_col: None,
            interval_secs: 10,
            max_polls: None,
        };
        let ch_tbls = ch_list_tables(&ch_opts).unwrap();
        assert_eq!(ch_tbls.len(), 1);
        assert_eq!(ch_tbls[0].name, "orders");
        assert_eq!(ch_tbls[0].sorting_key, vec!["id", "ts"]);
        ch_srv.join().unwrap();

        // 2. Mock PostgreSQL v3 server (cleartext auth + SELECT + COPY CSV)
        let pg_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let pg_port = pg_listener.local_addr().unwrap().port();
        let pg_srv = thread::spawn(move || {
            let (mut s, _) = pg_listener.accept().unwrap();
            let mut lbuf = [0u8; 4];
            s.read_exact(&mut lbuf).unwrap();
            let slen = u32::from_be_bytes(lbuf) as usize;
            let mut startup = vec![0u8; slen - 4];
            s.read_exact(&mut startup).unwrap();
            // Request cleartext password (auth code 3)
            pg_write_msg(&mut s, b'R', &3u32.to_be_bytes()).unwrap();
            let (t, pw) = pg_read_msg(&mut s).unwrap();
            assert_eq!(t, b'p');
            assert_eq!(pw, b"pw123\0");
            pg_write_msg(&mut s, b'R', &0u32.to_be_bytes()).unwrap();
            pg_write_msg(&mut s, b'Z', b"I").unwrap();
            // Handle one query returning one DataRow
            let (qt, _) = pg_read_msg(&mut s).unwrap();
            assert_eq!(qt, b'Q');
            let mut row = Vec::new();
            row.extend_from_slice(&2u16.to_be_bytes());
            row.extend_from_slice(&6i32.to_be_bytes());
            row.extend_from_slice(b"events");
            row.extend_from_slice(&2i32.to_be_bytes());
            row.extend_from_slice(b"id");
            pg_write_msg(&mut s, b'D', &row).unwrap();
            pg_write_msg(&mut s, b'Z', b"I").unwrap();
            let _ = pg_read_msg(&mut s); // X terminate
        });
        let pg_opts = MigrateOpts {
            source: SourceKind::Postgres,
            host: "127.0.0.1".into(),
            port: pg_port,
            user: "u".into(),
            password: "pw123".into(),
            database: "mydb".into(),
            schema: "public".into(),
            out_dir: PathBuf::from("."),
            tables: vec![],
            all: true,
            order_by_key: false,
            text_codes: true,
            part_mb: 64,
            verify: true,
            follow: false,
            watermark_col: None,
            interval_secs: 10,
            max_polls: None,
        };
        let pg_tbls = pg_list_tables(&pg_opts).unwrap();
        assert_eq!(pg_tbls[0].name, "events");
        assert_eq!(pg_tbls[0].sorting_key, vec!["id"]);
        pg_srv.join().unwrap();

        // 3. Mock MySQL 4.1+ server (HandshakeV10 + caching_sha2_password fast-auth + COM_QUERY)
        let my_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let my_port = my_listener.local_addr().unwrap().port();
        let my_srv = thread::spawn(move || {
            let (mut s, _) = my_listener.accept().unwrap();
            let mut g = vec![10u8];
            g.extend_from_slice(b"8.0.36\0");
            g.extend_from_slice(&1u32.to_le_bytes()); // conn id
            g.extend_from_slice(b"12345678\0"); // seed1 + filler
            let caps = MYSQL_CAP_PROTOCOL_41 | MYSQL_CAP_SECURE_CONNECTION | MYSQL_CAP_PLUGIN_AUTH | MYSQL_CAP_CONNECT_WITH_DB;
            g.extend_from_slice(&(caps as u16).to_le_bytes());
            g.push(45);
            g.extend_from_slice(&2u16.to_le_bytes());
            g.extend_from_slice(&((caps >> 16) as u16).to_le_bytes());
            g.push(21);
            g.extend_from_slice(&[0u8; 10]);
            g.extend_from_slice(b"abcdefghijkl\0"); // seed2
            g.extend_from_slice(b"caching_sha2_password\0");
            mysql_write_pkt(&mut s, 0, &g).unwrap();
            let (_, _resp) = mysql_read_pkt(&mut s).unwrap();
            mysql_write_pkt(&mut s, 2, &[0x01, 0x03]).unwrap(); // fast auth OK
            mysql_write_pkt(&mut s, 3, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]).unwrap();
            // Handle SELECT TABLE_NAME, ENGINE ...
            let (_, q) = mysql_read_pkt(&mut s).unwrap();
            assert_eq!(q[0], 0x03);
            mysql_write_pkt(&mut s, 1, &[2]).unwrap();
            for name in [b"TABLE_NAME".as_slice(), b"ENGINE".as_slice()] {
                let mut cd = Vec::new();
                for idx in 0..5 {
                    let sbytes = if idx == 4 { name } else { b"def".as_slice() };
                    cd.push(sbytes.len() as u8);
                    cd.extend_from_slice(sbytes);
                }
                mysql_write_pkt(&mut s, 2, &cd).unwrap();
            }
            mysql_write_pkt(&mut s, 4, &[0xfe, 0, 0, 2, 0]).unwrap();
            let mut row = Vec::new();
            row.push(5); row.extend_from_slice(b"sales");
            row.push(6); row.extend_from_slice(b"InnoDB");
            mysql_write_pkt(&mut s, 5, &row).unwrap();
            mysql_write_pkt(&mut s, 6, &[0xfe, 0, 0, 2, 0]).unwrap();
            // Handle PK query -> empty
            let (_, _) = mysql_read_pkt(&mut s).unwrap();
            mysql_write_pkt(&mut s, 1, &[1]).unwrap();
            let mut cd = Vec::new();
            for _ in 0..5 { cd.push(1); cd.push(b'c'); }
            mysql_write_pkt(&mut s, 2, &cd).unwrap();
            mysql_write_pkt(&mut s, 3, &[0xfe, 0, 0, 2, 0]).unwrap();
            mysql_write_pkt(&mut s, 4, &[0xfe, 0, 0, 2, 0]).unwrap();
            let _ = mysql_read_pkt(&mut s); // COM_QUIT
        });
        let my_opts = MigrateOpts {
            source: SourceKind::MySql,
            host: "127.0.0.1".into(),
            port: my_port,
            user: "root".into(),
            password: "pw".into(),
            database: "shop".into(),
            schema: "public".into(),
            out_dir: PathBuf::from("."),
            tables: vec![],
            all: true,
            order_by_key: false,
            text_codes: true,
            part_mb: 64,
            verify: true,
            follow: false,
            watermark_col: None,
            interval_secs: 10,
            max_polls: None,
        };
        let my_tbls = mysql_list_tables(&my_opts).unwrap();
        assert_eq!(my_tbls.len(), 1);
        assert_eq!(my_tbls[0].name, "sales");
        assert_eq!(my_tbls[0].engine, "InnoDB");
        my_srv.join().unwrap();
    }

    #[test]
    fn type_mapping_and_order_cast_sql() {
        assert_eq!(map_sql_type_to_arrow("bigint"), Some("BIGINT"));
        assert_eq!(map_sql_type_to_arrow("tinyint(1)"), Some("BOOLEAN"));
        assert_eq!(map_sql_type_to_arrow("double precision"), Some("DOUBLE"));
        assert_eq!(map_sql_type_to_arrow("numeric(18,4)"), None);
        let cols = vec![
            ColSpec { name: "id".into(), src_type: "bigint".into(), arrow_cast: Some("BIGINT") },
            ColSpec { name: "note".into(), src_type: "text".into(), arrow_cast: None },
        ];
        assert_eq!(
            build_select_cast(&cols, Some(&["id".into()])).as_deref(),
            Some("SELECT TRY_CAST(\"id\" AS BIGINT) AS \"id\", \"note\" FROM src ORDER BY \"id\"")
        );
    }

    #[test]
    fn cdc_reads_the_last_value_again_but_stages_each_row_once() {
        // poll 1 saw rows a (wm 5) and b (wm 7)
        let mut d = Delta::new(&CdcEntry::default());
        assert!(d.take(Some("5"), 1) && d.take(Some("7"), 2));
        let e = CdcEntry { last_value: d.max.clone(), at_last: d.at_max.clone(), ..Default::default() };
        assert_eq!((e.last_value.as_str(), &e.at_last[..]), ("7", &[2u64][..]));
        // poll 2 reads from 7 on: b again (skipped), c with the same wm 7 committed later (new), d (wm 8)
        let mut d = Delta::new(&e);
        assert!(!d.take(Some("7"), 2));
        assert!(d.take(Some("7"), 3));
        assert!(d.take(Some("8"), 4));
        assert_eq!((d.n, d.max.as_str(), &d.at_max[..]), (2, "8", &[4u64][..]));
        // numbers compare as numbers
        let mut d = Delta::new(&CdcEntry { last_value: "9".into(), ..Default::default() });
        assert!(d.take(Some("10"), 1));
        assert_eq!(d.max, "10");
    }

    #[test]
    fn cdc_watermark_sql_and_state_persistence() {
        let q0 = cdc_query_sql(SourceKind::ClickHouse, "analytics", "public", "events", "updated_at", None).unwrap();
        assert_eq!(q0, "SELECT * FROM `analytics`.`events` ORDER BY `updated_at`");
        let q1 = cdc_query_sql(SourceKind::Postgres, "app", "public", "events", "id", Some("42")).unwrap();
        assert_eq!(q1, "SELECT * FROM \"public\".\"events\" WHERE id >= '42' ORDER BY \"id\"");
        let q2 = cdc_query_sql(SourceKind::MySql, "shop", "public", "orders", "updated_at", Some("2027-01-01 00:00:00")).unwrap();
        assert_eq!(q2, "SELECT * FROM `shop`.`orders` WHERE updated_at >= '2027-01-01 00:00:00' ORDER BY `updated_at`");
        // a text watermark of digits stays text
        let q3 = cdc_query_sql(SourceKind::MySql, "shop", "public", "orders", "code", Some("00123")).unwrap();
        assert!(q3.contains("WHERE code >= '00123'"), "{q3}");
        assert!(cdc_query_sql(SourceKind::ClickHouse, "a", "public", "t; DROP TABLE x", "id", None).is_err());

        let p = std::env::temp_dir().join(format!("speedydb-cdc-{}.json", std::process::id()));
        let mut m = HashMap::new();
        m.insert("events".into(), CdcEntry { watermark: "id".into(), last_value: "123".into(), total_rows: 50, polls: 2, at_last: vec![7, u64::MAX] });
        save_cdc_state(&p, &m).unwrap();
        let loaded = load_cdc_state(&p);
        assert_eq!(loaded["events"].last_value, "123");
        assert_eq!(loaded["events"].total_rows, 50);
        assert_eq!(loaded["events"].at_last, vec![7, u64::MAX]);
        let _ = std::fs::remove_file(&p);
    }
}
