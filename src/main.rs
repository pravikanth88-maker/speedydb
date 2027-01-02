#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod audit;
mod backup;
mod catalog;
mod ch_http;
mod copy;
mod fault;
mod encoding;
mod format;
mod gtable;
#[cfg(feature = "gpu")]
mod gpu;
mod hw;
mod mcp;
mod metrics;
mod migrate;
mod mirror;
mod net;
mod pgwire;
mod plpg;
mod repl;
mod rows;
mod server;
mod spb;
mod sql;
mod storage;
mod tune;

use std::path::Path;
use std::time::Instant;

fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// `--table name=path` flags (repeatable) and `--table-dir <dir>` (registers every table
/// subdirectory containing `.spb`, `.vortex`, `.parquet`, or `.csv` files under its folder name).
fn table_flags(args: &[String]) -> Result<Vec<(String, std::path::PathBuf)>, String> {
    let mut out = Vec::new();
    for w in args.windows(2) {
        if w[0] == "--table" {
            let (name, path) = w[1].split_once('=').ok_or("--table expects name=path")?;
            let ok = !name.is_empty()
                && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                && !name.starts_with(|c: char| c.is_ascii_digit());
            if !ok {
                return Err(format!("--table name {name:?}: use letters, digits and _"));
            }
            out.push((name.to_string(), std::path::PathBuf::from(path)));
        } else if w[0] == "--table-dir" {
            let root = std::path::Path::new(&w[1]);
            let rd = std::fs::read_dir(root).map_err(|e| format!("--table-dir {}: {e}", root.display()))?;
            let mut entries: Vec<_> = rd.flatten().collect();
            entries.sort_by_key(|e| e.file_name());
            for e in entries {
                let p = e.path();
                if !p.is_dir() {
                    continue;
                }
                let name = e.file_name().to_string_lossy().to_string();
                let ok = !name.is_empty()
                    && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    && !name.starts_with(|c: char| c.is_ascii_digit());
                if ok && !out.iter().any(|x| x.0 == name) {
                    out.push((name, p));
                }
            }
        }
    }
    Ok(out)
}

#[cfg(feature = "vortex")]
fn register_tables(engine: &sql::SqlEngine, args: &[String]) -> Result<(), String> {
    let flags = table_flags(args)?;
    let quiet = flags.len() > 20;
    let mut mounted = 0usize;
    for (name, path) in &flags {
        if sql::files::detect_kind(path).is_err() {
            continue;
        }
        let kind = engine.register_files(name, path)?;
        // Record real SPB footer rows + on-disk bytes for ClickHouse `system.tables`.
        if kind == sql::files::FileKind::Spb && path.is_dir() {
            let bytes: u64 = std::fs::read_dir(path)
                .into_iter()
                .flatten()
                .flatten()
                .filter_map(|e| e.metadata().ok().map(|m| m.len()))
                .sum();
            let rows = spb::table::part_paths(path)
                .and_then(|ps| spb::table::SpbTable::open_in(Some(path), &ps))
                .map(|t| t.rows())
                .unwrap_or(0);
            ch_http::record_table_stats(name, rows, bytes);
        }
        mounted += 1;
        if !quiet {
            eprintln!("table {name}: {} ({kind:?})", path.display());
        }
    }
    if quiet {
        eprintln!("mounted {mounted} table(s) from --table / --table-dir");
    }
    Ok(())
}

#[cfg(not(feature = "vortex"))]
fn register_tables(_engine: &sql::SqlEngine, args: &[String]) -> Result<(), String> {
    if table_flags(args)?.is_empty() { Ok(()) } else { Err("--table needs a build with the `vortex` feature".into()) }
}

/// `speedydb import <in.parquet|in.csv|dir> <out_dir> [--select "<SQL over src>"] [--part-mb 256]`
/// Converts any table to a directory of parts (SPB; Vortex for column types SPB lacks) with
/// bounded memory.
#[cfg(feature = "vortex")]
fn run_import(args: &[String]) -> Result<(), String> {
    if args.len() < 2 {
        return Err("usage: speedydb import <in.parquet|in.csv|dir> <out_dir> [--select \"<SQL over src>\"] [--part-mb 256] [--no-text-codes] [--format spb|vortex]".into());
    }
    let flag = |f: &str| args.windows(2).find(|w| w[0] == f).map(|w| w[1].clone());
    let part_mb = match flag("--part-mb") {
        Some(v) => v.parse::<usize>().map_err(|e| format!("bad --part-mb: {e}"))?,
        None => 256,
    };
    let select = flag("--select");
    // the part format: --format, else SPEEDYDB_IMPORT_FORMAT, else SPB where it stores every
    // column. An existing table given as input is converted: `speedydb import old new` rewrites a
    // Vortex table as SPB (the old one stays).
    let format = match flag("--format").as_deref() {
        None => sql::files::import_format(),
        Some("spb") => Some(sql::files::FileKind::Spb),
        Some("vortex") => Some(sql::files::FileKind::Vortex),
        Some(f) => return Err(format!("bad --format {f}: spb or vortex")),
    };
    let codes = !args.iter().any(|a| a == "--no-text-codes") && !std::env::var("SPEEDYDB_IMPORT_CODES").is_ok_and(|v| v == "off");
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| e.to_string())?;
    let rep = rt.block_on(sql::files::import_as(Path::new(&args[0]), Path::new(&args[1]), select.as_deref(), part_mb, codes, format))?;
    let peak = metrics::process_memory_mb().map(|(_, p)| p as i64).unwrap_or(-1);
    println!(
        "{{\"op\":\"import\",\"input\":{},\"output\":{},\"rows\":{},\"parts\":{},\"bytes\":{},\"part_mb\":{part_mb},\"ms\":{:.1},\"peak_rss_mb\":{peak}}}",
        json_str(&args[0]), json_str(&args[1]), rep.rows, rep.parts, rep.bytes, rep.ms
    );
    Ok(())
}

/// Most memory SQL operators (hash tables, sorts) may hold: `SPEEDYDB_SQL_MEMORY_MB`, else
/// the process budget (`SPEEDYDB_MEMORY_MB`, default 75% of RAM), shared with folds, merges and
/// the index cache, minus the part kept for background work. Large GROUP BYs spill past it (a
/// small fixed cap made ClickBench Q33-35 3x slower, so the default is the whole budget).
fn sql_memory_mb() -> Option<usize> {
    std::env::var("SPEEDYDB_SQL_MEMORY_MB").ok().and_then(|v| v.parse().ok())
}

/// `file` is a .spdb opened as general table `t` (imported once next to it, see
/// `GTable::table_dir_for_spdb`), or `-` for none; `--table name=path` and `--gtable` add more.
fn open_sql_engine(file: &str, args: &[String]) -> Result<sql::SqlEngine, String> {
    let engine = sql::SqlEngine::new(sql_memory_mb())?;
    let mut gtables: Vec<String> = args.windows(2).filter(|w| w[0] == "--gtable").map(|w| w[1].clone()).collect();
    if file != "-" {
        let dir = gtable::GTable::table_dir_for_spdb(Path::new(file))?;
        gtables.insert(0, format!("t={}", dir.display()));
    }
    register_tables(&engine, args)?;
    // `--gtable name=DIR[;time=..;value=..;group=..]`: a general table (opened read-only in
    // effect: nothing is committed), so aggregates can be answered from its index.
    for a in &gtables {
        let (name, dir, spec, schema) = gtable::parse_table_arg(a)?;
        let spec = if spec.time.is_empty() && spec.bloom.is_empty() && spec.ngram.is_empty() { None } else { Some(spec) };
        let t = gtable::GTable::open(&name, &dir, spec, schema, true)?;
        eprintln!("general table {name}: {} rows, {} parts", t.snapshot().rows(), t.part_count());
        // --wait-skip: load or build its skip indexes before the queries (else in the background)
        if args.iter().any(|a| a == "--wait-skip") {
            let t0 = Instant::now();
            let mut n = 0;
            while t.build_skip()? {
                n += 1;
            }
            eprintln!("general table {name}: {n} skip indexes ready in {} ms", t0.elapsed().as_millis());
        }
        engine.register_provider(&name, std::sync::Arc::new(gtable::sql::GTableProvider { table: t }))?;
    }
    Ok(engine)
}

/// `speedydb mcp`: SpeedyDB for AI assistants (src/mcp.rs), over standard input and output.
fn run_mcp(args: &[String]) -> Result<(), String> {
    const USAGE: &str = "usage: speedydb mcp [--table name=path]... [--gtable name=DIR]...\n       speedydb mcp --url http://127.0.0.1:8080 --token-file <data dir>/speedydb.tokens   (a running server)";
    if args.is_empty() || args.len() % 2 == 1 || args.chunks(2).any(|a| !["--table", "--gtable", "--url", "--token-file"].contains(&a[0].as_str())) {
        return Err(USAGE.into());
    }
    let flag = |f: &str| args.windows(2).find(|w| w[0] == f).map(|w| w[1].clone());
    if let Some(url) = flag("--url") {
        let host = url.strip_prefix("http://").unwrap_or("").split(['/', ':']).next().unwrap_or("");
        if !["127.0.0.1", "localhost"].contains(&host) {
            return Err("--url is a server on this computer, http://127.0.0.1:<port>; for another computer give the assistant https://<server>:<port>/mcp itself".into());
        }
        let file = flag("--token-file").ok_or(USAGE)?;
        if !Path::new(&file).exists() {
            return Err(format!("no token file {file}"));
        }
        let auth = catalog::AuthConfig::load_or_create_token_file(Path::new(&file))?.0;
        let token = auth.token_of(catalog::Role::Reader).ok_or(format!("{file} has no reader token"))?;
        return mcp::over_stdio(|m| mcp::pass_on(&url, token, m));
    }
    let mut engine = open_sql_engine("-", args)?;
    // an assistant's slip must not keep the computer busy for hours
    engine.query_timeout = engine.query_timeout.or(Some(std::time::Duration::from_secs(120)));
    mcp::over_stdio(|m| mcp::answer(&engine, m, None).body)
}

/// `speedydb sql <file.spdb|-> "<SQL>" [--table name=path]... [--gtable ...]... [--no-fast-path]`
fn run_sql(args: &[String]) -> Result<(), String> {
    if args.len() < 2 {
        return Err("usage: speedydb sql <file.spdb|-> \"<SQL>\" [--table name=path]... [--gtable name=DIR]... [--no-fast-path]".into());
    }
    let mut engine = open_sql_engine(&args[0], &args[2..])?;
    engine.fast_path = !args.iter().any(|a| a == "--no-fast-path");
    let t0 = Instant::now();
    let out = engine.execute(&args[1], catalog::Role::Admin).map_err(|e| e.to_string())?;
    let ms = t0.elapsed().as_secs_f64() * 1e3;
    let json = sql::to_json(&out)?;
    println!("{},\"ms\":{ms:.3}}}", &json[..json.len() - 1]);
    Ok(())
}

/// `speedydb sql-batch <file.spdb> [--no-fast-path] [--repeat N]`
/// One SQL statement per stdin line -> one JSON line each (errors as {"error": ...}).
/// `ms` is the best of N runs. Used by the SQL fuzzer and the planning-overhead benchmark.
fn run_sql_batch(args: &[String]) -> Result<(), String> {
    use std::io::{BufRead, Write};
    if args.is_empty() {
        return Err("usage: speedydb sql-batch <file.spdb|-> [--table name=path]... [--gtable name=DIR]... [--no-fast-path] [--repeat N]".into());
    }
    let mut engine = open_sql_engine(&args[0], &args[1..])?;
    engine.fast_path = !args.iter().any(|a| a == "--no-fast-path");
    let repeat: usize = args
        .iter()
        .position(|a| a == "--repeat")
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
        .max(1);
    let stdout = std::io::stdout();
    let mut w = stdout.lock();
    for line in std::io::stdin().lock().lines() {
        let line = line.map_err(|e| e.to_string())?;
        let q = line.trim();
        if q.is_empty() {
            continue;
        }
        // A line `EXPLAIN-JSON <sql>` runs once and adds how it ran ("explain": index answers,
        // physical plan with metrics); its time is not comparable (metrics are collected).
        let (q, explain) = match q.strip_prefix("EXPLAIN-JSON ") {
            Some(rest) => (rest.trim(), true),
            None => (q, false),
        };
        let mut best = f64::INFINITY;
        let mut res = None;
        // major page faults (pages read from disk) during each run: a slow repeat with faults
        // had its pages pushed out of the cache
        let mut faults = Vec::new();
        for _ in 0..if explain { 1 } else { repeat } {
            let f0 = major_faults();
            let t0 = Instant::now();
            let r = if explain { engine.execute_explain(q, catalog::Role::Reader) } else { engine.execute(q, catalog::Role::Reader) };
            best = best.min(t0.elapsed().as_secs_f64() * 1e3);
            faults.push(major_faults() - f0);
            res = Some(r);
        }
        let faults = faults.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(",");
        let text = match res.unwrap() {
            Ok(out) => match sql::to_json(&out) {
                Ok(j) => format!("{},\"ms\":{best:.4},\"majflt\":[{faults}]}}", &j[..j.len() - 1]),
                Err(e) => format!("{{\"error\":\"{}\"}}", sql::json_escape(&e)),
            },
            Err(e) => format!("{{\"error\":\"{}\"}}", sql::json_escape(&e.to_string())),
        };
        writeln!(w, "{text}").map_err(|e| e.to_string())?;
        w.flush().map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Major page faults of this process so far (0 where not available).
fn major_faults() -> i64 {
    #[cfg(unix)]
    {
        let mut u: libc::rusage = unsafe { std::mem::zeroed() };
        // SAFETY: getrusage fills the struct it is given
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) } == 0 {
            return u.ru_majflt as i64;
        }
    }
    0
}

fn run_serve(args: &[String]) -> Result<(), String> {
    // `serve [<file.spdb>] ...`: the file is opened as the general table `t` (imported once into
    // `<file>.table/`, see `GTable::table_dir_for_spdb`), the default table of `/viewport`,
    // `/brush` and `/ingest`.
    const USAGE: &str = "usage: speedydb serve [<file.spdb>] [--http 127.0.0.1:8080] [--pg-port 5432] [--ilp-port 9009] [--token-file <path>] [--allow-origin <origin>]... [--allow-remote [--tls-name <name>]... [--tls-cert <pem> --tls-key <pem>] | --allow-remote --no-tls] [--simulate-ingest <rows/s>] [--memory-tables] [--table name=path]... [--gtable 'name=DIR;time=c;value=c,..;group=c,..[;schema=c:type,..]']... [--data-dir <dir>] [--default-table <name>]";
    let file: Option<&String> = args.first().filter(|a| !a.starts_with("--"));
    if file.is_none() && args.is_empty() {
        return Err(USAGE.into());
    }
    let mut http_addr = "127.0.0.1:8080".to_string();
    let mut pg_port: Option<u16> = None;
    let mut ilp_port: Option<u16> = None;
    let mut token_file: Option<std::path::PathBuf> = None;
    let mut origins: Vec<String> = Vec::new();
    let mut allow_remote = false;
    let mut no_tls = false;
    let mut tls_names: Vec<String> = Vec::new();
    let (mut tls_cert, mut tls_key): (Option<std::path::PathBuf>, Option<std::path::PathBuf>) = (None, None);
    let mut simulate: Option<usize> = None;
    let mut default_table: Option<String> = file.map(|_| "t".to_string());
    let mut gtable_args: Vec<String> = Vec::new();
    let mut data_dir: Option<std::path::PathBuf> = None;
    let mut durable_tables = true;
    let mut standby_of: Option<String> = None;
    let mut standby_cert: Option<std::path::PathBuf> = None;
    let mut i = if file.is_some() { 1 } else { 0 };
    while i < args.len() {
        match args[i].as_str() {
            "--http" => {
                http_addr = args.get(i + 1).ok_or("--http requires addr")?.clone();
                i += 2;
            }
            "--pg-port" => {
                pg_port = Some(
                    args.get(i + 1)
                        .ok_or("--pg-port requires port")?
                        .parse::<u16>()
                        .map_err(|e| format!("bad --pg-port: {e}"))?,
                );
                i += 2;
            }
            "--ilp-port" => {
                ilp_port = Some(args.get(i + 1).ok_or("--ilp-port requires port")?.parse::<u16>().map_err(|e| format!("bad --ilp-port: {e}"))?);
                i += 2;
            }
            "--token-file" => {
                token_file = Some(args.get(i + 1).ok_or("--token-file requires a path")?.into());
                i += 2;
            }
            "--allow-origin" => {
                let o = args.get(i + 1).ok_or("--allow-origin requires an origin")?.trim_end_matches('/').to_string();
                if o == "*" {
                    return Err("--allow-origin * is not allowed; list each origin".into());
                }
                origins.push(o);
                i += 2;
            }
            "--allow-remote" => {
                allow_remote = true;
                i += 1;
            }
            "--no-tls" => {
                no_tls = true;
                i += 1;
            }
            "--tls-name" => {
                tls_names.push(args.get(i + 1).ok_or("--tls-name requires a computer name or address")?.clone());
                i += 2;
            }
            "--tls-cert" => {
                tls_cert = Some(args.get(i + 1).ok_or("--tls-cert requires a PEM file")?.into());
                i += 2;
            }
            "--tls-key" => {
                tls_key = Some(args.get(i + 1).ok_or("--tls-key requires a PEM file")?.into());
                i += 2;
            }
            "--default-table" => {
                default_table = Some(args.get(i + 1).ok_or("--default-table requires a table name")?.clone());
                i += 2;
            }
            // The old live store is imported with the file (`<file>.live/`); its flags are
            // accepted and have no effect.
            "--memory-live" => i += 1,
            "--live-dir" => i += 2,
            "--gtable" => {
                gtable_args.push(args.get(i + 1).ok_or("--gtable requires name=DIR;time=..;value=..;group=..[;schema=..]")?.clone());
                i += 2;
            }
            "--data-dir" => {
                data_dir = Some(args.get(i + 1).ok_or("--data-dir requires a directory")?.into());
                i += 2;
            }
            "--memory-tables" => {
                durable_tables = false;
                i += 1;
            }
            "--standby-cert" => {
                standby_cert = Some(args.get(i + 1).ok_or("--standby-cert requires the main server's certificate (PEM file)")?.into());
                i += 2;
            }
            "--standby-of" => {
                standby_of = Some(args.get(i + 1).ok_or("--standby-of requires host:port")?.clone());
                i += 2;
            }
            "--simulate-ingest" => {
                let r = args
                    .get(i + 1)
                    .ok_or("--simulate-ingest requires rows per second")?
                    .parse::<usize>()
                    .map_err(|e| format!("bad --simulate-ingest: {e}"))?;
                if r == 0 || r > 2_000_000 {
                    return Err("--simulate-ingest must be 1..=2000000 rows/s".into());
                }
                simulate = Some(r);
                i += 2;
            }
            "--table" | "--table-dir" => i += 2,  // read by register_tables
            other => return Err(format!("unknown serve flag: {other}\n{USAGE}")),
        }
    }
    #[cfg(feature = "gpu")]
    {
        gpu::startup()?;
        if std::env::var("SPEEDYDB_GPU").is_ok_and(|v| !v.eq_ignore_ascii_case("off")) {
            eprintln!("{}", gpu::describe());
        }
    }
    #[cfg(not(feature = "gpu"))]
    if std::env::var("SPEEDYDB_GPU").is_ok_and(|v| v.eq_ignore_ascii_case("required")) {
        return Err("SPEEDYDB_GPU=required, but this build has no GPU support (cargo build --features gpu)".into());
    }
    if let Some(n) = tune::note() {
        eprintln!("{n}");
    }
    let sock: std::net::SocketAddr = http_addr
        .parse()
        .map_err(|e| format!("--http must be ip:port (e.g. 127.0.0.1:8080): {e}"))?;
    if !sock.ip().is_loopback() && !allow_remote {
        return Err(format!(
            "refusing to listen on non-loopback {http_addr} without --allow-remote (it turns encryption on)"
        ));
    }
    if let Some(d) = &data_dir {
        std::fs::create_dir_all(d).map_err(|e| format!("create {}: {e}", d.display()))?;
    }
    let token_path = token_file
        .or_else(|| file.map(|f| std::path::PathBuf::from(format!("{f}.tokens"))))
        .or_else(|| data_dir.as_ref().map(|d| d.join("speedydb.tokens")))
        .ok_or("give --token-file (or a .spdb file or --data-dir, next to which tokens are kept)")?;
    let (mut auth, created) = catalog::AuthConfig::load_or_create_token_file(&token_path)?;
    auth.allowed_origins = origins;
    auth.allowed_hosts = if allow_remote { Vec::new() } else { catalog::AuthConfig::loopback_hosts(sock.port()) };
    println!(
        "Tokens {} {} (send `Authorization: Bearer <token>`; pgwire password = token)",
        if created { "created in" } else { "loaded from" },
        token_path.display()
    );
    if tls_cert.is_some() != tls_key.is_some() {
        return Err("--tls-cert and --tls-key go together".into());
    }
    if no_tls && tls_cert.is_some() {
        return Err("--no-tls and --tls-cert exclude each other".into());
    }
    let tls = if (allow_remote || tls_cert.is_some()) && !no_tls {
        let beside = token_path.parent().unwrap_or(Path::new(""));
        let given = tls_cert.is_some();
        let cert = tls_cert.unwrap_or_else(|| beside.join("speedydb-cert.pem"));
        let key = tls_key.unwrap_or_else(|| beside.join("speedydb-key.pem"));
        if given && !(cert.exists() && key.exists()) {
            return Err(format!("{} or {} does not exist", cert.display(), key.display()));
        }
        let (tls, print, new) = net::certificate(&cert, &key, sock, &tls_names)?;
        println!("Encryption is on. Certificate {} {}, SHA-256 {print}", if new { "made in" } else { "from" }, cert.display());
        Some(tls)
    } else {
        if no_tls && !sock.ip().is_loopback() {
            eprintln!("WARNING: --no-tls: tokens and data cross the network unencrypted. Only for a private tunnel or behind a TLS proxy.");
        }
        None
    };
    let engine = sql::SqlEngine::new(sql_memory_mb())?;
    register_tables(&engine, args)?;
    let db = engine.share();
    // General tables: opened (recovering parts + WAL), adopted (a directory of Vortex files) or
    // created from a schema; each is queryable by SQL under its name.
    let tables = std::sync::Arc::new(gtable::Tables { data_dir: data_dir.clone(), durable: durable_tables, ..Default::default() });
    let peer = match (&standby_of, &data_dir) {
        (Some(a), Some(_)) => Some(mirror::Peer::new(a, auth.token_of(catalog::Role::Admin).ok_or("--standby-of needs the main server's admin token in --token-file")?, standby_cert.as_deref())?),
        (Some(_), None) => return Err("--standby-of needs --data-dir".into()),
        _ => None,
    };
    let marked = |n: &str| data_dir.as_ref().is_some_and(|d| d.join(n).exists());
    if peer.is_none() && marked(repl::STANDBY_FILE) {
        return Err("this directory is a standby's: start it with --standby-of, or make it the main server with `speedydb promote`".into());
    }
    // a standby with a copy from the main server reads that, not tables of its own directory
    let mirrored = match (&peer, &data_dir) {
        (Some(p), Some(d)) => mirror::prepare(d, p, standby_cert.as_deref())?,
        (None, Some(d)) => {
            mirror::forget(d);
            let _ = std::fs::remove_file(d.join(mirror::RESTORED));
            false
        }
        _ => false,
    };
    let mut to_open: Vec<(String, std::path::PathBuf, Option<gtable::Spec>, Option<datafusion::arrow::datatypes::SchemaRef>)> = Vec::new();
    if let Some(f) = file {
        // The .spdb file as general table `t` (its spec and schema are in the table directory).
        to_open.push(("t".into(), gtable::GTable::table_dir_for_spdb(Path::new(f))?, None, None));
    }
    for a in &gtable_args {
        let (name, dir, spec, schema) = gtable::parse_table_arg(a)?;
        let spec = if spec.time.is_empty() && spec.bloom.is_empty() && spec.ngram.is_empty() { None } else { Some(spec) };
        to_open.push((name, dir, spec, schema));
    }
    if let Some(root) = data_dir.as_ref().filter(|_| !mirrored) {
        // tables made earlier with POST /t/<name>/create
        if let Ok(rd) = std::fs::read_dir(root) {
            for e in rd.flatten() {
                let p = e.path();
                let name = e.file_name().to_string_lossy().to_string();
                if !name.starts_with('.') && p.join("table.spec").exists() && !to_open.iter().any(|x| x.0 == name) {
                    to_open.push((name, p, None, None));
                }
            }
        }
    }
    if let Some(root) = &data_dir {
        // tables dropped by SQL whose files a crash left behind
        let _ = std::fs::remove_dir_all(root.join(".dropped"));
        db.set_catalog(std::sync::Arc::new(gtable::http::SqlCatalog { tables: tables.clone() }));
    }
    for (name, dir, spec, schema) in to_open {
        let t0 = std::time::Instant::now();
        let t = gtable::GTable::open(&name, &dir, spec, schema, durable_tables)?;
        println!("Table {name}: {} rows from {} in {} ms ({} parts, {} in the tail)", t.snapshot().rows(), dir.display(), t0.elapsed().as_millis(), t.part_count(), t.tail_rows());
        gtable::http::install(&tables, &db, t)?;
    }
    if let Some(root) = &data_dir {
        let store = rows::Store::open(&root.join("rows"))?;
        store.checkpoint_every(std::env::var("SPEEDYDB_ROWS_CHECKPOINT_MB").ok().and_then(|v| v.parse().ok()).unwrap_or(64));
        let epoch = repl::read_epoch(root);
        let is_standby = peer.is_some() || root.join(mirror::REPLACED).exists();
        if peer.is_none() && is_standby {
            eprintln!("This server was replaced by a promoted standby: it is read-only. Start it with --standby-of to follow the new main server.");
        }
        db.repl.epoch.store(epoch, std::sync::atomic::Ordering::SeqCst);
        db.repl.is_standby.store(is_standby, std::sync::atomic::Ordering::SeqCst);
        db.repl.sync_enabled.store(repl::sync_standby_enabled(), std::sync::atomic::Ordering::SeqCst);
        db.repl.had_standby.store(root.join("HAD_STANDBY").exists(), std::sync::atomic::Ordering::SeqCst);
        db.repl.record_primary_lsn(store.visible());
        store.read_only.store(is_standby, std::sync::atomic::Ordering::SeqCst);
        let wait = std::time::Duration::from_secs(10);
        let r = db.repl.clone();
        let _ = store.confirm.set(Box::new(move |at| r.wait_for_sync(at, wait)));
        let r = db.repl.clone();
        let list = std::sync::Arc::downgrade(&tables);
        let _ = store.columns.set(Box::new(move || list.upgrade().map(|t| t.moment()).unwrap_or_default()));
        let _ = store.standby_has.set(Box::new(move || {
            let known = !r.is_standby() && r.had_standby.load(std::sync::atomic::Ordering::SeqCst);
            known.then(|| r.standby_lsn.load(std::sync::atomic::Ordering::SeqCst))
        }));
        let (r, q) = (db.repl.clone(), db.repl.clone());
        let _ = gtable::txn::SYNC.set(gtable::txn::Sync { may: Box::new(move || r.may_write()), has: Box::new(move |cols| q.wait_for_columns(cols, wait)) });
        if repl::sync_standby_enabled() {
            println!("SPEEDYDB_SYNC_STANDBY: a change is confirmed when the standby has it too");
        }
        if peer.is_none() && !is_standby {
            mirror::fence_old(root.clone(), auth.token_of(catalog::Role::Admin).unwrap_or("").to_string(), epoch);
        }
        db.set_rows(store.clone())?;
        if let Some(p) = peer {
            mirror::Follower::new(root.clone(), p, store, db.repl.clone(), tables.clone(), db.clone()).start()?;
        }
    }
    // materialized views, once every table is open (before ingest or SQL can reach them)
    let views = db.renew_views()?;
    if views > 0 {
        println!("Materialized views: {views} attached");
    }
    let saved_views = db.load_saved_views();
    if saved_views > 0 {
        println!("Saved SQL views: {saved_views} restored");
    }
    if let Some(p) = pg_port {
        // beyond this computer only with encryption
        let ip = if tls.is_some() { sock.ip() } else { std::net::Ipv4Addr::LOCALHOST.into() };
        let pg_addr = std::net::SocketAddr::new(ip, p).to_string();
        let tls_pg = tls.clone();
        let db_pg = std::sync::Arc::clone(&db);
        let auth_pg = std::sync::Arc::new(auth.clone());
        std::thread::spawn(move || {
            if let Err(e) = pgwire::serve_pgwire(&pg_addr, db_pg, auth_pg, tls_pg) {
                eprintln!("pgwire error: {e}");
            }
        });
    }
    if let Some(p) = ilp_port {
        // on the same interface as HTTP (loopback unless --allow-remote)
        let ilp_addr = std::net::SocketAddr::new(sock.ip(), p).to_string();
        let (tables_ilp, auth_ilp, tls_ilp) = (tables.clone(), std::sync::Arc::new(auth.clone()), tls.clone());
        std::thread::spawn(move || {
            if let Err(e) = gtable::ilp::serve_ilp(&ilp_addr, tables_ilp, auth_ilp, tls_ilp) {
                eprintln!("line protocol error: {e}");
            }
        });
    }
    if let Some(d) = &default_table {
        if tables.get(d).is_none() {
            return Err(format!("--default-table {d}: no such table"));
        }
    }
    let state = std::sync::Arc::new(server::ServerState {
        sql: db,
        ws_clients: std::sync::Mutex::new(Vec::new()),
        ws_pending: Default::default(),
        metrics: Default::default(),
        auth,
        default_table,
        tables,
        user_inflight: Default::default(),
    });
    if let Some(rate) = simulate {
        // Demo feed into the default table: 10 batches a second of rows with random keys seen
        // so far and values in the range of the first rows, timestamps advancing one unit a
        // second past the data's end.
        let name = state.default_table.clone().ok_or("--simulate-ingest needs a default table")?;
        let t = state.tables.get(&name).ok_or("no default table")?;
        let mut sim = gtable::Simulator::new(&t)?;
        println!("Simulated ingest into {name}: {rate} rows/s from time {}", sim.next_time());
        let st = std::sync::Arc::clone(&state);
        std::thread::spawn(move || {
            let per_batch = rate.div_ceil(10);
            loop {
                std::thread::sleep(std::time::Duration::from_millis(100));
                let body = sim.csv(&t, per_batch);
                let (r, _) = server::table_request(&st, "POST", &format!("/t/{name}/ingest"), &Default::default(), &Default::default(), body.as_bytes(), catalog::Role::Admin);
                if !r.status.starts_with("200") {
                    eprintln!("simulated ingest stopped: {}", r.body);
                    break;
                }
            }
        });
    }
    server::serve_http(&http_addr, state, tls)
}

/// `token add <tokens-file> <admin|writer|reader> <user>` prints a new token for the user;
/// `token revoke <tokens-file> <user>` removes theirs. Restart the server to apply.
fn run_token(args: &[String]) -> Result<(), String> {
    match args {
        [cmd, file, role, user] if cmd == "add" => {
            let role = catalog::Role::parse(role).ok_or("role is admin, writer or reader")?;
            let tok = catalog::add_token(Path::new(file), role, user)?;
            println!("{tok}");
            eprintln!("Added a {} token for {user} to {file}; restart the server to use it.", role.name());
            Ok(())
        }
        [cmd, file, user] if cmd == "revoke" => {
            let n = catalog::revoke_user(Path::new(file), user)?;
            eprintln!("Removed {n} token(s) of {user} from {file}; restart the server to apply.");
            Ok(())
        }
        _ => Err("usage: speedydb token add <tokens-file> <admin|writer|reader> <user> | token revoke <tokens-file> <user>".into()),
    }
}

/// Freed memory kept for reuse this long (ms) before mimalloc gives it back to the system
/// (its own default: 10). Queries free and allocate the same block-sized buffers over and over;
/// given back at once, every new one takes page faults and zeroing (4-7% of a GROUP BY's
/// time in `clear_page_erms`; Q16 and Q17 10-15% faster with purging off, 26 December).
/// SPEEDYDB_KEEP_MEMORY_MS sets it (0: mimalloc's default); MIMALLOC_PURGE_DELAY wins if set.
#[cfg(feature = "mimalloc")]
fn keep_freed_memory() {
    unsafe extern "C" {
        fn mi_option_set(option: i32, value: std::ffi::c_long);
    }
    // mi_option_purge_delay, the same in mimalloc v2 and v3
    const PURGE_DELAY: i32 = 15;
    if std::env::var_os("MIMALLOC_PURGE_DELAY").is_some() {
        return;
    }
    let ms = std::env::var("SPEEDYDB_KEEP_MEMORY_MS").ok().and_then(|v| v.parse::<i64>().ok()).unwrap_or(1000);
    if ms > 0 {
        // SAFETY: sets one option of the allocator in use; any value is valid
        unsafe { mi_option_set(PURGE_DELAY, ms as std::ffi::c_long) };
    }
}

fn main() {
    #[cfg(feature = "mimalloc")]
    keep_freed_memory();
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("token") => {
            if let Err(e) = run_token(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        #[cfg(feature = "gpu")]
        Some("gpu") => {
            // speedydb gpu: the adapter the GPU path would use and what it did
            if let Err(e) = gpu::startup() {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
            println!("{}", gpu::describe());
        }
        Some("hw") => {
            if let Err(e) = hw::run(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        Some("tune") => {
            if let Err(e) = tune::run(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        Some("backup-check") => {
            let Some(dir) = args.get(1) else {
                eprintln!("usage: speedydb backup-check <dir>");
                std::process::exit(2);
            };
            match backup::backup_check(Path::new(dir)) {
                Ok(text) => println!("{text}"),
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(2);
                }
            }
        }
        Some("restore") => {
            let (Some(bk), Some(dst)) = (args.get(1), args.get(2)) else {
                eprintln!("usage: speedydb restore <backup> <new_dir> [--to 'YYYY-MM-DD HH:MM:SSZ']");
                std::process::exit(2);
            };
            let to = args[3..].windows(2).find(|w| w[0] == "--to").map(|w| w[1].as_str());
            match backup::restore(Path::new(bk), Path::new(dst), to) {
                Ok(text) => println!("{text}"),
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(2);
                }
            }
        }
        Some("promote") => {
            let Some(dir) = args.get(1) else {
                eprintln!("usage: speedydb promote <data_dir>");
                std::process::exit(2);
            };
            match repl::promote(Path::new(dir)) {
                Ok(text) => println!("{text}"),
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(2);
                }
            }
        }
        Some("serve") => {
            if let Err(e) = run_serve(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        Some("sql") => {
            if let Err(e) = run_sql(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        Some("spb-index") => {
            // writes an SPB table's footer index (imports write it; this is for tables imported
            // before it existed, or whose parts were changed by hand)
            let r = match args.get(1) {
                Some(dir) => {
                    let dir = std::path::Path::new(dir);
                    spb::table::part_paths(dir).and_then(|p| spb::file::write_index(dir, &p).map(|_| p.len()))
                }
                None => Err("usage: speedydb spb-index <table directory>".into()),
            };
            match r {
                Ok(n) => println!("{{\"op\":\"spb-index\",\"parts\":{n}}}"),
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(2);
                }
            }
        }
        Some("mcp") => {
            if let Err(e) = run_mcp(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        Some("sql-batch") => {
            if let Err(e) = run_sql_batch(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        // bytes of an SPB table by column and encoding
        Some("spb-info") => {
            match args.get(1).ok_or("usage: speedydb spb-info <dir>".to_string()).and_then(|d| spb::file::info(Path::new(d))) {
                Ok(text) => print!("{text}"),
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(2);
                }
            }
        }
        // Phase 2, S1: our blocks against Vortex on one table (docs/PLAN_PHASE2_STORAGE.md)
        #[cfg(feature = "probe")]
        Some("probe-group") => {
            if let Err(e) = spb::probe_group::run(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        #[cfg(feature = "probe")]
        Some("probe-text") => {
            if let Err(e) = sql::probe_text::run(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        #[cfg(feature = "probe")]
        Some("probe-storage") => {
            if let Err(e) = sql::probe::run(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        #[cfg(feature = "vortex")]
        Some("import") => {
            if let Err(e) = run_import(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        #[cfg(feature = "vortex")]
        Some("migrate") => {
            if let Err(e) = migrate::run(&args[1..]) {
                eprintln!("error: {e}");
                std::process::exit(2);
            }
        }
        Some("text-order") => {
            // speedydb text-order <table_dir>: writes the sort order of each text dictionary
            // that has none (tables imported before the import wrote them).
            let Some(dir) = args.get(1) else {
                eprintln!("usage: speedydb text-order <table_dir>");
                std::process::exit(2);
            };
            let t0 = std::time::Instant::now();
            match sql::codes::add_orders(Path::new(dir)) {
                Ok(n) => println!("{{\"op\":\"text-order\",\"written\":{n},\"ms\":{:.1}}}", t0.elapsed().as_secs_f64() * 1e3),
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(2);
                }
            }
        }
        Some("text-dicts") => {
            // speedydb text-dicts <table_dir>: rewrites the table's text dictionaries in the
            // current layout (256-text blocks with a trained zstd dictionary; codes unchanged).
            let Some(dir) = args.get(1) else {
                eprintln!("usage: speedydb text-dicts <table_dir>");
                std::process::exit(2);
            };
            let t0 = std::time::Instant::now();
            match sql::codes::rewrite_dicts(Path::new(dir)) {
                Ok(n) => println!("{{\"op\":\"text-dicts\",\"rewritten\":{n},\"ms\":{:.1}}}", t0.elapsed().as_secs_f64() * 1e3),
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(2);
                }
            }
        }
        Some("import-spdb") => {
            // speedydb import-spdb <in.spdb> <table_dir>: the dashboard file as a general table.
            let (Some(src), Some(dst)) = (args.get(1), args.get(2)) else {
                eprintln!("usage: speedydb import-spdb <in.spdb> <table_dir>");
                std::process::exit(2);
            };
            let t0 = std::time::Instant::now();
            match gtable::GTable::import_spdb(Path::new(src), Path::new(dst)) {
                Ok(rows) => println!("{{\"op\":\"import-spdb\",\"rows\":{rows},\"ms\":{:.1}}}", t0.elapsed().as_secs_f64() * 1e3),
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(2);
                }
            }
        }
        _ => {
            eprintln!("usage: speedydb <serve|sql|sql-batch|import|import-spdb|migrate|spb-index|hw|tune|token> ... (each prints its own usage)");
            std::process::exit(2);
        }
    }
}
