// SpeedyDB: PostgreSQL's wire protocol, version 3, for psql, DBeaver, JDBC, ODBC, psycopg and other
// Postgres clients: simple queries, and prepared statements with parameters, row limits and
// results fetched in pieces. Questions about the system go to `sql/pgcat.rs`.
// Authentication: cleartext password = a server token (see `catalog::AuthConfig`); the token's
// role is enforced on every statement. Listens on loopback only, so the password never leaves
// the machine.

use crate::catalog::{AuthConfig, Role};
use crate::server::try_acquire;
use crate::sql::prepared::{Given, NEEDS_TEXT, Template};
use crate::sql::{CANCEL, CANCELLED, Rows, Session, SqlEngine, SqlError, SqlOutput, pg_type_mod, pg_type_oid, pgcat};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{self as types, DataType, SchemaRef, TimeUnit};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::common::ScalarValue;
use datafusion::sql::parser::{Statement as DFStatement};
use datafusion::sql::sqlparser::ast::{Expr, LimitClause, Statement, Value};
use std::collections::HashMap;
use std::io::{BufReader, BufWriter, Read, Write};
use crate::net::{Conn, Tls};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use tokio::sync::Notify;

pub const MAX_PG_CONNECTIONS: usize = 32;

const SSL_REQUEST: u32 = 80877103;
const GSS_REQUEST: u32 = 80877104;
const CANCEL_REQUEST: u32 = 80877102;
const PROTO_V3: u32 = 196608; // 3.0
const MOST_BYTES: usize = 64 << 20;

/// An error for the client: SQLSTATE and message.
pub type Fault = (&'static str, String);

enum Stop {
    Io(std::io::Error),
    Fault(Fault),
}
impl From<std::io::Error> for Stop {
    fn from(e: std::io::Error) -> Self {
        Stop::Io(e)
    }
}
impl From<Fault> for Stop {
    fn from(e: Fault) -> Self {
        Stop::Fault(e)
    }
}
/// PostgreSQL's code for an error the engine tells as text.
pub fn sqlstate(m: &str) -> &'static str {
    match () {
        _ if m.contains(CANCELLED) => "57014",
        _ if m.contains("INSERT has ") && m.contains(" target columns") => "42601",
        _ if m.contains("the transaction failed: only ROLLBACK") => "25P02",
        _ if m.contains("cannot affect row a second time") || m.contains("returned more than one row") => "21000",
        _ if m.contains("because other objects depend on it") => "2BP01",
        _ if m.contains("cannot truncate a table referenced") => "0A000",
        _ if m.contains("is violated by some row") => "23514",
        _ if m.contains("date/time field value out of range") => "22008",
        _ if m.contains("out of range") => "22003",
        _ if m.contains("must be in GROUP BY or an aggregate") => "42803",
        _ if m.starts_with("function ") && m.contains(" does not exist") => "42883",
        _ if m.starts_with("column ") && m.contains(" does not exist") => "42703",
        _ if m.starts_with("constraint ") && m.contains(" does not exist") => "42704",
        _ if m.contains("must be DEFERRABLE") => "42601",
        _ if m.contains("can only be used in transaction blocks") => "25P01",
        _ if m.contains("Table '") && m.contains("doesn't exist") => "42P01",
        _ if m.starts_with("savepoint ") && m.contains(" does not exist") => "3B001",
        _ if m.contains("ParserError") || m.contains("sql parser error") => "42601",
        _ if m.contains("violates unique constraint") => "23505",
        _ if m.contains("value too long for type") => "22001",
        _ if m.contains("violates not-null constraint") => "23502",
        _ if m.contains("violates check constraint") => "23514",
        _ if m.contains("could not serialize access") => "40001",
        _ if m.contains("violates foreign key constraint") => "23503",
        _ if m.contains("no unique or exclusion constraint matching") => "42P10",
        _ if ["timestamp", "date", "time"].iter().any(|t| m.contains(&format!("invalid input syntax for type {t}:"))) => "22007",
        _ if m.contains("invalid input syntax") => "22P02",
        _ if m.contains("is not yet defined in this session") => "55000",
        _ if m.contains("already exists") => "42P07",
        _ if m.contains("nextval: reached") => "2200H",
        _ if m.contains("deadlock detected") => "40P01",
        _ if m.contains("could not obtain lock") || m.contains("lock timeout") => "55P03",
        _ if m.contains("statement timeout") || m.contains("query cancelled after") => "57014",
        _ if m.contains("in a read-only transaction") => "25006",
        _ if m.contains("table '") && m.contains("not found") => "42P01",
        _ if m.contains("No field named") => "42703",
        _ if m.contains("Overflow") || m.contains("overflow") => "22003",
        _ if m.contains("Divide by zero") || m.contains("division by zero") => "22012",
        _ => "42000",
    }
}

/// Parses a PostgreSQL timeout setting (`0`, `default`, `250`, `250ms`, `2s`, `1min`).
/// Returns `Ok(None)` for `default` (use server default), `Ok(Some(ZERO))` for `0` (disabled).
fn parse_pg_timeout(raw: &str) -> Result<Option<std::time::Duration>, String> {
    let s = raw.trim().to_ascii_lowercase();
    if s == "default" {
        return Ok(None);
    }
    let (num_s, mult_ms): (&str, u64) = if let Some(v) = s.strip_suffix("ms") {
        (v.trim(), 1)
    } else if let Some(v) = s.strip_suffix("min") {
        (v.trim(), 60_000)
    } else if let Some(v) = s.strip_suffix('s') {
        (v.trim(), 1_000)
    } else if let Some(v) = s.strip_suffix('h') {
        (v.trim(), 3_600_000)
    } else {
        (s.as_str(), 1)
    };
    let n = num_s.parse::<u64>().map_err(|_| format!("invalid value for timeout parameter: \"{raw}\""))?;
    let ms = n.checked_mul(mult_ms).ok_or_else(|| format!("timeout parameter out of range: \"{raw}\""))?;
    Ok(Some(std::time::Duration::from_millis(ms)))
}

/// The engine's words for a wrong value or a missing function, as PostgreSQL says it.
pub fn worded(m: &str) -> String {
    let between = |a: &str, b: &str| m.split_once(a).and_then(|x| x.1.split_once(b)).map(|x| x.0.to_string());
    let after = |a: &str| m.split_once(a).map(|x| x.1.chars().take_while(|c| c.is_ascii_alphanumeric()).collect::<String>()).unwrap_or_default();
    let named = |t: &str| match t {
        "Int16" => "smallint",
        "Int32" => "integer",
        "Int64" => "bigint",
        "Float32" => "real",
        "Float64" => "double precision",
        "Boolean" => "boolean",
        "Date32" => "date",
        t if t.starts_with("Decimal") => "numeric",
        t if t.starts_with("Time32") || t.starts_with("Time64") => "time",
        t if t.starts_with("Timestamp") => "timestamp",
        _ => "",
    };
    // (`column "x": ..` says where)
    let place = m.split_once(": Cast error").map(|x| x.0).filter(|p| p.starts_with("column \"")).map(|p| format!("{p}: ")).unwrap_or_default();
    if m.contains("Divide by zero error") {
        return "division by zero".into();
    }
    if let Some(v) = between("Cannot cast string '", "' to value of").or_else(|| between("Cannot cast value '", "' to value of")) {
        let t = named(&after("' to value of "));
        let day = v.len() == 10 && v.bytes().enumerate().all(|(i, b)| if i == 4 || i == 7 { b == b'-' } else { b.is_ascii_digit() });
        match t {
            "" => {}
            "date" if day => return format!("{place}date/time field value out of range: \"{v}\""),
            t => return format!("{place}invalid input syntax for type {t}: \"{v}\""),
        }
    }
    if let (Some(v), Some(p)) = (between("error: ", " is too large to store in a Decimal").or_else(|| between("", " is too large to store in a Decimal").filter(|v| !v.contains(' '))), between(" of precision ", ".")) {
        return format!("{place}numeric field overflow, value out of range: {v} needs more than {p} digits");
    }
    if let Some(v) = between("Error parsing timestamp from '", "'") {
        return format!("{place}invalid input syntax for type timestamp: \"{v}\"");
    }
    if m.contains("Can't cast value ") {
        let t = named(&after(" to type "));
        if !t.is_empty() {
            return format!("{place}{t} out of range");
        }
    }
    if let Some(f) = between("Invalid function '", "'") {
        let hint = m.split_once('\n').map(|x| format!("\n{}", x.1)).unwrap_or_default();
        return format!("function {f} does not exist{hint}");
    }
    m.strip_prefix("Optimizer rule 'simplify_expressions' failed\ncaused by\n").unwrap_or(m).to_string()
}

/// A code a function gave (RAISE .. USING ERRCODE), kept once.
fn kept(code: String) -> &'static str {
    static ALL: Mutex<std::collections::BTreeSet<&'static str>> = Mutex::new(std::collections::BTreeSet::new());
    let mut all = ALL.lock().unwrap();
    if let Some(c) = all.get(code.as_str()) {
        return c;
    }
    if all.len() >= 10_000 {
        return "P0001";
    }
    let c: &'static str = code.leak();
    all.insert(c);
    c
}

impl From<SqlError> for Stop {
    fn from(e: SqlError) -> Self {
        Stop::Fault(match e {
            SqlError::Forbidden(m) => ("42501", m),
            SqlError::Failed(m) => {
                let m = worded(&m);
                (sqlstate(&m), m)
            }
        })
    }
}

/// Messages to the client, sent when `flush`ed or the buffer is full.
struct Out<W: Write>(BufWriter<W>);

impl<W: Write> Out<W> {
    fn msg(&mut self, tag: u8, payload: &[u8]) -> std::io::Result<()> {
        self.0.write_all(&[tag])?;
        self.0.write_all(&((payload.len() + 4) as u32).to_be_bytes())?;
        self.0.write_all(payload)
    }

    fn param(&mut self, key: &str, val: &str) -> std::io::Result<()> {
        self.msg(b'S', format!("{key}\0{val}\0").as_bytes())
    }

    /// An error (`E`) or a notice (`N`).
    fn say(&mut self, tag: u8, severity: &str, f: &Fault) -> std::io::Result<()> {
        self.say_of(tag, severity, f, None)
    }

    /// `table`: whose unique key it is about, which the words do not say.
    fn say_of(&mut self, tag: u8, severity: &str, (code, text): &Fault, table: Option<String>) -> std::io::Result<()> {
        let text = text.replace('\0', " ");
        // what programs look up: the values in the way, the table, the column, the rule
        let (text, detail) = match text.split_once(": ").filter(|x| *code == "23505" && x.0.ends_with('"') && x.1.ends_with("already exists")) {
            Some((m, d)) => (m.to_string(), format!("DKey {d}.\0")),
            None => (text, String::new()),
        };
        let after = |w: &str| text.split_once(w).and_then(|x| x.1.split('"').next()).map(str::to_string);
        let mut about = String::new();
        if code.starts_with("23") {
            for (field, name) in [('t', after("relation \"").or_else(|| after("on table \"")).or(table)), ('c', after("column \"").filter(|_| *code == "23502")), ('n', after("constraint \""))] {
                if let Some(name) = name {
                    about += &format!("{field}{name}\0");
                }
            }
            if !about.is_empty() {
                about.insert_str(0, "spublic\0");
            }
        }
        self.msg(tag, format!("S{severity}\0V{severity}\0C{code}\0M{text}\0{detail}{about}\0").as_bytes())
    }

    fn ready(&mut self, s: &Session) -> std::io::Result<()> {
        let state = if s.failed() { b'E' } else if s.in_transaction() { b'T' } else { b'I' };
        self.msg(b'Z', &[state])?;
        self.0.flush()
    }

    fn describe(&mut self, schema: &SchemaRef, formats: &[i16]) -> std::io::Result<()> {
        if schema.fields().is_empty() {
            return self.msg(b'n', &[]);
        }
        let mut p = (schema.fields().len() as i16).to_be_bytes().to_vec();
        for (i, f) in schema.fields().iter().enumerate() {
            let oid = oid_of(f);
            p.extend_from_slice(f.name().as_bytes());
            p.push(0);
            p.extend_from_slice(&0i32.to_be_bytes()); // table
            p.extend_from_slice(&0i16.to_be_bytes()); // column of it
            p.extend_from_slice(&oid.to_be_bytes());
            let len: i16 = match oid {
                16 => 1,
                21 => 2,
                23 | 700 | 1082 => 4,
                20 | 701 | 1083 | 1114 | 1184 => 8,
                _ => -1,
            };
            p.extend_from_slice(&len.to_be_bytes());
            let length = (oid == 1043).then(|| f.metadata().get(crate::sql::pgforms::LENGTH)?.parse::<i32>().ok()).flatten();
            p.extend_from_slice(&length.map_or(pg_type_mod(f.data_type()), |n| n + 4).to_be_bytes());
            p.extend_from_slice(&format_of(formats, i).to_be_bytes());
        }
        self.msg(b'T', &p)
    }

    /// Rows `from..to` of `b`.
    fn rows(&mut self, b: &RecordBatch, from: usize, to: usize, formats: &[i16]) -> Result<(), Stop> {
        self.rows_as(b'D', b, from, to, formats)
    }

    fn rows_as(&mut self, tag: u8, b: &RecordBatch, from: usize, to: usize, formats: &[i16]) -> Result<(), Stop> {
        let cols = b.columns().iter().zip(b.schema().fields()).enumerate().map(|(i, (c, f))| Column::new(c, oid_of(f), format_of(formats, i) == 1)).collect::<Result<Vec<_>, _>>()?;
        let show = show();
        let fmts = cols.iter().map(|c| ArrayFormatter::try_new(c.data.as_ref(), &show)).collect::<Result<Vec<_>, _>>().map_err(wrong)?;
        let mut p = Vec::new();
        for r in from..to {
            p.clear();
            p.extend_from_slice(&(cols.len() as i16).to_be_bytes());
            for (c, f) in cols.iter().zip(&fmts) {
                if c.data.is_null(r) || *c.data.data_type() == DataType::Null {
                    p.extend_from_slice(&(-1i32).to_be_bytes());
                    continue;
                }
                let at = p.len();
                p.extend_from_slice(&[0; 4]);
                if c.binary { c.bytes(r, f, &mut p)? } else { c.text(r, f, &mut p)? }
                let n = (p.len() - at - 4) as i32;
                p[at..at + 4].copy_from_slice(&n.to_be_bytes());
            }
            self.msg(tag, &p)?;
        }
        Ok(())
    }
}

/// How times are written.
fn show() -> FormatOptions<'static> {
    FormatOptions::new().with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.f")).with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.f%:z"))
}

/// What opens a COPY: the whole's form, and each column's.
fn copy_head(binary: bool, n: usize) -> Vec<u8> {
    let mut p = vec![binary as u8];
    p.extend_from_slice(&(n as i16).to_be_bytes());
    (0..n).for_each(|_| p.extend_from_slice(&(binary as i16).to_be_bytes()));
    p
}

/// The rows with exactly the types the client was told.
fn as_told(b: &RecordBatch, t: &SchemaRef) -> Result<RecordBatch, Stop> {
    let c = t.fields().iter().zip(b.columns()).map(|(f, c)| if f.data_type() == c.data_type() { Ok(c.clone()) } else { cast(c, f.data_type()) });
    let c = c.collect::<Result<Vec<_>, _>>().map_err(wrong)?;
    RecordBatch::try_new_with_options(Arc::new(types::Schema::new(t.fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>())), c, &Default::default()).map_err(wrong)
}

fn wrong(e: impl std::fmt::Display) -> Stop {
    Stop::Fault(("XX000", e.to_string()))
}

fn format_of(formats: &[i16], i: usize) -> i16 {
    match formats {
        [] => 0,
        [one] => *one,
        many => many.get(i).copied().unwrap_or(0),
    }
}

/// A column's type for the client: JSON and UUIDs are text with a mark.
fn oid_of(f: &types::Field) -> i32 {
    if let DataType::List(e) | DataType::LargeList(e) = f.data_type()
        && !f.metadata().contains_key(crate::sql::pgforms::MARK)
    {
        return pgcat::array_of(oid_of(e));
    }
    let plain = || match pg_type_oid(f.data_type()) {
        25 if f.metadata().contains_key(crate::sql::pgforms::LENGTH) => 1043,
        t => t,
    };
    f.metadata().get(crate::sql::pgforms::MARK).and_then(|m| m.parse().ok()).unwrap_or_else(plain)
}

/// A column on its way to the client.
/// Lists as PostgreSQL writes them: `{1,"a b",NULL}`.
pub fn list_text(a: &ArrayRef) -> Result<datafusion::arrow::array::StringArray, String> {
    let bad = |_| "this array cannot be written as text".to_string();
    let c = Column::new(a, oid_of(&datafusion::arrow::datatypes::Field::new("list", a.data_type().clone(), true)), false).map_err(bad)?;
    let show = show();
    let f = ArrayFormatter::try_new(a.as_ref(), &show).map_err(|e| e.to_string())?;
    (0..a.len())
        .map(|r| {
            if a.is_null(r) {
                return Ok(None);
            }
            let mut p = Vec::new();
            c.text(r, &f, &mut p).map_err(bad)?;
            String::from_utf8(p).map(Some).map_err(|e| e.to_string())
        })
        .collect()
}

struct Column {
    data: ArrayRef,
    oid: i32,
    binary: bool,
}

impl Column {
    fn new(c: &ArrayRef, oid: i32, binary: bool) -> Result<Self, Stop> {
        // one type of array per type of value, for the binary forms
        let to = match oid {
            17 => Some(DataType::Binary),
            21 if binary => Some(DataType::Int16),
            23 if binary => Some(DataType::Int32),
            20 if binary => Some(DataType::Int64),
            700 if binary => Some(DataType::Float32),
            1082 if binary => Some(DataType::Date32),
            1083 if binary => Some(DataType::Time64(TimeUnit::Microsecond)),
            1114 if binary => Some(DataType::Timestamp(TimeUnit::Microsecond, None)),
            1184 if binary => Some(DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))),
            _ => None,
        };
        let data = match to {
            Some(t) if t != *c.data_type() => cast(c, &t).map_err(wrong)?,
            _ => c.clone(),
        };
        Ok(Column { data, oid, binary })
    }

    /// The values of an array and their type.
    fn items(&self, r: usize) -> Result<(ArrayRef, i32), Stop> {
        let l = cast(&self.data.slice(r, 1), &match self.data.data_type() {
            DataType::LargeList(f) | DataType::List(f) => DataType::List(f.clone()),
            t => return Err(wrong(format!("{t} is no array"))),
        })
        .map_err(wrong)?;
        let DataType::List(f) = l.data_type() else { unreachable!() };
        // (a UUID[] holds text, as far as its values can tell)
        Ok((l.as_list::<i32>().value(0), pgcat::element_of(self.oid).map_or_else(|| oid_of(f), |t| t.0)))
    }

    fn text(&self, r: usize, f: &ArrayFormatter, p: &mut Vec<u8>) -> Result<(), Stop> {
        let at = p.len();
        match self.oid {
            16 => p.push(if self.data.as_boolean().value(r) { b't' } else { b'f' }),
            // as PostgreSQL writes times: 03:04:05.5+00
            1114 | 1184 if self.data.data_type().is_temporal() => {
                write!(p, "{}", f.value(r))?;
                let zone = p[at..].ends_with(b"+00:00");
                if zone {
                    p.truncate(p.len() - 6);
                }
                if p[at..].contains(&b'.') {
                    while p.last() == Some(&b'0') {
                        p.pop();
                    }
                    if p.last() == Some(&b'.') {
                        p.pop();
                    }
                }
                if zone {
                    p.extend_from_slice(b"+00");
                }
            }
            17 => {
                p.extend_from_slice(b"\\x");
                for b in self.data.as_binary::<i32>().value(r) {
                    write!(p, "{b:02x}")?;
                }
            }
            _ if matches!(self.data.data_type(), DataType::List(_) | DataType::LargeList(_)) => {
                let (inner, oid) = self.items(r)?;
                let show = FormatOptions::new().with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.f")).with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.f%:z"));
                let f = ArrayFormatter::try_new(inner.as_ref(), &show).map_err(wrong)?;
                let c = Column::new(&inner, oid, false)?;
                // (int2vector: numbers with spaces between)
                let (open, comma, close) = if self.oid == 22 { ("", ' ', "") } else { ("{", ',', "}") };
                p.extend_from_slice(open.as_bytes());
                for i in 0..inner.len() {
                    if i > 0 {
                        p.push(comma as u8);
                    }
                    if inner.is_null(i) {
                        p.extend_from_slice(b"NULL");
                        continue;
                    }
                    let mut one = Vec::new();
                    c.text(i, &f, &mut one)?;
                    let nested = matches!(inner.data_type(), DataType::List(_) | DataType::LargeList(_));
                    if !nested && (one.is_empty() || one.eq_ignore_ascii_case(b"null") || one.iter().any(|b| b"{},\"\\ \t\n\r".contains(b))) {
                        p.push(b'"');
                        for b in one {
                            if matches!(b, b'"' | b'\\') {
                                p.push(b'\\');
                            }
                            p.push(b);
                        }
                        p.push(b'"');
                    } else {
                        p.extend(one);
                    }
                }
                p.extend_from_slice(close.as_bytes());
            }
            _ => write!(p, "{}", f.value(r))?,
        }
        if matches!(self.oid, 700 | 701) {
            let long: &[u8] = match &p[at..] {
                b"inf" => b"Infinity",
                b"-inf" => b"-Infinity",
                _ => return Ok(()),
            };
            p.truncate(at);
            p.extend_from_slice(long);
        }
        Ok(())
    }

    fn bytes(&self, r: usize, f: &ArrayFormatter, p: &mut Vec<u8>) -> Result<(), Stop> {
        // PostgreSQL counts from the year 2000
        const DAYS: i32 = 10_957;
        const MICROS: i64 = DAYS as i64 * 86_400_000_000;
        match self.oid {
            16 => p.push(self.data.as_boolean().value(r) as u8),
            17 => p.extend_from_slice(self.data.as_binary::<i32>().value(r)),
            21 => p.extend_from_slice(&self.data.as_primitive::<types::Int16Type>().value(r).to_be_bytes()),
            23 => p.extend_from_slice(&self.data.as_primitive::<types::Int32Type>().value(r).to_be_bytes()),
            20 => p.extend_from_slice(&self.data.as_primitive::<types::Int64Type>().value(r).to_be_bytes()),
            700 => p.extend_from_slice(&self.data.as_primitive::<types::Float32Type>().value(r).to_be_bytes()),
            701 => p.extend_from_slice(&self.data.as_primitive::<types::Float64Type>().value(r).to_be_bytes()),
            1082 => p.extend_from_slice(&(self.data.as_primitive::<types::Date32Type>().value(r).saturating_sub(DAYS)).to_be_bytes()),
            1083 => p.extend_from_slice(&self.data.as_primitive::<types::Time64MicrosecondType>().value(r).to_be_bytes()),
            1114 | 1184 => p.extend_from_slice(&self.data.as_primitive::<types::TimestampMicrosecondType>().value(r).saturating_sub(MICROS).to_be_bytes()),
            1700 => numeric(&f.value(r).to_string(), p),
            2950 => {
                let hex = f.value(r).to_string().replace('-', "");
                let b = (0..16).map(|i| hex.get(2 * i..2 * i + 2).and_then(|h| u8::from_str_radix(h, 16).ok()));
                p.extend(b.collect::<Option<Vec<u8>>>().ok_or_else(|| wrong("not a uuid"))?);
            }
            _ if matches!(self.data.data_type(), DataType::List(_) | DataType::LargeList(_)) => {
                let (inner, oid) = self.items(r)?;
                let show = FormatOptions::new();
                let f = ArrayFormatter::try_new(inner.as_ref(), &show).map_err(wrong)?;
                let c = Column::new(&inner, oid, true)?;
                let head: &[i32] = if inner.is_empty() { &[0, 0, oid] } else { &[1, (inner.null_count() > 0) as i32, oid, inner.len() as i32, 1] };
                head.iter().for_each(|x| p.extend_from_slice(&x.to_be_bytes()));
                for i in 0..inner.len() {
                    if inner.is_null(i) {
                        p.extend_from_slice(&(-1i32).to_be_bytes());
                        continue;
                    }
                    let at = p.len();
                    p.extend_from_slice(&[0; 4]);
                    c.bytes(i, &f, p)?;
                    let n = (p.len() - at - 4) as i32;
                    p[at..at + 4].copy_from_slice(&n.to_be_bytes());
                }
            }
            3802 => {
                p.push(1); // the format's version
                write!(p, "{}", f.value(r))?
            }
            _ => write!(p, "{}", f.value(r))?,
        }
        Ok(())
    }
}

/// A decimal in PostgreSQL's binary form: digits of base 10,000 around the point.
fn numeric(s: &str, p: &mut Vec<u8>) {
    let (sign, s) = s.strip_prefix('-').map_or((0u16, s), |s| (0x4000, s));
    let (whole, part) = s.split_once('.').unwrap_or((s, ""));
    let whole = whole.trim_start_matches('0');
    let text = format!("{}{whole}{part}{}", "0".repeat((4 - whole.len() % 4) % 4), "0".repeat((4 - part.len() % 4) % 4));
    let mut digits: Vec<i16> = text.as_bytes().chunks(4).map(|c| c.iter().fold(0, |n, d| n * 10 + (d - b'0') as i16)).collect();
    let mut weight = whole.len().div_ceil(4) as i16 - 1;
    while digits.last() == Some(&0) {
        digits.pop();
    }
    let zeros = digits.iter().take_while(|d| **d == 0).count();
    digits.drain(..zeros);
    weight -= zeros as i16;
    if digits.is_empty() {
        weight = 0;
    }
    p.extend_from_slice(&(digits.len() as i16).to_be_bytes());
    p.extend_from_slice(&weight.to_be_bytes());
    p.extend_from_slice(&(if digits.is_empty() { 0 } else { sign }).to_be_bytes());
    p.extend_from_slice(&(part.len() as i16).to_be_bytes());
    digits.iter().for_each(|d| p.extend_from_slice(&d.to_be_bytes()));
}

/// The inverse of `numeric`.
fn numeric_text(b: &[u8]) -> Option<String> {
    let at = |i: usize| b.get(i * 2..i * 2 + 2).map(|x| i16::from_be_bytes([x[0], x[1]]));
    let (n, weight, sign, scale) = (at(0)? as usize, at(1)? as i32, at(2)? as u16, at(3)?.max(0) as usize);
    if sign == 0xC000 {
        return None; // NaN
    }
    let digit = |i: i32| if (0..n as i32).contains(&i) { at(4 + i as usize) } else { Some(0) };
    let mut s = String::from(if sign == 0x4000 { "-" } else { "" });
    if weight < 0 {
        s.push('0');
    }
    for i in 0..=weight {
        s += &if i == 0 { digit(i)?.to_string() } else { format!("{:04}", digit(i)?) };
    }
    if scale > 0 {
        let mut f = String::new();
        let mut i = weight + 1;
        while f.len() < scale {
            f += &format!("{:04}", if i < 0 { 0 } else { digit(i)? });
            i += 1;
        }
        s.push('.');
        s += &f[..scale];
    }
    Some(s)
}

fn quoted(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// A list sent in its binary form as text: `{"1","2",NULL}`. None: not one.
fn list_told(b: &[u8], of: i32) -> Option<Result<String, Fault>> {
    let mut at = 0usize;
    let mut next = |n: usize| {
        let s = b.get(at..at.checked_add(n)?)?;
        at += n;
        Some(s)
    };
    let mut head = [0; 3];
    for h in &mut head {
        *h = i32::from_be_bytes(next(4)?.try_into().ok()?);
    }
    let dimensions = head[0];
    if dimensions == 0 {
        return Some(Ok("{}".into()));
    }
    if dimensions != 1 {
        return Some(Err(("0A000", "lists of lists are not supported".into())));
    }
    let n = i32::from_be_bytes(next(4)?.try_into().ok()?);
    next(4)?; // (the first place's number)
    let mut out = Vec::new();
    for _ in 0..n {
        let len = i32::from_be_bytes(next(4)?.try_into().ok()?);
        if len < 0 {
            out.push("NULL".to_string());
            continue;
        }
        match told(next(len as usize)?, of, true) {
            Ok(t) => out.push(format!("\"{}\"", t.replace('\\', "\\\\").replace('"', "\\\""))),
            Err(e) => return Some(Err(e)),
        }
    }
    Some(Ok(format!("{{{}}}", out.join(","))))
}

/// A parameter's value as PostgreSQL writes it.
pub fn told(b: &[u8], oid: i32, binary: bool) -> Result<String, Fault> {
    let bad = || ("22P02", format!("a parameter of type {oid} has a value that is not one"));
    if let (true, Some((of, _))) = (binary, pgcat::element_of(oid)) {
        return list_told(b, of).unwrap_or_else(|| Err(bad()));
    }
    Ok(if binary {
        let int = || match b.len() {
            2 => Some(i16::from_be_bytes(b.try_into().ok()?) as i64),
            4 => Some(i32::from_be_bytes(b.try_into().ok()?) as i64),
            8 => Some(i64::from_be_bytes(b.try_into().ok()?)),
            _ => None,
        };
        let time = |days: i64, us: i64| {
            use datafusion::arrow::array::TimestampMicrosecondArray;
            let a = TimestampMicrosecondArray::from(vec![(days + 10_957).checked_mul(86_400_000_000)?.checked_add(us)?]);
            Some(datafusion::arrow::util::display::array_value_to_string(&a, 0).ok()?.replace('T', " "))
        };
        match oid {
            16 => (b == [1]).to_string(),
            17 => return Ok(format!("\\x{}", b.iter().map(|x| format!("{x:02x}")).collect::<String>())),
            20 | 21 | 23 | 26 => int().ok_or_else(bad)?.to_string(),
            700 => f32::from_be_bytes(b.try_into().map_err(|_| bad())?).to_string(),
            701 => f64::from_be_bytes(b.try_into().map_err(|_| bad())?).to_string(),
            1082 | 1114 | 1184 if matches!((b.len(), int()), (4, Some(n)) if n == i32::MIN as i64 || n == i32::MAX as i64) || matches!((b.len(), int()), (8, Some(i64::MIN | i64::MAX))) => {
                return Err(("0A000", "infinite dates and times are not supported".into()));
            }
            1082 => time(int().ok_or_else(bad)?, 0).ok_or_else(bad)?[..10].to_string(),
            1114 | 1184 => time(0, int().ok_or_else(bad)?).ok_or_else(bad)?,
            1700 => numeric_text(b).ok_or_else(bad)?,
            2950 if b.len() == 16 => b.iter().enumerate().map(|(i, x)| format!("{}{x:02x}", if matches!(i, 4 | 6 | 8 | 10) { "-" } else { "" })).collect(),
            3802 if b.first() == Some(&1) => String::from_utf8(b[1..].to_vec()).map_err(|_| bad())?,
            0 | 18 | 19 | 25 | 114 | 1042 | 1043 => String::from_utf8(b.to_vec()).map_err(|_| bad())?,
            _ => return Err(("0A000", format!("binary parameters of type {oid} are not supported"))),
        }
    } else {
        String::from_utf8(b.to_vec()).map_err(|_| bad())?
    })
}

/// Digits, and those after the point, of a number that a decimal can hold as it is written.
fn as_decimal(t: &str) -> Option<(usize, usize)> {
    let plain = t.chars().all(|c| c.is_ascii_digit() || "+-.".contains(c)) && t.parse::<f64>().is_ok();
    let bare = t.trim_start_matches(['+', '-']);
    let (whole, part) = bare.split_once('.').unwrap_or((bare, ""));
    let digits = whole.trim_start_matches('0').len() + part.len();
    (plain && digits <= 38).then_some((digits.max(1), part.len()))
}

/// A parameter's value for a kept plan, of the type its text (`literal`) would have. None: of a
/// type that is only taken as text.
fn value(v: Option<&[u8]>, oid: i32, binary: bool) -> Option<ScalarValue> {
    use datafusion::arrow::datatypes::TimeUnit;
    let Some(b) = v else { return Some(ScalarValue::Null) };
    let text = told(b, oid, binary).ok()?;
    let as_type = |t: DataType, s: &str| ScalarValue::from(s).cast_to(&t).ok().filter(|v| !v.is_null());
    match oid {
        20 | 21 | 23 | 26 => Some(ScalarValue::Int64(Some(text.trim().parse().ok()?))),
        1700 => {
            let (p, s) = as_decimal(text.trim())?;
            as_type(DataType::Decimal128(p as u8, s as i8), text.trim())
        }
        700 | 701 => Some(ScalarValue::Float64(Some(text.trim().parse().ok()?))),
        16 => Some(ScalarValue::Boolean(Some(match text.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "1" | "on" | "yes" => true,
            "f" | "false" | "0" | "off" | "no" => false,
            _ => return None,
        }))),
        1082 => as_type(DataType::Date32, &text),
        1114 | 1184 => as_type(DataType::Timestamp(TimeUnit::Nanosecond, None), &text),
        0 | 18 | 19 | 25 | 114 | 1042 | 1043 | 2950 | 3802 => Some(ScalarValue::from(text)),
        _ => None,
    }
}

/// A parameter's value as SQL text. Values are checked against their type: nothing a client
/// binds can become SQL of its own.
fn literal(v: Option<&[u8]>, oid: i32, binary: bool) -> Result<String, Fault> {
    let bad = || ("22P02", format!("a parameter of type {oid} has a value that is not one"));
    let Some(b) = v else { return Ok("NULL".into()) };
    let text = told(b, oid, binary)?;
    if let Some((_, name)) = pgcat::element_of(oid) {
        return Ok(format!("CAST({} AS {name}[])", quoted(&text)));
    }
    Ok(match oid {
        20 | 21 | 23 | 26 => format!("({})", text.trim().parse::<i64>().map_err(|_| bad())?),
        700 | 701 | 1700 => {
            let t = text.trim();
            let n: f64 = t.parse().map_err(|_| bad())?;
            let plain = t.chars().all(|c| c.is_ascii_digit() || "+-.eE".contains(c));
            if let (1700, Some((digits, part))) = (oid, as_decimal(t)) {
                // (a bare 1.50 would be a double)
                format!("CAST({} AS DECIMAL({digits}, {part}))", quoted(t))
            } else if oid == 1700 && n.is_finite() && plain {
                format!("({t})")
            } else {
                // (a double stays one: a bare 5 or 0.3 would be a whole number or a decimal)
                format!("CAST({} AS DOUBLE)", quoted(t))
            }
        }
        16 => match text.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "1" | "on" | "yes" => "TRUE".into(),
            "f" | "false" | "0" | "off" | "no" => "FALSE".into(),
            _ => return Err(bad()),
        },
        17 => {
            let hex = text.strip_prefix("\\x").filter(|h| h.len() % 2 == 0 && h.chars().all(|c| c.is_ascii_hexdigit())).ok_or_else(bad)?;
            format!("X'{hex}'")
        }
        1082 => format!("CAST({} AS DATE)", quoted(crate::sql::apptables::day(&text))),
        1114 | 1184 => format!("CAST({} AS TIMESTAMP)", quoted(&text)),
        _ => quoted(&text),
    })
}

/// Where `$1`, `$2` .. are in `sql`, outside texts, quoted names and comments: start, end, number.
fn marks(sql: &str) -> Vec<(usize, usize, usize)> {
    let b = sql.as_bytes();
    let (mut i, mut out) = (0, Vec::new());
    let past = |i: usize, end: &str| sql.get(i..).and_then(|s| s.find(end)).map_or(b.len(), |n| i + n + end.len());
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c >= 128;
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' => {
                // E'..' takes a backslash before a quote
                let escapes = b[i] == b'\'' && i > 0 && matches!(b[i - 1], b'e' | b'E') && (i < 2 || !word(b[i - 2]));
                let q = b[i];
                i += 1;
                while i < b.len() && b[i] != q {
                    i += if escapes && b[i] == b'\\' { 2 } else { 1 };
                }
                i += 1;
            }
            b'-' if b.get(i + 1) == Some(&b'-') => i = past(i, "\n"),
            b'/' if b.get(i + 1) == Some(&b'*') => {
                let mut deep = 1;
                i += 2;
                while i < b.len() && deep > 0 {
                    match (b[i], b.get(i + 1)) {
                        (b'*', Some(b'/')) => (deep, i) = (deep - 1, i + 2),
                        (b'/', Some(b'*')) => (deep, i) = (deep + 1, i + 2),
                        _ => i += 1,
                    }
                }
            }
            b'$' if i == 0 || !word(b[i - 1]) => {
                let end = (i + 1..b.len()).find(|&j| !b[j].is_ascii_digit()).unwrap_or(b.len());
                if end > i + 1 {
                    out.push((i, end, sql[i + 1..end].parse().unwrap_or(0)));
                    i = end;
                } else {
                    // $tag$ .. $tag$
                    let end = (i + 1..b.len()).find(|&j| !word(b[j])).unwrap_or(b.len());
                    i = if b.get(end) == Some(&b'$') { past(end + 1, &sql[i..=end]) } else { end };
                }
            }
            _ => i += 1,
        }
    }
    out
}

fn bound(sql: &str, vals: &[String]) -> Result<String, Fault> {
    let (mut out, mut at) = (String::with_capacity(sql.len()), 0);
    for (from, to, n) in marks(sql) {
        let v = n.checked_sub(1).and_then(|n| vals.get(n)).ok_or_else(|| ("42P02", format!("there is no parameter ${n}")))?;
        out += &sql[at..from];
        // (`FETCH FIRST (5) ROWS`: the parser takes a bare number only)
        let last = out.trim_end().rsplit(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
        let bare = v.strip_prefix('(').and_then(|v| v.strip_suffix(')')).filter(|v| v.bytes().all(|b| b.is_ascii_digit()));
        out += bare.filter(|_| last.eq_ignore_ascii_case("first") || last.eq_ignore_ascii_case("next")).unwrap_or(v);
        at = to;
    }
    Ok(out + &sql[at..])
}

fn parse(sql: &str) -> Option<Vec<Statement>> {
    let all = crate::sql::pgforms::parsed(sql).ok()?;
    all.into_iter().map(|s| if let DFStatement::Statement(s) = s { Some(*s) } else { None }).collect()
}

/// `sql` with at most `n` rows, where it is a query without a smaller LIMIT of its own. A
/// client that shows 200 rows must not make the server read a whole table.
pub fn at_most(sql: &str, n: usize) -> Option<String> {
    let mut all = parse(sql)?;
    let [Statement::Query(q)] = all.as_mut_slice() else { return None };
    if q.fetch.is_some() {
        return None;
    }
    let most = Expr::Value(Value::Number(n.to_string(), false).into());
    match &mut q.limit_clause {
        None => q.limit_clause = Some(LimitClause::LimitOffset { limit: Some(most), offset: None, limit_by: vec![] }),
        Some(LimitClause::LimitOffset { limit, limit_by, .. }) if limit_by.is_empty() => match limit {
            None => *limit = Some(most),
            Some(Expr::Value(v)) if matches!(&v.value, Value::Number(x, _) if x.parse::<usize>().is_ok_and(|x| x > n)) => *limit = Some(most),
            _ => return None,
        },
        _ => return None,
    }
    Some(all[0].to_string())
}

/// What a statement gives.
enum Answer {
    Rows(SqlOutput),
    Done(String),
    Empty,
}

/// The connections that can be cancelled: number, secret, and what wakes the waiting query.
static LIVE: Mutex<Vec<(i32, i32, Arc<Notify>)>> = Mutex::new(Vec::new());

struct Registered(i32);
impl Drop for Registered {
    fn drop(&mut self) {
        LIVE.lock().unwrap().retain(|x| x.0 != self.0);
        CANCEL.with(|c| *c.borrow_mut() = None);
    }
}

fn register() -> (Registered, i32) {
    static NEXT: AtomicI32 = AtomicI32::new(1);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let mut s = [0u8; 4];
    getrandom::fill(&mut s).expect("the system's random numbers");
    let (secret, wake) = (i32::from_be_bytes(s), Arc::new(Notify::new()));
    LIVE.lock().unwrap().push((id, secret, wake.clone()));
    CANCEL.with(|c| *c.borrow_mut() = Some(wake));
    (Registered(id), secret)
}

struct Prepared {
    sql: String,
    template: Option<Arc<Template>>,
    types: Vec<i32>,
}

struct Portal {
    sql: String,
    /// The same with its values apart, for kept plans
    given: Option<Given>,
    formats: Vec<i16>,
    /// The columns the client was told
    told: Option<SchemaRef>,
    /// Rows read and not sent: batches, and where in the first
    held: std::collections::VecDeque<RecordBatch>,
    at: usize,
    from: Option<Rows>,
    started: bool,
    named: bool,
    /// How it ends, if not with SELECT and the rows sent
    tag: Option<String>,
}

struct Client {
    engine: Arc<SqlEngine>,
    role: Role,
    user: String,
    session: Session,
    settings: HashMap<String, String>,
    prepared: HashMap<String, Prepared>,
    /// Texts prepared before: many clients prepare the same one again under no name.
    templates: HashMap<String, Option<Arc<Template>>>,
    portals: HashMap<String, Portal>,
    notices: Vec<Fault>,
    /// What functions said: level and text.
    said: Vec<(String, String)>,
}

impl Client {
    /// Runs one statement.
    fn run(&mut self, sql: &str) -> Result<Answer, Stop> {
        let r = self.run_one(sql);
        if r.is_err() {
            self.session.fail();
        }
        r
    }

    fn run_one(&mut self, sql: &str) -> Result<Answer, Stop> {
        let bare = sql.trim().trim_end_matches(';').trim_end();
        let words: Vec<String> = bare.split(|c: char| c.is_whitespace() || c == '=' || c == ';').filter(|w| !w.is_empty()).take(6).map(|w| w.to_ascii_uppercase()).collect();
        let word = |i: usize| words.get(i).map_or("", |w| w.as_str());
        match word(0) {
            "" => return Ok(Answer::Empty),
            "SET" => return self.set(bare).map(|_| Answer::Done(if bare.trim_start().get(3..).is_some_and(|r| r.trim_start().to_ascii_uppercase().starts_with("CONSTRAINTS")) { "SET CONSTRAINTS".into() } else { "SET".into() })),
            "RESET" => {
                if word(1) == "ALL" {
                    self.settings.remove("default_transaction_read_only");
                    self.session.reset_timeouts(None);
                } else {
                    let name = word(1).to_ascii_lowercase();
                    if matches!(name.as_str(), "statement_timeout" | "lock_timeout") {
                        self.session.reset_timeouts(Some(&name));
                    }
                    self.settings.remove(&name);
                }
                return Ok(Answer::Done("RESET".into()));
            }
            // (there are no cursors to leave open)
            "CLOSE" if word(1) == "ALL" => return Ok(Answer::Done("CLOSE CURSOR ALL".into())),
            "DISCARD" => {
                // (a pool hands the connection to its next user: nothing of the last one's stays)
                if word(1) == "ALL" {
                    self.settings.clear();
                    self.session.reset_timeouts(None);
                }
                return Ok(Answer::Done("DISCARD ALL".into()));
            }
            "DEALLOCATE" => return Ok(Answer::Done("DEALLOCATE".into())),
            "UNLISTEN" => return Ok(Answer::Done("UNLISTEN".into())),
            "SHOW" => {
                let name = if (word(1), word(2)) == ("TRANSACTION", "ISOLATION") { "transaction_isolation".to_string() } else { bare[4..].trim().trim_matches('"').to_string() };
                if let Some((n, v)) = self.setting(&name) {
                    use datafusion::arrow::{array::StringArray, datatypes::{Field, Schema}};
                    let schema = Arc::new(Schema::new(vec![Field::new(n, DataType::Utf8, false)]));
                    let b = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec![v]))]).map_err(wrong)?;
                    return Ok(Answer::Rows(SqlOutput { schema, batches: vec![b], fast_path_aggregates: 0, tag: "SHOW".into(), explain: None }));
                }
            }
            _ => {}
        }
        let mut whole = parse(bare);
        if let Some([st]) = whole.as_deref_mut() {
            if pgcat::answers(st) {
                return Ok(Answer::Rows(self.engine.system_query(&self.session, st, &self.user)?));
            }
            if !matches!(st, Statement::Query(_)) && pgcat::without_public(st) {
                return self.engine_run(&st.to_string());
            }
        }
        self.engine_run(bare)
    }

    /// Runs a prepared statement by its kept plans; None: nothing has happened, it needs its text.
    fn run_given(&mut self, g: Given, sql: &str) -> Result<Option<Answer>, Stop> {
        self.session.given = Some(g);
        let r = self.engine.execute_in(&mut self.session, sql.trim().trim_end_matches(';').trim_end(), self.role);
        self.session.given = None;
        if matches!(&r, Err(SqlError::Failed(m)) if m == NEEDS_TEXT) {
            return Ok(None);
        }
        let r = self.answered(r);
        if r.is_err() {
            self.session.fail();
        }
        r.map(Some)
    }

    fn engine_run(&mut self, sql: &str) -> Result<Answer, Stop> {
        let r = self.engine.execute_in(&mut self.session, sql, self.role);
        self.answered(r)
    }

    fn answered(&mut self, r: Result<SqlOutput, SqlError>) -> Result<Answer, Stop> {
        self.said.append(&mut self.session.notes);
        let out = match r {
            Err(SqlError::Failed(m) | SqlError::Forbidden(m)) if self.session.code.is_some() => return Err((kept(self.session.code.take().expect("just seen")), m).into()),
            r => r?,
        };
        Ok(if ["SELECT", "INSERT", "UPDATE", "DELETE"].iter().any(|w| out.tag.starts_with(w)) && !out.schema.fields().is_empty() { Answer::Rows(out) } else { Answer::Done(out.tag) })
    }

    fn setting(&self, name: &str) -> Option<(String, String)> {
        if ["transaction_isolation", "default_transaction_isolation"].contains(&name.to_ascii_lowercase().as_str()) && self.session.repeatable {
            return Some((name.to_string(), if self.session.serializable { "serializable" } else { "repeatable read" }.into()));
        }
        // (the timeouts in force, as SET, SET LOCAL and RESET left them)
        let ms = |d: Option<std::time::Duration>| d.filter(|d| !d.is_zero()).map_or("0".to_string(), |d| format!("{}ms", d.as_millis()));
        match name.to_ascii_lowercase().as_str() {
            "statement_timeout" => return Some((name.to_string(), ms(self.session.stmt_timeout.or(self.engine.query_timeout)))),
            "lock_timeout" => return Some((name.to_string(), ms(self.session.lock_timeout))),
            _ => {}
        }
        let own = self.settings.get(&name.to_ascii_lowercase()).map(|v| (name.to_string(), v.clone()));
        own.or_else(|| pgcat::SETTINGS.iter().find(|s| s.0.eq_ignore_ascii_case(name)).map(|s| (s.0.to_string(), s.1.to_string())))
    }

    /// `SET ..`: what clients send on connecting is taken; what would change how SpeedyDB works
    /// and does not is an error or a notice, never a silent yes.
    fn set(&mut self, sql: &str) -> Result<(), Stop> {
        let rest = sql[3..].trim_start();
        let up = rest.to_ascii_uppercase();
        if up.contains("TRANSACTION ") && !up.contains('=') || up.starts_with("SESSION CHARACTERISTICS") {
            if up.contains("READ ONLY") && up.starts_with("SESSION") {
                self.settings.insert("default_transaction_read_only".into(), "on".into());
            }
            if up.contains("READ WRITE") {
                self.settings.remove("default_transaction_read_only");
            }
            if let Some(l) = up.split("ISOLATION LEVEL ").nth(1) {
                return self.session.set_isolation(l, up.starts_with("SESSION")).map_err(|m| ("0A000", m).into());
            }
            return Ok(());
        }
        // (nobody can take another's place here, so everybody is who they were)
        if up == "SESSION AUTHORIZATION DEFAULT" || up == "ROLE NONE" {
            return Ok(());
        }
        if up.starts_with("CONSTRAINTS ") {
            let (names, how) = rest[12..].trim().rsplit_once(char::is_whitespace).ok_or(("42601", format!("cannot read: {sql}")))?;
            let deferred = match how.to_ascii_uppercase().as_str() {
                "DEFERRED" => true,
                "IMMEDIATE" => false,
                _ => return Err(("42601", format!("cannot read: {sql}")).into()),
            };
            let one = |n: &str| {
                let n = n.trim().trim_start_matches("public.");
                if n.starts_with('"') { n.trim_matches('"').replace("\"\"", "\"") } else { n.to_lowercase() }
            };
            let names: Vec<String> = if names.trim().eq_ignore_ascii_case("all") { vec![] } else { names.split(',').map(one).collect() };
            return Ok(self.session.set_constraints(&names, deferred)?);
        }
        let cut = |s: &str| ["SESSION ", "LOCAL "].iter().find_map(|w| s.get(..w.len()).filter(|x| x.eq_ignore_ascii_case(w)).map(|_| s[w.len()..].trim_start().to_string())).unwrap_or(s.to_string());
        let local = rest.get(..6).is_some_and(|x| x.eq_ignore_ascii_case("LOCAL "));
        let rest = cut(rest);
        let (name, val) = if let Some(z) = rest.get(..10).filter(|x| x.eq_ignore_ascii_case("time zone ")) {
            ("timezone".to_string(), rest[z.len()..].to_string())
        } else {
            let lower = rest.to_ascii_lowercase();
            let (i, n) = lower.find('=').map(|i| (i, 1)).or_else(|| lower.find(" to ").map(|i| (i, 4))).ok_or(("42601", format!("cannot read: {sql}")))?;
            (lower[..i].trim().trim_matches('"').to_string(), rest[i + n..].to_string())
        };
        let val = val.trim().trim_matches('\'').to_string();
        match name.as_str() {
            "transaction_isolation" | "default_transaction_isolation" => return self.session.set_isolation(&val, name.starts_with("default")).map_err(|m| ("0A000", m).into()),
            "client_encoding" | "names" if !matches!(val.to_ascii_uppercase().as_str(), "UTF8" | "UTF-8" | "UNICODE" | "DEFAULT") => return Err(("22023", format!("only UTF8 is supported, not {val}")).into()),
            "timezone" if !matches!(val.to_ascii_uppercase().as_str(), "UTC" | "GMT" | "Z" | "ETC/UTC" | "DEFAULT") => {
                self.notices.push(("01000", format!("SpeedyDB works in UTC; time zone {val} is not used")));
                return Ok(());
            }
            "statement_timeout" | "lock_timeout" if local && !self.session.before_local_timeout() => {
                self.notices.push(("25P01", "SET LOCAL can only be used in transaction blocks".into()));
                return Ok(());
            }
            "statement_timeout" => {
                let d = parse_pg_timeout(&val).map_err(|m| ("22023", m))?;
                self.session.stmt_timeout = d;
            }
            "lock_timeout" => {
                let d = parse_pg_timeout(&val).map_err(|m| ("22023", m))?;
                self.session.lock_timeout = d.filter(|x| !x.is_zero());
            }
            "search_path" if !val.to_ascii_lowercase().contains("public") => self.notices.push(("01000", "tables are always looked up in public".into())),
            "client_encoding" | "names" | "timezone" | "search_path" | "extra_float_digits" | "application_name" | "datestyle" | "intervalstyle" | "idle_in_transaction_session_timeout" | "idle_session_timeout" | "client_min_messages" | "bytea_output"
            | "standard_conforming_strings" | "row_security" | "synchronize_seqscans" | "default_transaction_read_only" | "ssl_renegotiation_limit" | "jit" => {}
            _ => return Err(("42704", format!("unrecognized configuration parameter \"{name}\"")).into()),
        }
        if name == "default_transaction_read_only" && matches!(val.to_ascii_lowercase().as_str(), "off" | "false" | "0" | "default") {
            self.settings.remove(&name);
        } else if !matches!(name.as_str(), "timezone" | "search_path" | "names" | "client_encoding" | "datestyle" | "intervalstyle" | "statement_timeout" | "lock_timeout") {
            self.settings.insert(name, val);
        }
        Ok(())
    }

    fn effective(&self) -> Role {
        if self.settings.contains_key("default_transaction_read_only") { Role::Reader } else { self.role }
    }

    /// Whether the client's statement is answered here, not by the engine's tables.
    fn is_small(&self, sql: &str) -> bool {
        let first = sql.trim_start().split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("").to_ascii_uppercase();
        first == "SHOW" || matches!(parse(sql).as_deref(), Some([st]) if pgcat::answers(st))
    }

    /// The columns of a statement that is not run yet (None: no rows).
    fn columns(&mut self, sql: &str) -> Result<Option<SchemaRef>, Stop> {
        Ok(self.own_columns(sql)?.map(|s| called(s, sql)))
    }

    fn own_columns(&mut self, sql: &str) -> Result<Option<SchemaRef>, Stop> {
        let first = sql.trim_start().trim_start_matches('(').split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("").to_ascii_uppercase();
        if self.is_small(sql) {
            return Ok(match self.run(sql)? {
                Answer::Rows(o) => Some(o.schema),
                _ => None,
            });
        }
        // (a comment before the statement: let the engine see)
        let returns = matches!(first.as_str(), "INSERT" | "UPDATE" | "DELETE") && sql.to_ascii_uppercase().contains("RETURNING");
        if !returns && !matches!(first.as_str(), "SELECT" | "WITH" | "VALUES" | "TABLE" | "EXPLAIN" | "DESCRIBE" | "") {
            return Ok(None);
        }
        if sql.trim().trim_end_matches(';').trim().is_empty() {
            return Ok(None);
        }
        let r = self.engine.describe(&self.session, sql.trim().trim_end_matches(';'), self.effective());
        if r.is_err() {
            self.session.fail();
        }
        Ok(r?)
    }

    /// Runs a portal (`most` rows at a time; 0: all) and sends its rows.
    fn execute<W: Write>(&mut self, name: &str, most: usize, out: &mut Out<W>, input: &mut dyn Read) -> Result<(), Stop> {
        let mut p = self.portals.remove(name).ok_or_else(|| ("34000", format!("portal \"{name}\" does not exist")))?;
        let r = match crate::copy::parse(&p.sql).filter(|_| !p.started) {
            Some(c) => {
                p.started = true;
                c.map_err(Stop::from).and_then(|c| self.copy(c, out, input))
            }
            None => self.run_portal(&mut p, most, out),
        };
        self.portals.insert(name.to_string(), p);
        r
    }

    fn run_portal<W: Write>(&mut self, p: &mut Portal, most: usize, out: &mut Out<W>) -> Result<(), Stop> {
        if !p.started {
            p.started = true;
            let query = p.told.is_some() && (p.given.is_some() || !self.is_small(&p.sql));
            if most > 0 && p.named && query && !self.session.failed() {
                // the client comes back for more: rows as they are read
                p.from = {
                    let role = self.effective();
                    self.engine.open_rows(&mut self.session, p.sql.trim().trim_end_matches(';'), role)
                }?;
            }
            if p.from.is_none() {
                // (one more than asked for, to know whether there are more)
                let cut = if most > 0 && !p.named && query { at_most(p.sql.trim().trim_end_matches(';'), most + 1) } else { None };
                let apart = match p.given.take().filter(|_| cut.is_none()) {
                    Some(g) => self.run_given(g, &p.sql)?,
                    None => None,
                };
                let answer = match apart {
                    Some(a) => a,
                    None => self.run(cut.as_deref().unwrap_or(&p.sql))?,
                };
                match answer {
                    Answer::Empty => return Ok(out.msg(b'I', &[])?),
                    Answer::Done(tag) => return Ok(out.msg(b'C', format!("{tag}\0").as_bytes())?),
                    Answer::Rows(o) => {
                        p.tag = Some(o.tag).filter(|t| !t.starts_with("SELECT"));
                        p.held.extend(o.batches)
                    }
                }
            }
        }
        let mut sent = 0;
        loop {
            let Some(b) = p.held.front() else {
                match p.from.as_mut().map(|f| self.engine.more(f)).transpose()?.flatten() {
                    Some(b) => p.held.push_back(b),
                    None => break,
                }
                continue;
            };
            let left = b.num_rows() - p.at;
            if left == 0 {
                p.held.pop_front();
                p.at = 0;
                continue;
            }
            if most > 0 && sent == most {
                return Ok(out.msg(b's', &[])?); // more to come
            }
            let n = if most > 0 { left.min(most - sent) } else { left };
            let b = match &p.told {
                Some(t) => as_told(b, t)?,
                None => b.clone(),
            };
            out.rows(&b, p.at, p.at + n, &p.formats)?;
            p.at += n;
            sent += n;
        }
        let tag = p.tag.clone().unwrap_or_else(|| format!("SELECT {sent}"));
        Ok(out.msg(b'C', format!("{tag}\0").as_bytes())?)
    }

    fn copy<W: Write>(&mut self, c: crate::copy::Copy, out: &mut Out<W>, input: &mut dyn Read) -> Result<(), Stop> {
        let r = if c.to { self.copy_out(c, out) } else { self.copy_in(c, out, input) };
        if r.is_err() {
            self.session.fail();
        }
        out.msg(b'C', format!("COPY {}\0", r?).as_bytes())?;
        Ok(())
    }

    /// `COPY .. FROM STDIN`: reads the client's rows here, up to its last.
    fn copy_in<W: Write>(&mut self, c: crate::copy::Copy, out: &mut Out<W>, input: &mut dyn Read) -> Result<u64, Stop> {
        use crate::copy::{Format, Reader, What};
        let What::Table(table, columns) = &c.what else { return Err(("42601", "COPY FROM needs a table".to_string()).into()) };
        let role = self.role;
        let engine = self.engine.clone();
        let mut load = engine.copy_begin(&mut self.session, table, columns, role).map_err(|e| self.fault(e))?;
        let of: Vec<(String, i32)> = load.fields.iter().map(|f| (f.name().clone(), oid_of(f))).collect();
        let mut gone = out.msg(b'G', &copy_head(c.how.format == Format::Binary, of.len())).and_then(|_| out.0.flush()).err();
        let mut rows = Reader::new(c.how, of);
        let coded = |(code, text): Fault| SqlError::Failed(format!("\u{1}{code}\u{1}{text}\u{1}"));
        let mut read = || -> Result<(), SqlError> {
            while gone.is_none() {
                let Some((tag, body)) = read_msg(input, MOST_BYTES) else { break };
                match tag {
                    b'd' => rows.push(&body).map_err(coded)?,
                    b'c' => rows.finish().map_err(coded)?,
                    b'f' => return Err(coded(("57014", format!("COPY from stdin failed: {}", Msg(&body).text().unwrap_or_default())))),
                    b'H' | b'S' => continue,
                    _ => return Err(coded(("08P01", format!("unexpected message type {:?} during COPY from stdin", tag as char)))),
                }
                if tag == b'c' || rows.full() && !load.whole {
                    let (cols, lines) = rows.take();
                    engine.copy_put(&mut self.session, &mut load, cols, &lines, role)?;
                }
                if tag == b'c' {
                    return Ok(());
                }
            }
            gone.get_or_insert(std::io::ErrorKind::UnexpectedEof.into());
            Err(SqlError::Failed("the client has gone".into()))
        };
        let r = read();
        let r = engine.copy_end(&mut self.session, load, r, role);
        self.said.append(&mut self.session.notes);
        match gone {
            Some(e) => Err(Stop::Io(e)),
            None => r.map_err(|e| self.fault(e)),
        }
    }

    fn fault(&mut self, e: SqlError) -> Stop {
        match (self.session.code.take(), e) {
            (Some(c), SqlError::Failed(m) | SqlError::Forbidden(m)) => (kept(c), m).into(),
            (None, e) => e.into(),
        }
    }

    /// `COPY .. TO STDOUT`: the rows as they are read.
    fn copy_out<W: Write>(&mut self, c: crate::copy::Copy, out: &mut Out<W>) -> Result<u64, Stop> {
        use crate::copy::{BINARY_HEAD, Format, What};
        let sql = match &c.what {
            What::Table(t, cols) if cols.is_empty() => format!("SELECT * FROM {t}"),
            What::Table(t, cols) => format!("SELECT {} FROM {t}", cols.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(", ")),
            What::Query(q) => q.to_string(),
        };
        let told = self.columns(&sql)?.ok_or_else(|| ("0A000", "COPY query must return rows".to_string()))?;
        let small = self.session.failed() || self.is_small(&sql);
        let mut from = if small { None } else { self.engine.open_rows(&mut self.session, &sql, self.role)? };
        let mut held = std::collections::VecDeque::new();
        if from.is_none() {
            match self.run(&sql)? {
                Answer::Rows(o) => held.extend(o.batches),
                _ => return Err(("0A000", "COPY query must return rows".to_string()).into()),
            }
        }
        let binary = c.how.format == Format::Binary;
        let names: Vec<String> = told.fields().iter().map(|f| f.name().clone()).collect();
        out.msg(b'H', &copy_head(binary, names.len()))?;
        let mut line = Vec::new();
        if binary {
            out.msg(b'd', BINARY_HEAD)?;
        } else if c.how.header {
            c.how.plain().write(&names, &names.iter().map(|n| Some(n.as_bytes())).collect::<Vec<_>>(), &mut line);
            out.msg(b'd', &line)?;
        }
        let mut n = 0;
        loop {
            let b = match (held.pop_front(), &mut from) {
                (Some(b), _) => b,
                (None, Some(f)) => match self.engine.more(f)? {
                    Some(b) => b,
                    None => break,
                },
                (None, None) => break,
            };
            let b = as_told(&b, &told)?;
            n += b.num_rows() as u64;
            if binary {
                out.rows_as(b'd', &b, 0, b.num_rows(), &[1])?;
                continue;
            }
            let cols = b.columns().iter().zip(told.fields()).map(|(c, f)| Column::new(c, oid_of(f), false)).collect::<Result<Vec<_>, _>>()?;
            let show = show();
            let fmts = cols.iter().map(|c| ArrayFormatter::try_new(c.data.as_ref(), &show)).collect::<Result<Vec<_>, _>>().map_err(wrong)?;
            let (mut vals, mut ends) = (Vec::new(), Vec::new());
            for r in 0..b.num_rows() {
                (vals.clear(), ends.clear(), line.clear());
                for (c, f) in cols.iter().zip(&fmts) {
                    let from = vals.len();
                    let null = c.data.is_null(r) || *c.data.data_type() == DataType::Null;
                    if !null {
                        c.text(r, f, &mut vals)?;
                    }
                    ends.push((!null).then_some(from..vals.len()));
                }
                c.how.write(&names, &ends.iter().map(|e| e.clone().map(|e| &vals[e])).collect::<Vec<_>>(), &mut line);
                out.msg(b'd', &line)?;
            }
        }
        if binary {
            out.msg(b'd', &(-1i16).to_be_bytes())?;
        }
        out.msg(b'c', &[])?;
        Ok(n)
    }

    /// A simple query: each of its statements in turn, up to the first error.
    fn simple<W: Write>(&mut self, sql: &str, out: &mut Out<W>, input: &mut dyn Read) -> Result<(), Stop> {
        let plain = crate::plpg::plain(sql);
        let sql = plain.as_deref().unwrap_or(sql);
        let several = crate::sql::pgforms::parsed(sql).ok().filter(|s| s.len() > 1);
        let each: Vec<String> = match several {
            Some(s) => s.iter().map(|x| x.to_string()).collect(),
            None => apart(sql),
        };
        for s in each {
            if let Some(c) = crate::copy::parse(&s) {
                self.copy(c?, out, input)?;
                continue;
            }
            match self.run(&s)? {
                Answer::Empty => out.msg(b'I', &[])?,
                Answer::Done(tag) => out.msg(b'C', format!("{tag}\0").as_bytes())?,
                Answer::Rows(o) => {
                    out.describe(&called(o.schema, &s), &[])?;
                    for b in &o.batches {
                        out.rows(b, 0, b.num_rows(), &[])?;
                    }
                    out.msg(b'C', format!("{}\0", o.tag).as_bytes())?;
                }
            }
        }
        Ok(())
    }

    /// One message of the extended protocol.
    fn extended<W: Write>(&mut self, tag: u8, m: &mut Msg, out: &mut Out<W>, input: &mut dyn Read) -> Result<(), Stop> {
        match tag {
            b'P' => {
                let (name, sql) = (m.text()?, m.text()?);
                let types = (0..m.i16()?).map(|_| m.i32()).collect::<Result<Vec<_>, _>>()?;
                let n = marks(&sql).iter().map(|x| x.2).max().unwrap_or(0).max(types.len());
                if n > 65_535 {
                    return Err(("54000", "too many parameters".to_string()).into());
                }
                let mut types = types;
                types.resize(n, 0);
                if self.templates.len() >= 500 {
                    self.templates.clear();
                }
                let template = match self.templates.get(&sql) {
                    Some(t) => t.clone(),
                    None => {
                        let t = Template::new(&sql).map(Arc::new);
                        self.templates.insert(sql.clone(), t.clone());
                        t
                    }
                };
                self.prepared.insert(name, Prepared { sql, template, types });
                out.msg(b'1', &[])?;
            }
            b'B' => {
                let (portal, name) = (m.text()?, m.text()?);
                let given = (0..m.i16()?).map(|_| m.i16()).collect::<Result<Vec<_>, _>>()?;
                let st = self.prepared.get(&name).ok_or_else(|| ("26000", format!("prepared statement \"{name}\" does not exist")))?;
                let n = m.i16()? as u16 as usize;
                let mut vals = Vec::with_capacity(n);
                let mut apart = st.template.as_ref().map(|_| Vec::with_capacity(n));
                for i in 0..n {
                    let len = m.i32()?;
                    let v = if len < 0 { None } else { Some(m.bytes(len as usize)?) };
                    let (oid, binary) = (st.types.get(i).copied().unwrap_or(0), format_of(&given, i) == 1);
                    vals.push(literal(v, oid, binary)?);
                    apart = apart.and_then(|mut a: Vec<ScalarValue>| {
                        a.push(value(v, oid, binary)?);
                        Some(a)
                    });
                }
                let formats = (0..m.i16()?).map(|_| m.i16()).collect::<Result<Vec<_>, _>>()?;
                let sql = bound(&st.sql, &vals)?;
                let given = st.template.clone().zip(apart).map(|(template, values)| Given { template, values });
                self.portals.insert(portal.clone(), Portal { sql, given, formats, told: None, held: Default::default(), at: 0, from: None, started: false, named: !portal.is_empty(), tag: None });
                out.msg(b'2', &[])?;
            }
            b'D' => {
                let (kind, name) = (m.bytes(1)?[0], m.text()?);
                if kind == b'S' {
                    let st = self.prepared.get(&name).ok_or_else(|| ("26000", format!("prepared statement \"{name}\" does not exist")))?;
                    let mut p = (st.types.len() as i16).to_be_bytes().to_vec();
                    st.types.iter().for_each(|t| p.extend_from_slice(&(if *t == 0 { 25 } else { *t }).to_be_bytes()));
                    out.msg(b't', &p)?;
                    let sql = bound(&st.sql, &vec!["NULL".to_string(); st.types.len()])?;
                    match self.columns(&sql)? {
                        Some(s) => out.describe(&s, &[])?,
                        None => out.msg(b'n', &[])?,
                    }
                } else {
                    let (sql, formats) = self.portals.get(&name).map(|p| (p.sql.clone(), p.formats.clone())).ok_or_else(|| ("34000", format!("portal \"{name}\" does not exist")))?;
                    let given = self.portals.get(&name).and_then(|p| p.given.clone());
                    let known = given.and_then(|g| Some((self.engine.describe_given(&self.session, &g)?, g.template)));
                    let told = match known {
                        Some((s, t)) => Some(named(s, t.names())),
                        None => self.columns(&sql)?,
                    };
                    match &told {
                        Some(s) => out.describe(s, &formats)?,
                        None => out.msg(b'n', &[])?,
                    }
                    self.portals.get_mut(&name).expect("just read").told = told;
                }
            }
            b'E' => {
                let (name, most) = (m.text()?, m.i32()?);
                self.execute(&name, most.max(0) as usize, out, input)?;
            }
            b'C' => {
                let (kind, name) = (m.bytes(1)?[0], m.text()?);
                if kind == b'S' { self.prepared.remove(&name).is_some() } else { self.portals.remove(&name).is_some() };
                out.msg(b'3', &[])?;
            }
            _ => return Err(("08P01", format!("unknown message {:?}", tag as char)).into()),
        }
        Ok(())
    }
}

/// The statements of a text with a `SET CONSTRAINTS` or a COPY, which the parser does not know.
fn apart(sql: &str) -> Vec<String> {
    let whole = || vec![sql.to_string()];
    let upper = sql.to_ascii_uppercase();
    if !upper.contains("CONSTRAINTS") && !upper.contains("COPY") {
        return whole();
    }
    let Ok(toks) = crate::plpg::parser::scan(sql) else { return whole() };
    let (mut out, mut from) = (Vec::new(), 0);
    for t in toks.iter().filter(|t| &sql[t.from..t.to] == ";") {
        out.push(sql[from..t.from].trim().to_string());
        from = t.to;
    }
    out.push(sql[from..].trim().to_string());
    out.retain(|s| !s.is_empty());
    if out.is_empty() { whole() } else { out }
}

/// The columns under the names PostgreSQL gives them (`count`, not `count(*)`): programs look
/// values up by them.
fn called(s: SchemaRef, sql: &str) -> SchemaRef {
    named(s, crate::sql::pgforms::names(sql).as_ref())
}

fn named(s: SchemaRef, names: Option<&Vec<String>>) -> SchemaRef {
    match names {
        Some(n) if n.len() == s.fields().len() => {
            Arc::new(datafusion::arrow::datatypes::Schema::new(s.fields().iter().zip(n).map(|(f, n)| f.as_ref().clone().with_name(n)).collect::<Vec<_>>()))
        }
        _ => s,
    }
}

/// A message's bytes, read from the front.
struct Msg<'a>(&'a [u8]);

impl<'a> Msg<'a> {
    fn bytes(&mut self, n: usize) -> Result<&'a [u8], Fault> {
        if n > self.0.len() {
            return Err(("08P01", "a message is too short".into()));
        }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    fn i16(&mut self) -> Result<i16, Fault> {
        self.bytes(2).map(|b| i16::from_be_bytes([b[0], b[1]]))
    }
    fn i32(&mut self) -> Result<i32, Fault> {
        self.bytes(4).map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn text(&mut self) -> Result<String, Fault> {
        let n = self.0.iter().position(|b| *b == 0).ok_or(("08P01", "a message is too short".to_string()))?;
        let s = String::from_utf8(self.bytes(n)?.to_vec()).map_err(|_| ("22021", "text is not UTF-8".to_string()))?;
        self.bytes(1)?;
        Ok(s)
    }
}

/// One message: its tag and bytes. None: the client has gone.
fn read_msg<R: Read + ?Sized>(r: &mut R, most: usize) -> Option<(u8, Vec<u8>)> {
    let mut head = [0u8; 5];
    r.read_exact(&mut head).ok()?;
    let len = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
    if !(4..=most).contains(&len) {
        return None;
    }
    let mut body = vec![0u8; len - 4];
    r.read_exact(&mut body).ok()?;
    Some((head[0], body))
}

fn handle_client(stream: TcpStream, engine: Arc<SqlEngine>, auth: Arc<AuthConfig>, tls: Option<Tls>) -> std::io::Result<()> {
    let _ = stream.set_nodelay(true);
    let socket = stream.try_clone()?;
    let stream = Conn::from(stream);
    let mut secure = false;
    let mut input = BufReader::new(stream.try_clone()?);
    let mut out = Out(BufWriter::with_capacity(64 << 10, stream));
    let start = loop {
        let mut len_buf = [0u8; 4];
        if input.read_exact(&mut len_buf).is_err() {
            return Ok(());
        }
        let len = u32::from_be_bytes(len_buf) as usize;
        if !(8..=65_536).contains(&len) {
            return Ok(());
        }
        let mut body = vec![0u8; len - 4];
        input.read_exact(&mut body)?;
        match u32::from_be_bytes(body[..4].try_into().unwrap()) {
            SSL_REQUEST if tls.is_some() && !secure => {
                // what came before encryption must not be taken as if it came through it
                if !input.buffer().is_empty() {
                    return Ok(());
                }
                out.0.write_all(b"S")?;
                out.0.flush()?;
                let c = Conn::secure(socket.try_clone()?, tls.as_ref().unwrap())?;
                input = BufReader::new(c.try_clone()?);
                out = Out(BufWriter::with_capacity(64 << 10, c));
                secure = true;
            }
            SSL_REQUEST | GSS_REQUEST => {
                out.0.write_all(b"N")?;
                out.0.flush()?;
            }
            CANCEL_REQUEST if body.len() == 12 => {
                let n = |i: usize| i32::from_be_bytes(body[i..i + 4].try_into().unwrap());
                if let Some(x) = LIVE.lock().unwrap().iter().find(|x| (x.0, x.1) == (n(4), n(8))) {
                    x.2.notify_waiters();
                }
                return Ok(());
            }
            PROTO_V3 => break body.split_off(4),
            _ => return Ok(()),
        }
    };
    let mut start = Msg(&start);
    let mut given = HashMap::new();
    while let (Ok(k), Ok(v)) = (start.text(), start.text()) {
        given.insert(k, v);
    }

    if tls.is_some() && !secure && !crate::net::from_here(&socket) {
        out.say(b'E', "FATAL", &("28000", "this server takes encrypted connections only: use sslmode=require".into()))?;
        return out.0.flush();
    }
    let user = given.get("user").cloned().unwrap_or_else(|| "speedydb".into());
    let given_user = engine.rows_store().and_then(|s| s.acl().user(&user).filter(|u| u.has_password).cloned());
    // Everyone is asked in the same way (SASL SCRAM-SHA-256, AuthenticationSASL = 10), users of the
    // database and holders of a token alike, so that the answers do not tell which names exist.
    let mut p = 10i32.to_be_bytes().to_vec();
    p.extend_from_slice(b"SCRAM-SHA-256\0\0");
    out.msg(b'R', &p)?;
    out.0.flush()?;
    let salt = given_user.as_ref().map_or_else(|| auth.salt_for(&user), |u| u.salt.clone());
    let iterations = given_user.as_ref().map_or(crate::rows::auth::MIN_ITERATIONS, |u| u.iterations);
    let proved = scram_handshake(&mut input, &mut out, &salt, iterations, |message, proof| {
        use crate::rows::auth::{scram_keys, scram_verify};
        // (the tokens are tried in any case: the time taken is the same)
        let token = auth.role_proved(|t| {
            let (stored, server) = scram_keys(t, &salt, iterations);
            scram_verify(&stored, &server, message, proof)
        });
        match &given_user {
            Some(u) => scram_verify(&u.stored_key, &u.server_key, message, proof).map(|x| (if u.superuser { Role::Admin } else { Role::Writer }, x)),
            None => token,
        }
    })?;
    let Some((role, signature)) = proved else {
        crate::audit::always_log(engine.data_dir().as_deref(), &user, "pgwire", "login_failed", &[], "password authentication failed");
        out.say(b'E', "FATAL", &("28P01", "password authentication failed".into()))?;
        return out.0.flush();
    };
    // (said to those only who know the password)
    if given_user.as_ref().is_some_and(|u| !u.login) {
        crate::audit::always_log(engine.data_dir().as_deref(), &user, "pgwire", "login_failed", &[], "role not permitted to log in");
        out.say(b'E', "FATAL", &("28000", format!("role \"{user}\" is not permitted to log in")))?;
        return out.0.flush();
    }
    // AuthenticationSASLFinal (12)
    let mut p = 12i32.to_be_bytes().to_vec();
    p.extend_from_slice(format!("v={}", crate::rows::auth::b64_encode(&signature)).as_bytes());
    out.msg(b'R', &p)?;
    let is_scram_user = given_user.is_some();
    // Authenticated sessions may sit idle (e.g. an open psql prompt).
    // (on Windows each copy of a socket has a timeout of its own: the one read from matters)
    let _ = input.get_ref().set_read_timeout(None);
    out.msg(b'R', &0i32.to_be_bytes())?;
    for (k, v) in pgcat::SETTINGS.iter().filter(|s| matches!(s.0, "server_version" | "server_encoding" | "client_encoding" | "DateStyle" | "IntervalStyle" | "TimeZone" | "integer_datetimes" | "standard_conforming_strings")) {
        out.param(k, v)?;
    }
    out.param("is_superuser", if role == Role::Admin { "on" } else { "off" })?;
    out.param("session_authorization", &user)?;
    out.param("application_name", given.get("application_name").map_or("", |s| s))?;
    let (me, secret) = register();
    out.msg(b'K', &[me.0.to_be_bytes(), secret.to_be_bytes()].concat())?;
    let mut session = Session::default();
    if is_scram_user {
        session.user = Some(user.clone());
    }
    session.addr = socket.peer_addr().map(|a| a.to_string()).unwrap_or_default();
    let mut c = Client { engine, role, user, session, settings: HashMap::new(), prepared: HashMap::new(), templates: HashMap::new(), portals: HashMap::new(), notices: Vec::new(), said: Vec::new() };
    out.ready(&c.session)?;

    // after an error in the extended protocol, everything up to Sync is skipped
    let mut skip = false;
    while let Some((tag, body)) = read_msg(&mut input, MOST_BYTES) {
        let r = match tag {
            b'X' => break,
            b'S' => {
                skip = false;
                if !c.session.in_transaction() {
                    c.portals.clear();
                }
                out.ready(&c.session)?;
                continue;
            }
            b'H' => {
                out.0.flush()?;
                continue;
            }
            b'Q' => {
                skip = false;
                c.portals.clear();
                let granted = c.role;
                c.role = c.effective();
                let r = Msg(&body).text().map_err(Stop::from).and_then(|q| c.simple(&q, &mut out, &mut input));
                c.role = granted;
                r
            }
            // (what is left of a COPY that has failed)
            b'd' | b'c' | b'f' => continue,
            _ if skip => continue,
            _ => {
                let granted = c.role;
                c.role = c.effective();
                let r = c.extended(tag, &mut Msg(&body), &mut out, &mut input);
                c.role = granted;
                skip = r.is_err();
                r
            }
        };
        for (level, text) in std::mem::take(&mut c.said) {
            if !matches!(level.as_str(), "debug" | "log") {
                let level = level.to_uppercase();
                out.say(b'N', &level, &(if level == "WARNING" { "01000" } else { "00000" }, text))?;
            }
        }
        for n in std::mem::take(&mut c.notices) {
            out.say(b'N', "WARNING", &n)?;
        }
        match r {
            Ok(()) => {}
            Err(Stop::Io(e)) => return Err(e),
            Err(Stop::Fault(f)) => {
                let table = match f.1.split_once("violates unique constraint \"").filter(|_| f.0 == "23505").and_then(|x| x.1.split('"').next()) {
                    Some(key) => c.engine.rows_store().and_then(|s| s.key_of_table(key)),
                    None => None,
                };
                out.say_of(b'E', "ERROR", &f, table)?;
                c.session.fail();
            }
        }
        if tag == b'Q' {
            out.ready(&c.session)?;
        }
    }
    Ok(())
}

/// Performs the server side of RFC 5802 / RFC 7677 SCRAM-SHA-256 over pgwire SASL messages.
fn scram_handshake<R: Read, W: Write>(
    input: &mut BufReader<R>,
    out: &mut Out<W>,
    salt: &[u8],
    iterations: u32,
    verify: impl Fn(&str, &[u8]) -> Option<(Role, [u8; 32])>,
) -> Result<Option<(Role, [u8; 32])>, std::io::Error> {
    use crate::rows::auth::{b64_decode, b64_encode, scram_nonce};
    // 1. Read SASLInitialResponse ('p')
    let Some((b'p', body)) = read_msg(input, 4096) else { return Ok(None) };
    let mut m = Msg(&body);
    let Ok(mech) = m.text() else { return Ok(None) };
    if mech != "SCRAM-SHA-256" {
        return Ok(None);
    }
    if m.0.len() < 4 {
        return Ok(None);
    }
    let init_len = i32::from_be_bytes(m.0[..4].try_into().unwrap());
    if init_len <= 0 || m.0.len() < 4 + init_len as usize {
        return Ok(None);
    }
    let client_first = String::from_utf8_lossy(&m.0[4..4 + init_len as usize]).to_string();
    // Expect gs2-header (`n,,` or `y,,`) + client-first-message-bare (`n=...,r=...`)
    let Some((_, client_first_bare)) = client_first.split_once(",,").or_else(|| client_first.split_once(",a=").and_then(|_| None)) else {
        return Ok(None);
    };
    let client_nonce = client_first_bare
        .split(',')
        .find_map(|p| p.strip_prefix("r="))
        .unwrap_or("");
    if client_nonce.is_empty() {
        return Ok(None);
    }
    let full_nonce = format!("{client_nonce}{}", scram_nonce());
    let salt_b64 = b64_encode(salt);
    let server_first = format!("r={full_nonce},s={salt_b64},i={}", iterations);

    // 2. Send AuthenticationSASLContinue (11)
    let mut p = 11i32.to_be_bytes().to_vec();
    p.extend_from_slice(server_first.as_bytes());
    out.msg(b'R', &p)?;
    out.0.flush()?;

    // 3. Read SASLResponse ('p') containing client-final-message
    let Some((b'p', final_body)) = read_msg(input, 4096) else { return Ok(None) };
    let client_final = String::from_utf8_lossy(&final_body).to_string();
    let Some((client_final_no_proof, proof_b64)) = client_final.rsplit_once(",p=") else {
        return Ok(None);
    };
    // Verify echoed nonce matches.
    let echoed = client_final_no_proof.split(',').find_map(|kv| kv.strip_prefix("r=")).unwrap_or("");
    if echoed != full_nonce {
        return Ok(None);
    }
    let Ok(proof) = b64_decode(proof_b64) else { return Ok(None) };
    let auth_message = format!("{client_first_bare},{server_first},{client_final_no_proof}");
    Ok(verify(&auth_message, &proof))
}

pub fn serve_pgwire(addr: &str, engine: Arc<SqlEngine>, auth: Arc<AuthConfig>, tls: Option<Tls>) -> Result<(), String> {
    let listener = TcpListener::bind(addr).map_err(|e| format!("pgwire bind {addr} failed: {e}"))?;
    println!("SpeedyDB pgwire listening on {addr}{} (password = a token from the token file)", if tls.is_some() { " with TLS" } else { "" });
    let live = Arc::new(AtomicUsize::new(0));
    for s in listener.incoming().flatten() {
        let Some(guard) = try_acquire(&live, MAX_PG_CONNECTIONS) else {
            drop(s);
            continue;
        };
        // Unauthenticated clients get 10 s to finish the handshake.
        let _ = s.set_read_timeout(Some(Duration::from_secs(10)));
        let (engine, auth, tls) = (Arc::clone(&engine), Arc::clone(&auth), tls.clone());
        thread::spawn(move || {
            let _g = guard;
            let _ = handle_client(s, engine, auth, tls);
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A client's side of SASL SCRAM-SHA-256, up to its proof.
    fn prove(c: &mut TcpStream, password: &str) {
        use crate::rows::auth::{b64_decode, b64_encode, hmac_sha256, sha256};
        let mut send = |c: &mut TcpStream, b: &[u8]| c.write_all(&[b"p", &((b.len() + 4) as u32).to_be_bytes()[..], b].concat()).unwrap();
        let (k, m) = read_msg(c, 4096).unwrap();
        assert_eq!((k, &m[..4], &m[4..]), (b'R', &10i32.to_be_bytes()[..], &b"SCRAM-SHA-256\0\0"[..]));
        let hello = "n=,r=abcdefgh";
        send(c, &[b"SCRAM-SHA-256\0", &(hello.len() as i32 + 3).to_be_bytes()[..], b"n,,", hello.as_bytes()].concat());
        let (_, m) = read_msg(c, 4096).unwrap();
        let said = String::from_utf8(m[4..].to_vec()).unwrap();
        let part = |p: &str| said.split(',').find_map(|x| x.strip_prefix(p)).unwrap().to_string();
        let mut salted = [0u8; 32];
        ring::pbkdf2::derive(ring::pbkdf2::PBKDF2_HMAC_SHA256, part("i=").parse().unwrap(), &b64_decode(&part("s=")).unwrap(), password.as_bytes(), &mut salted);
        let key = hmac_sha256(&salted, b"Client Key");
        let last = format!("c=biws,r={}", part("r="));
        let sign = hmac_sha256(&sha256(&key), format!("{hello},{said},{last}").as_bytes());
        let proof: Vec<u8> = key.iter().zip(sign).map(|(a, b)| a ^ b).collect();
        send(c, format!("{last},p={}", b64_encode(&proof)).as_bytes());
    }

    #[test]
    fn pgwire_handshake_and_simple_query_roundtrip() {
        let db = Arc::new(SqlEngine::new(Some(256)).unwrap());
        db.execute("CREATE TABLE t (id INT, label TEXT)", Role::Admin).unwrap();
        db.execute("INSERT INTO t VALUES (1, 'ok')", Role::Admin).unwrap();

        const READER: &str = "r1r1r1r1r1r1r1r1r1r1r1r1r1r1r1r1";
        let auth = Arc::new(AuthConfig::with_tokens(vec![(READER.into(), Role::Reader)]).unwrap());

        // Wrong password: FATAL 28P01, connection closed, no query possible.
        {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let (db_s, auth_s) = (Arc::clone(&db), Arc::clone(&auth));
            let server = thread::spawn(move || {
                let (s, _) = listener.accept().unwrap();
                let _ = handle_client(s, db_s, auth_s, None);
            });
            let mut c = TcpStream::connect(addr).unwrap();
            c.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut startup = Vec::new();
            startup.extend_from_slice(&PROTO_V3.to_be_bytes());
            startup.extend_from_slice(b"user\0speedy\0\0");
            c.write_all(&((startup.len() + 4) as u32).to_be_bytes()).unwrap();
            c.write_all(&startup).unwrap();
            prove(&mut c, "wrong");
            let mut rest = Vec::new();
            let _ = c.read_to_end(&mut rest);
            assert_eq!(rest[0], b'E');
            assert!(String::from_utf8_lossy(&rest).contains("28P01"));
            let _ = server.join();
        }

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let db_s = Arc::clone(&db);
        let auth_s = Arc::clone(&auth);
        let server = thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            let _ = handle_client(s, db_s, auth_s, None);
        });

        let mut c = TcpStream::connect(addr).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(2))).unwrap();

        // Send StartupMessage (protocol 3.0)
        let mut startup = Vec::new();
        startup.extend_from_slice(&PROTO_V3.to_be_bytes());
        startup.extend_from_slice(b"user\0speedy\0\0");
        c.write_all(&((startup.len() + 4) as u32).to_be_bytes()).unwrap();
        c.write_all(&startup).unwrap();
        c.flush().unwrap();
        prove(&mut c, READER);

        // Read until ReadyForQuery ('Z')
        let read_until_ready = |sock: &mut TcpStream| -> Vec<u8> {
            let mut tags = Vec::new();
            loop {
                let mut t = [0u8; 1];
                let mut l = [0u8; 4];
                sock.read_exact(&mut t).unwrap();
                sock.read_exact(&mut l).unwrap();
                let n = u32::from_be_bytes(l) as usize - 4;
                let mut b = vec![0u8; n];
                if n > 0 { sock.read_exact(&mut b).unwrap(); }
                tags.push(t[0]);
                if t[0] == b'Z' { break; }
            }
            tags
        };

        let hs_tags = read_until_ready(&mut c);
        assert!(hs_tags.contains(&b'R'));
        assert!(hs_tags.contains(&b'Z'));

        // Send Simple Query ('Q')
        let q = b"SELECT id, label FROM t\0";
        c.write_all(&[b'Q']).unwrap();
        c.write_all(&((q.len() + 4) as u32).to_be_bytes()).unwrap();
        c.write_all(q).unwrap();
        c.flush().unwrap();

        let q_tags = read_until_ready(&mut c);
        assert!(q_tags.contains(&b'T')); // RowDescription
        assert!(q_tags.contains(&b'D')); // DataRow
        assert!(q_tags.contains(&b'C')); // CommandComplete

        // A reader may not write.
        let q = b"INSERT INTO t VALUES (2, 'no')\0";
        c.write_all(&[b'Q']).unwrap();
        c.write_all(&((q.len() + 4) as u32).to_be_bytes()).unwrap();
        c.write_all(q).unwrap();
        let w_tags = read_until_ready(&mut c);
        assert!(w_tags.contains(&b'E'), "reader INSERT must be refused");
        let n = db.execute("SELECT COUNT(*) FROM t", Role::Admin).unwrap();
        assert_eq!(crate::sql::text_rows(&n).unwrap()[0][0].as_deref(), Some("1"));

        // Terminate ('X')
        c.write_all(&[b'X', 0, 0, 0, 4]).unwrap();
        let _ = server.join();
    }

    #[test]
    fn parses_pg_timeouts() {
        use std::time::Duration;
        assert_eq!(parse_pg_timeout("default").unwrap(), None);
        assert_eq!(parse_pg_timeout("0").unwrap(), Some(Duration::ZERO));
        assert_eq!(parse_pg_timeout("250").unwrap(), Some(Duration::from_millis(250)));
        assert_eq!(parse_pg_timeout("500ms").unwrap(), Some(Duration::from_millis(500)));
        assert_eq!(parse_pg_timeout("2s").unwrap(), Some(Duration::from_secs(2)));
        assert_eq!(parse_pg_timeout("1min").unwrap(), Some(Duration::from_secs(60)));
        assert!(parse_pg_timeout("abc").is_err());
    }
}
