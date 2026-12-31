// SpeedyDB: PostgreSQL's wire protocol, version 3, for psql, DBeaver, JDBC, ODBC, psycopg and other
// Postgres clients: simple queries, and prepared statements with parameters, row limits and
// results fetched in pieces. Questions about the system go to `sql/pgcat.rs`.
// Authentication: cleartext password = a server token (see `catalog::AuthConfig`); the token's
// role is enforced on every statement. Listens on loopback only, so the password never leaves
// the machine.

use crate::catalog::{AuthConfig, Role};
use crate::server::try_acquire;
use crate::sql::{CANCEL, CANCELLED, Rows, Session, SqlEngine, SqlError, SqlOutput, pg_type_mod, pg_type_oid, pgcat};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{self as types, DataType, SchemaRef, TimeUnit};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::sql::parser::{DFParser, Statement as DFStatement};
use datafusion::sql::sqlparser::ast::{Expr, LimitClause, Statement, Value};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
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
type Fault = (&'static str, String);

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
impl From<SqlError> for Stop {
    fn from(e: SqlError) -> Self {
        Stop::Fault(match e {
            SqlError::Forbidden(m) => ("42501", m),
            SqlError::Failed(m) => (
                match () {
                    _ if m.contains(CANCELLED) => "57014",
                    _ if m.contains("ParserError") || m.contains("sql parser error") => "42601",
                    _ if m.contains("table '") && m.contains("not found") => "42P01",
                    _ if m.contains("No field named") => "42703",
                    _ if m.contains("Overflow") || m.contains("overflow") => "22003",
                    _ if m.contains("Divide by zero") => "22012",
                    _ => "42000",
                },
                m,
            ),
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
    fn say(&mut self, tag: u8, severity: &str, (code, text): &Fault) -> std::io::Result<()> {
        self.msg(tag, format!("S{severity}\0V{severity}\0C{code}\0M{}\0\0", text.replace('\0', " ")).as_bytes())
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
            let oid = pg_type_oid(f.data_type());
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
            p.extend_from_slice(&pg_type_mod(f.data_type()).to_be_bytes());
            p.extend_from_slice(&format_of(formats, i).to_be_bytes());
        }
        self.msg(b'T', &p)
    }

    /// Rows `from..to` of `b`.
    fn rows(&mut self, b: &RecordBatch, from: usize, to: usize, formats: &[i16]) -> Result<(), Stop> {
        let cols = b.columns().iter().enumerate().map(|(i, c)| Column::new(c, format_of(formats, i) == 1)).collect::<Result<Vec<_>, _>>()?;
        let show = FormatOptions::new().with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.f")).with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.f%:z"));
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
            self.msg(b'D', &p)?;
        }
        Ok(())
    }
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

/// A column on its way to the client.
struct Column {
    data: ArrayRef,
    oid: i32,
    binary: bool,
}

impl Column {
    fn new(c: &ArrayRef, binary: bool) -> Result<Self, Stop> {
        let oid = pg_type_oid(c.data_type());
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

    fn text(&self, r: usize, f: &ArrayFormatter, p: &mut Vec<u8>) -> Result<(), Stop> {
        let at = p.len();
        match self.oid {
            16 => p.push(if self.data.as_boolean().value(r) { b't' } else { b'f' }),
            17 => {
                p.extend_from_slice(b"\\x");
                for b in self.data.as_binary::<i32>().value(r) {
                    write!(p, "{b:02x}")?;
                }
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

/// A parameter's value as SQL text. Values are checked against their type: nothing a client
/// binds can become SQL of its own.
fn literal(v: Option<&[u8]>, oid: i32, binary: bool) -> Result<String, Fault> {
    let bad = || ("22P02", format!("a parameter of type {oid} has a value that is not one"));
    let Some(b) = v else { return Ok("NULL".into()) };
    let text = if binary {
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
            17 => return Ok(format!("X'{}'", b.iter().map(|x| format!("{x:02x}")).collect::<String>())),
            20 | 21 | 23 | 26 => int().ok_or_else(bad)?.to_string(),
            700 => f32::from_be_bytes(b.try_into().map_err(|_| bad())?).to_string(),
            701 => f64::from_be_bytes(b.try_into().map_err(|_| bad())?).to_string(),
            1082 => time(int().ok_or_else(bad)?, 0).ok_or_else(bad)?[..10].to_string(),
            1114 | 1184 => time(0, int().ok_or_else(bad)?).ok_or_else(bad)?,
            1700 => numeric_text(b).ok_or_else(bad)?,
            2950 if b.len() == 16 => b.iter().enumerate().map(|(i, x)| format!("{}{x:02x}", if matches!(i, 4 | 6 | 8 | 10) { "-" } else { "" })).collect(),
            0 | 18 | 19 | 25 | 114 | 1042 | 1043 => String::from_utf8(b.to_vec()).map_err(|_| bad())?,
            _ => return Err(("0A000", format!("binary parameters of type {oid} are not supported"))),
        }
    } else {
        String::from_utf8(b.to_vec()).map_err(|_| bad())?
    };
    Ok(match oid {
        20 | 21 | 23 | 26 => format!("({})", text.trim().parse::<i64>().map_err(|_| bad())?),
        700 | 701 | 1700 => {
            let t = text.trim();
            let n: f64 = t.parse().map_err(|_| bad())?;
            let plain = t.chars().all(|c| c.is_ascii_digit() || "+-.eE".contains(c));
            let (whole, part) = t.trim_start_matches(['+', '-']).split_once('.').unwrap_or((t.trim_start_matches(['+', '-']), ""));
            let digits = whole.trim_start_matches('0').len() + part.len();
            if oid == 1700 && plain && !t.contains(['e', 'E']) && digits <= 38 {
                // (a bare 1.50 would be a double)
                format!("CAST({} AS DECIMAL({}, {}))", quoted(t), digits.max(1), part.len())
            } else if n.is_finite() && plain { format!("({t})") } else { format!("CAST({} AS DOUBLE)", quoted(t)) }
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
        1082 => format!("CAST({} AS DATE)", quoted(&text)),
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
        out += v;
        at = to;
    }
    Ok(out + &sql[at..])
}

fn parse(sql: &str) -> Option<Vec<Statement>> {
    let all = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {}).ok()?;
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
    types: Vec<i32>,
}

struct Portal {
    sql: String,
    formats: Vec<i16>,
    /// The columns the client was told
    told: Option<SchemaRef>,
    /// Rows read and not sent: batches, and where in the first
    held: std::collections::VecDeque<RecordBatch>,
    at: usize,
    from: Option<Rows>,
    started: bool,
    named: bool,
}

struct Client {
    engine: Arc<SqlEngine>,
    role: Role,
    user: String,
    session: Session,
    settings: HashMap<String, String>,
    prepared: HashMap<String, Prepared>,
    portals: HashMap<String, Portal>,
    notices: Vec<Fault>,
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
            "SET" => return self.set(bare).map(|_| Answer::Done("SET".into())),
            "RESET" => return Ok(Answer::Done("RESET".into())),
            "DISCARD" => return Ok(Answer::Done("DISCARD ALL".into())),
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
                return Ok(Answer::Rows(self.engine.system_query(st, &self.user)?));
            }
            if !matches!(st, Statement::Query(_)) && pgcat::without_public(st) {
                return self.engine_run(&st.to_string());
            }
        }
        self.engine_run(bare)
    }

    fn engine_run(&mut self, sql: &str) -> Result<Answer, Stop> {
        let out = self.engine.execute_in(&mut self.session, sql, self.role)?;
        Ok(if out.tag.starts_with("SELECT") && !out.schema.fields().is_empty() { Answer::Rows(out) } else { Answer::Done(out.tag) })
    }

    fn setting(&self, name: &str) -> Option<(String, String)> {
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
            return Ok(());
        }
        let cut = |s: &str| ["SESSION ", "LOCAL "].iter().find_map(|w| s.get(..w.len()).filter(|x| x.eq_ignore_ascii_case(w)).map(|_| s[w.len()..].trim_start().to_string())).unwrap_or(s.to_string());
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
            "client_encoding" | "names" if !matches!(val.to_ascii_uppercase().as_str(), "UTF8" | "UTF-8" | "UNICODE" | "DEFAULT") => return Err(("22023", format!("only UTF8 is supported, not {val}")).into()),
            "timezone" if !matches!(val.to_ascii_uppercase().as_str(), "UTC" | "GMT" | "Z" | "ETC/UTC" | "DEFAULT") => {
                self.notices.push(("01000", format!("SpeedyDB works in UTC; time zone {val} is not used")));
                return Ok(());
            }
            "statement_timeout" if val.trim_start_matches('0') != "" && !val.eq_ignore_ascii_case("default") => self.notices.push(("01000", "statement_timeout is not used; the server's SPEEDYDB_QUERY_TIMEOUT_MS is".into())),
            "search_path" if !val.to_ascii_lowercase().contains("public") => self.notices.push(("01000", "tables are always looked up in public".into())),
            "client_encoding" | "names" | "timezone" | "search_path" | "statement_timeout" | "extra_float_digits" | "application_name" | "datestyle" | "intervalstyle" | "lock_timeout" | "idle_in_transaction_session_timeout" | "idle_session_timeout" | "client_min_messages" | "bytea_output"
            | "standard_conforming_strings" | "row_security" | "synchronize_seqscans" | "default_transaction_read_only" | "default_transaction_isolation" | "transaction_isolation" | "ssl_renegotiation_limit" | "jit" => {}
            _ => return Err(("42704", format!("unrecognized configuration parameter \"{name}\"")).into()),
        }
        if name == "default_transaction_read_only" && matches!(val.to_ascii_lowercase().as_str(), "off" | "false" | "0" | "default") {
            self.settings.remove(&name);
        } else if !matches!(name.as_str(), "timezone" | "search_path" | "names" | "client_encoding" | "datestyle" | "intervalstyle" | "transaction_isolation" | "default_transaction_isolation") {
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
        let first = sql.trim_start().trim_start_matches('(').split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("").to_ascii_uppercase();
        if self.is_small(sql) {
            return Ok(match self.run(sql)? {
                Answer::Rows(o) => Some(o.schema),
                _ => None,
            });
        }
        // (a comment before the statement: let the engine see)
        if !matches!(first.as_str(), "SELECT" | "WITH" | "VALUES" | "TABLE" | "EXPLAIN" | "DESCRIBE" | "") {
            return Ok(None);
        }
        if sql.trim().trim_end_matches(';').trim().is_empty() {
            return Ok(None);
        }
        let r = self.engine.describe(sql.trim().trim_end_matches(';'), self.effective());
        if r.is_err() {
            self.session.fail();
        }
        Ok(r?)
    }

    /// Runs a portal (`most` rows at a time; 0: all) and sends its rows.
    fn execute<W: Write>(&mut self, name: &str, most: usize, out: &mut Out<W>) -> Result<(), Stop> {
        let mut p = self.portals.remove(name).ok_or_else(|| ("34000", format!("portal \"{name}\" does not exist")))?;
        let r = self.run_portal(&mut p, most, out);
        self.portals.insert(name.to_string(), p);
        r
    }

    fn run_portal<W: Write>(&mut self, p: &mut Portal, most: usize, out: &mut Out<W>) -> Result<(), Stop> {
        if !p.started {
            p.started = true;
            let query = p.told.is_some() && !self.is_small(&p.sql);
            if most > 0 && p.named && query && !self.session.failed() {
                // the client comes back for more: rows as they are read
                p.from = self.engine.open_rows(p.sql.trim().trim_end_matches(';'), self.effective())?;
            }
            if p.from.is_none() {
                // (one more than asked for, to know whether there are more)
                let cut = if most > 0 && !p.named && query { at_most(p.sql.trim().trim_end_matches(';'), most + 1) } else { None };
                match self.run(cut.as_deref().unwrap_or(&p.sql))? {
                    Answer::Empty => return Ok(out.msg(b'I', &[])?),
                    Answer::Done(tag) => return Ok(out.msg(b'C', format!("{tag}\0").as_bytes())?),
                    Answer::Rows(o) => p.held.extend(o.batches),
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
            // exactly the types the client was told
            let b = match &p.told {
                Some(t) => {
                    let c = t.fields().iter().zip(b.columns()).map(|(f, c)| if f.data_type() == c.data_type() { Ok(c.clone()) } else { cast(c, f.data_type()) });
                    let c = c.collect::<Result<Vec<_>, _>>().map_err(wrong)?;
                    RecordBatch::try_new_with_options(Arc::new(types::Schema::new(t.fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>())), c, &Default::default()).map_err(wrong)?
                }
                None => b.clone(),
            };
            out.rows(&b, p.at, p.at + n, &p.formats)?;
            p.at += n;
            sent += n;
        }
        Ok(out.msg(b'C', format!("SELECT {sent}\0").as_bytes())?)
    }

    /// A simple query: each of its statements in turn, up to the first error.
    fn simple<W: Write>(&mut self, sql: &str, out: &mut Out<W>) -> Result<(), Stop> {
        let several = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {}).ok().filter(|s| s.len() > 1);
        let each: Vec<String> = several.map_or_else(|| vec![sql.to_string()], |s| s.iter().map(|x| x.to_string()).collect());
        for s in each {
            match self.run(&s)? {
                Answer::Empty => out.msg(b'I', &[])?,
                Answer::Done(tag) => out.msg(b'C', format!("{tag}\0").as_bytes())?,
                Answer::Rows(o) => {
                    out.describe(&o.schema, &[])?;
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
    fn extended<W: Write>(&mut self, tag: u8, m: &mut Msg, out: &mut Out<W>) -> Result<(), Stop> {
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
                self.prepared.insert(name, Prepared { sql, types });
                out.msg(b'1', &[])?;
            }
            b'B' => {
                let (portal, name) = (m.text()?, m.text()?);
                let given = (0..m.i16()?).map(|_| m.i16()).collect::<Result<Vec<_>, _>>()?;
                let st = self.prepared.get(&name).ok_or_else(|| ("26000", format!("prepared statement \"{name}\" does not exist")))?;
                let n = m.i16()? as u16 as usize;
                let mut vals = Vec::with_capacity(n);
                for i in 0..n {
                    let len = m.i32()?;
                    let v = if len < 0 { None } else { Some(m.bytes(len as usize)?) };
                    vals.push(literal(v, st.types.get(i).copied().unwrap_or(0), format_of(&given, i) == 1)?);
                }
                let formats = (0..m.i16()?).map(|_| m.i16()).collect::<Result<Vec<_>, _>>()?;
                let sql = bound(&st.sql, &vals)?;
                self.portals.insert(portal.clone(), Portal { sql, formats, told: None, held: Default::default(), at: 0, from: None, started: false, named: !portal.is_empty() });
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
                    let told = self.columns(&sql)?;
                    match &told {
                        Some(s) => out.describe(s, &formats)?,
                        None => out.msg(b'n', &[])?,
                    }
                    self.portals.get_mut(&name).expect("just read").told = told;
                }
            }
            b'E' => {
                let (name, most) = (m.text()?, m.i32()?);
                self.execute(&name, most.max(0) as usize, out)?;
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
fn read_msg<R: Read>(r: &mut R, most: usize) -> Option<(u8, Vec<u8>)> {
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
    out.msg(b'R', &3i32.to_be_bytes())?; // a password, please
    out.0.flush()?;
    let role = match read_msg(&mut input, 1024) {
        Some((b'p', pw)) => auth.role_for_token(String::from_utf8_lossy(&pw).trim_end_matches('\0')),
        _ => None,
    };
    let Some(role) = role else {
        out.say(b'E', "FATAL", &("28P01", "password authentication failed".into()))?;
        return out.0.flush();
    };
    // Authenticated sessions may sit idle (e.g. an open psql prompt).
    // (on Windows each copy of a socket has a timeout of its own: the one read from matters)
    let _ = input.get_ref().set_read_timeout(None);
    let user = given.get("user").cloned().unwrap_or_else(|| "speedydb".into());
    out.msg(b'R', &0i32.to_be_bytes())?;
    for (k, v) in pgcat::SETTINGS.iter().filter(|s| matches!(s.0, "server_version" | "server_encoding" | "client_encoding" | "DateStyle" | "IntervalStyle" | "TimeZone" | "integer_datetimes" | "standard_conforming_strings")) {
        out.param(k, v)?;
    }
    out.param("is_superuser", "off")?;
    out.param("session_authorization", &user)?;
    out.param("application_name", given.get("application_name").map_or("", |s| s))?;
    let (me, secret) = register();
    out.msg(b'K', &[me.0.to_be_bytes(), secret.to_be_bytes()].concat())?;
    let mut c = Client { engine, role, user, session: Session::default(), settings: HashMap::new(), prepared: HashMap::new(), portals: HashMap::new(), notices: Vec::new() };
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
                let r = Msg(&body).text().map_err(Stop::from).and_then(|q| c.simple(&q, &mut out));
                c.role = granted;
                r
            }
            _ if skip => continue,
            _ => {
                let granted = c.role;
                c.role = c.effective();
                let r = c.extended(tag, &mut Msg(&body), &mut out);
                c.role = granted;
                skip = r.is_err();
                r
            }
        };
        for n in std::mem::take(&mut c.notices) {
            out.say(b'N', "WARNING", &n)?;
        }
        match r {
            Ok(()) => {}
            Err(Stop::Io(e)) => return Err(e),
            Err(Stop::Fault(f)) => {
                out.say(b'E', "ERROR", &f)?;
                c.session.fail();
            }
        }
        if tag == b'Q' {
            out.ready(&c.session)?;
        }
    }
    Ok(())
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
            let mut hdr = [0u8; 9];
            c.read_exact(&mut hdr).unwrap();
            assert_eq!(hdr[0], b'R');
            assert_eq!(i32::from_be_bytes(hdr[5..9].try_into().unwrap()), 3, "cleartext password requested");
            let pw = b"wrong\0";
            c.write_all(&[b'p']).unwrap();
            c.write_all(&((pw.len() + 4) as u32).to_be_bytes()).unwrap();
            c.write_all(pw).unwrap();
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
        let mut hdr = [0u8; 9];
        c.read_exact(&mut hdr).unwrap();
        let pw = format!("{READER}\0");
        c.write_all(&[b'p']).unwrap();
        c.write_all(&((pw.len() + 4) as u32).to_be_bytes()).unwrap();
        c.write_all(pw.as_bytes()).unwrap();
        c.flush().unwrap();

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
}
