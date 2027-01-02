//! The formats of PostgreSQL's `COPY`: text, CSV and binary, read and written.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, BinaryBuilder, Date32Array, StringBuilder, TimestampMicrosecondArray};
use datafusion::sql::sqlparser::ast::{CopyLegacyCsvOption as OldCsv, CopyLegacyOption as Old, CopyOption as Opt, CopySource, CopyTarget, Ident, ObjectName, Query, Statement};
use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};

use crate::pgwire::{Fault, told};
use crate::sql::apptables::ident;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Format {
    Text,
    Csv,
    Binary,
}

/// Which columns an option is for.
#[derive(Clone, Debug, PartialEq)]
pub enum Which {
    All,
    Of(Vec<String>),
}

impl Which {
    fn has(&self, name: &str) -> bool {
        match self {
            Which::All => true,
            Which::Of(v) => v.iter().any(|x| x == name),
        }
    }
}

pub enum What {
    Table(ObjectName, Vec<Ident>),
    Query(Box<Query>),
}

pub struct Copy {
    pub what: What,
    pub to: bool,
    pub how: How,
}

#[derive(Clone, Debug)]
pub struct How {
    pub format: Format,
    delimiter: u8,
    null: String,
    pub header: bool,
    quote: u8,
    escape: u8,
    force_quote: Which,
    force_not_null: Which,
    force_null: Which,
}

/// A COPY statement; None: another one.
pub fn parse(sql: &str) -> Option<Result<Copy, Fault>> {
    let toks = crate::plpg::parser::scan(sql).ok()?;
    if !toks.first().is_some_and(|t| sql[t.from..t.to].eq_ignore_ascii_case("copy")) {
        return None;
    }
    Some(read(sql, &toks))
}

fn read(sql: &str, toks: &[crate::plpg::parser::Tok]) -> Result<Copy, Fault> {
    let bad = |m: String| ("42601", m);
    // `FORCE_QUOTE *`, which the parser does not know
    let word = |i: usize| toks.get(i).map_or("", |t| &sql[t.from..t.to]);
    let star = (0..toks.len()).find(|&i| word(i).eq_ignore_ascii_case("force_quote") && word(i + 1) == "*");
    let sql = match star {
        Some(i) => format!("{}(\"*\"){}", &sql[..toks[i + 1].from], &sql[toks[i + 1].to..]),
        None => sql.to_string(),
    };
    let mut st = Parser::parse_sql(&PostgreSqlDialect {}, sql.trim().trim_end_matches(';')).map_err(|e| bad(format!("COPY: {e}")))?;
    let Some(Statement::Copy { source, to, target, options, legacy_options, values: _ }) = st.pop() else { return Err(bad("COPY: not understood".into())) };
    if !matches!(target, CopyTarget::Stdin | CopyTarget::Stdout) {
        return Err(("0A000", "COPY from or to a file or program of the server is not supported: use FROM STDIN and TO STDOUT (\\copy in psql)".into()));
    }
    if to != (target == CopyTarget::Stdout) {
        return Err(bad("COPY: it is FROM STDIN and TO STDOUT".into()));
    }
    let mut format = Format::Text;
    for o in &options {
        if let Opt::Format(f) = o {
            format = match ident(f).as_str() {
                "text" => Format::Text,
                "csv" => Format::Csv,
                "binary" => Format::Binary,
                f => return Err(("22023", format!("COPY format \"{f}\" not recognized"))),
            };
        }
    }
    for o in &legacy_options {
        match o {
            Old::Binary => format = Format::Binary,
            Old::Csv(_) => format = Format::Csv,
            _ => {}
        }
    }
    let csv = format == Format::Csv;
    let (mut delimiter, mut null, mut header, mut quote, mut escape) = (if csv { ',' } else { '\t' }, if csv { String::new() } else { "\\N".into() }, false, '"', None);
    let none = || Which::Of(vec![]);
    let (mut force_quote, mut force_not_null, mut force_null) = (none(), none(), none());
    let mut only_csv = None;
    let mut plain = Vec::new();
    let which = |v: &[Ident]| if v.iter().any(|i| i.value == "*") { Which::All } else { Which::Of(v.iter().map(ident).collect()) };
    for o in &options {
        match o {
            Opt::Format(_) | Opt::Freeze(_) => {}
            Opt::Delimiter(c) => (delimiter, _) = (*c, plain.push("DELIMITER")),
            Opt::Null(s) => (null, _) = (s.clone(), plain.push("NULL")),
            Opt::Header(h) => (header, _) = (*h, plain.push("HEADER")),
            Opt::Quote(c) => (quote, only_csv) = (*c, Some("QUOTE")),
            Opt::Escape(c) => (escape, only_csv) = (Some(*c), Some("ESCAPE")),
            Opt::ForceQuote(v) => (force_quote, only_csv) = (which(v), Some("FORCE_QUOTE")),
            Opt::ForceNotNull(v) => (force_not_null, only_csv) = (which(v), Some("FORCE_NOT_NULL")),
            Opt::ForceNull(v) => (force_null, only_csv) = (which(v), Some("FORCE_NULL")),
            Opt::Encoding(e) if matches!(e.to_ascii_lowercase().replace(['-', '_'], "").as_str(), "utf8" | "unicode") => {}
            Opt::Encoding(e) => return Err(("0A000", format!("COPY: encoding \"{e}\" is not supported, only UTF8"))),
        }
    }
    for o in &legacy_options {
        match o {
            Old::Binary => {}
            Old::Delimiter(c) => delimiter = *c,
            Old::Null(s) => null = s.clone(),
            Old::Header => header = true,
            Old::Csv(v) => {
                for o in v {
                    match o {
                        OldCsv::Header => header = true,
                        OldCsv::Quote(c) => quote = *c,
                        OldCsv::Escape(c) => escape = Some(*c),
                        OldCsv::ForceQuote(v) => force_quote = which(v),
                        OldCsv::ForceNotNull(v) => force_not_null = which(v),
                    }
                }
            }
            o => return Err(("0A000", format!("COPY: {o} is not supported"))),
        }
    }
    if let (Format::Binary, Some(o)) = (format, plain.first()) {
        return Err(bad(format!("cannot specify {o} in BINARY mode")));
    }
    if let (false, Some(o)) = (csv, only_csv) {
        return Err(("0A000", format!("COPY {o} requires CSV mode")));
    }
    let one = |c: char, what: &str| if c.is_ascii() && !matches!(c, '\n' | '\r' | '\0') { Ok(c as u8) } else { Err(("0A000", format!("COPY {what} must be a single one-byte character"))) };
    let how = How { format, delimiter: one(delimiter, "delimiter")?, null, header, quote: one(quote, "quote")?, escape: one(escape.unwrap_or(quote), "escape")?, force_quote, force_not_null, force_null };
    if how.null.contains(['\n', '\r']) {
        return Err(("22023", "COPY null representation cannot use newline or carriage return".into()));
    }
    if how.null.as_bytes().contains(&how.delimiter) {
        return Err(("22023", "COPY delimiter character must not appear in the NULL specification".into()));
    }
    if csv && how.delimiter == how.quote || !csv && b"\\.abcdefghijklmnopqrstuvwxyz0123456789".contains(&how.delimiter) {
        return Err(("22023", format!("COPY delimiter cannot be \"{}\"", how.delimiter as char)));
    }
    let what = match source {
        CopySource::Table { table_name, columns } => What::Table(table_name, columns),
        CopySource::Query(q) => What::Query(q),
    };
    Ok(Copy { what, to, how })
}

impl How {
    /// For the header: names are quoted only where they must be.
    pub fn plain(&self) -> How {
        How { force_quote: Which::Of(vec![]), ..self.clone() }
    }

    /// One row's values (None: NULL) as a line.
    pub fn write(&self, names: &[String], row: &[Option<&[u8]>], out: &mut Vec<u8>) {
        for (i, v) in row.iter().enumerate() {
            if i > 0 {
                out.push(self.delimiter);
            }
            match v {
                None => out.extend_from_slice(self.null.as_bytes()),
                Some(v) if self.format == Format::Csv => self.csv(v, self.force_quote.has(&names[i]), row.len() == 1, out),
                Some(v) => {
                    for &c in *v {
                        match c {
                            b'\\' => out.extend_from_slice(b"\\\\"),
                            8 => out.extend_from_slice(b"\\b"),
                            12 => out.extend_from_slice(b"\\f"),
                            b'\n' => out.extend_from_slice(b"\\n"),
                            b'\r' => out.extend_from_slice(b"\\r"),
                            b'\t' => out.extend_from_slice(b"\\t"),
                            11 => out.extend_from_slice(b"\\v"),
                            c if c == self.delimiter => out.extend_from_slice(&[b'\\', c]),
                            c => out.push(c),
                        }
                    }
                }
            }
        }
        out.push(b'\n');
    }

    fn csv(&self, v: &[u8], force: bool, alone: bool, out: &mut Vec<u8>) {
        let quoted = force || v == self.null.as_bytes() || alone && v == b"\\." || v.iter().any(|c| matches!(c, b'\n' | b'\r') || *c == self.delimiter || *c == self.quote);
        if !quoted {
            return out.extend_from_slice(v);
        }
        out.push(self.quote);
        for &c in v {
            if c == self.quote || c == self.escape {
                out.push(self.escape);
            }
            out.push(c);
        }
        out.push(self.quote);
    }
}

pub const BINARY_HEAD: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";

/// A column being read.
enum Col {
    Text(StringBuilder),
    Bytes(BinaryBuilder),
    Time(Vec<Option<i64>>),
    Day(Vec<Option<i32>>),
}

/// Takes the client's bytes apart into rows.
pub struct Reader {
    how: How,
    /// Names and types of the columns.
    of: Vec<(String, i32)>,
    cols: Vec<Col>,
    buf: Vec<u8>,
    /// How much `buf` must hold before it is looked at again.
    need: usize,
    /// The line, or the binary form's row, that is next.
    line: u64,
    pub lines: Vec<u64>,
    head: bool,
    over: bool,
    /// Bytes in the rows not yet taken.
    size: usize,
}

const PIECE: usize = 1 << 20;

impl Reader {
    pub fn new(how: How, of: Vec<(String, i32)>) -> Self {
        let head = how.header || how.format == Format::Binary;
        let mut r = Reader { how, of, cols: vec![], buf: vec![], need: PIECE, line: 1, lines: vec![], head, over: false, size: 0 };
        r.cols = r.fresh();
        r
    }

    fn fresh(&self) -> Vec<Col> {
        let binary = self.how.format == Format::Binary;
        self.of
            .iter()
            .map(|(_, oid)| match oid {
                17 => Col::Bytes(BinaryBuilder::new()),
                1114 | 1184 if binary => Col::Time(vec![]),
                1082 if binary => Col::Day(vec![]),
                _ => Col::Text(StringBuilder::new()),
            })
            .collect()
    }

    pub fn push(&mut self, b: &[u8]) -> Result<(), Fault> {
        if self.over {
            return Ok(());
        }
        self.buf.extend_from_slice(b);
        if self.buf.len() >= self.need { self.parse(false) } else { Ok(()) }
    }

    /// The client has sent all.
    pub fn finish(&mut self) -> Result<(), Fault> {
        if self.over { Ok(()) } else { self.parse(true) }
    }

    /// Whether the rows read so far are enough to be put into the table.
    pub fn full(&self) -> bool {
        self.size >= 16 * PIECE || self.lines.len() >= 65_536
    }

    /// The rows read so far, by column, and their lines.
    pub fn take(&mut self) -> (Vec<ArrayRef>, Vec<u64>) {
        self.size = 0;
        let fresh = self.fresh();
        let cols = std::mem::replace(&mut self.cols, fresh);
        let arrays = cols.into_iter().zip(&self.of).map(|(c, (_, oid))| match c {
            Col::Text(mut b) => Arc::new(b.finish()) as ArrayRef,
            Col::Bytes(mut b) => Arc::new(b.finish()),
            Col::Time(v) if *oid == 1184 => Arc::new(TimestampMicrosecondArray::from(v).with_timezone("+00:00")),
            Col::Time(v) => Arc::new(TimestampMicrosecondArray::from(v)),
            Col::Day(v) => Arc::new(Date32Array::from(v)),
        });
        (arrays.collect(), std::mem::take(&mut self.lines))
    }

    fn parse(&mut self, all: bool) -> Result<(), Fault> {
        let buf = std::mem::take(&mut self.buf);
        let line = self.line;
        let at = match self.how.format {
            Format::Binary => self.binary(&buf, all),
            _ => self.rows(&buf, all),
        };
        let at = at.map_err(|(c, m)| (c, format!("{m} (COPY, line {})", self.line.max(line))))?;
        self.buf = buf[at..].to_vec();
        // (a row longer than a piece is looked at again only when much more of it is there)
        self.need = PIECE.max(2 * self.buf.len());
        Ok(())
    }

    /// Reads the whole lines of `buf`; gives where the rest begins.
    fn rows(&mut self, buf: &[u8], all: bool) -> Result<usize, Fault> {
        let csv = self.how.format == Format::Csv;
        let (mut at, mut vals, mut ends) = (0, Vec::new(), Vec::new());
        while at < buf.len() {
            vals.clear();
            ends.clear();
            let Some((next, lines)) = (if csv { self.csv_line(&buf[at..], all, &mut vals, &mut ends)? } else { self.text_line(&buf[at..], all, &mut vals, &mut ends) }) else { break };
            let raw = &buf[at..at + next];
            at += next;
            if raw.strip_suffix(b"\n").map_or(raw, |r| r.strip_suffix(b"\r").unwrap_or(r)) == b"\\." {
                self.over = true;
                return Ok(buf.len());
            }
            if std::mem::take(&mut self.head) {
                self.line += lines;
                continue;
            }
            if ends.len() < self.of.len() {
                return Err(("22P04", format!("missing data for column \"{}\"", self.of[ends.len()].0)));
            }
            if ends.len() > self.of.len() {
                return Err(("22P04", "extra data after last expected column".into()));
            }
            let text = std::str::from_utf8(&vals).ok().filter(|t| !t.contains('\0')).ok_or(("22021", "invalid byte sequence for encoding \"UTF8\"".to_string()));
            // (bytes written in octal need not be UTF-8 in a bytea, but the line they stand in is)
            let text = text?;
            let mut from = 0;
            for ((end, null), c) in ends.iter().zip(&mut self.cols) {
                let v = (!null).then(|| text.get(from..*end).ok_or(("22021", "invalid byte sequence for encoding \"UTF8\"".to_string()))).transpose()?;
                from = *end;
                match c {
                    Col::Text(b) => b.append_option(v),
                    Col::Bytes(b) => b.append_option(v.map(bytea).transpose()?),
                    _ => unreachable!("only in the binary form"),
                }
            }
            self.lines.push(self.line);
            self.size += vals.len() + 8 * ends.len();
            self.line += lines;
        }
        Ok(at)
    }

    /// One line of the text form: its values one after another, where each ends, and whether it is
    /// NULL. Gives its length and how many lines it takes.
    fn text_line(&self, b: &[u8], all: bool, vals: &mut Vec<u8>, ends: &mut Vec<(usize, bool)>) -> Option<(usize, u64)> {
        // the end: a newline without a backslash before it
        let (mut end, mut lines) = (0, 1);
        loop {
            match b[end..].iter().position(|c| matches!(c, b'\n' | b'\\')) {
                Some(i) if b[end + i] == b'\n' => {
                    end += i;
                    break;
                }
                Some(i) if end + i + 1 < b.len() => {
                    lines += (b[end + i + 1] == b'\n') as u64;
                    end += i + 2;
                }
                _ if all => {
                    end = b.len();
                    break;
                }
                _ => return None,
            }
        }
        let next = (end + 1).min(b.len());
        let b = &b[..end];
        let b = b.strip_suffix(b"\r").unwrap_or(b);
        let (mut i, mut from) = (0, 0);
        loop {
            if i >= b.len() || b[i] == self.how.delimiter {
                let null = &b[from..i] == self.how.null.as_bytes();
                ends.push((vals.len(), null));
                if i >= b.len() {
                    return Some((next, lines));
                }
                i += 1;
                from = i;
                continue;
            }
            if b[i] != b'\\' || i + 1 == b.len() {
                vals.push(b[i]);
                i += 1;
                continue;
            }
            let c = b[i + 1];
            i += 2;
            let mut digits = |base: u32, most: usize, first: Option<u8>| {
                let mut n = first.map(|c| (c as char).to_digit(base).unwrap_or(0));
                let mut k = first.is_some() as usize;
                while k < most
                    && let Some(d) = b.get(i).and_then(|c| (*c as char).to_digit(base))
                {
                    n = Some(n.unwrap_or(0) * base + d);
                    (i, k) = (i + 1, k + 1);
                }
                n.map(|n| n as u8)
            };
            vals.push(match c {
                b'b' => 8,
                b'f' => 12,
                b'n' => b'\n',
                b'r' => b'\r',
                b't' => b'\t',
                b'v' => 11,
                b'0'..=b'7' => digits(8, 3, Some(c)).unwrap_or(0),
                b'x' => digits(16, 2, None).unwrap_or(b'x'),
                c => c,
            });
        }
    }

    fn csv_line(&self, b: &[u8], all: bool, vals: &mut Vec<u8>, ends: &mut Vec<(usize, bool)>) -> Result<Option<(usize, u64)>, Fault> {
        let h = &self.how;
        let (mut i, mut lines, mut inside, mut quoted, mut start) = (0, 1, false, false, 0);
        loop {
            let c = b.get(i).copied();
            if inside {
                match c {
                    None if all => return Err(("22P04", "unterminated CSV quoted field".into())),
                    None => return Ok(None),
                    Some(c) if c == h.escape && (i + 1 < b.len() || !all) => match b.get(i + 1) {
                        None => return Ok(None),
                        Some(n) if *n == h.quote || *n == h.escape => {
                            vals.push(*n);
                            i += 2;
                        }
                        _ if c == h.quote => (inside, i) = (false, i + 1),
                        _ => {
                            vals.push(c);
                            i += 1;
                        }
                    },
                    Some(c) if c == h.quote => (inside, i) = (false, i + 1),
                    Some(c) => {
                        lines += (c == b'\n') as u64;
                        vals.push(c);
                        i += 1;
                    }
                }
                continue;
            }
            let end = match c {
                None if !all => return Ok(None),
                None | Some(b'\n') => true,
                // (the line may end with both)
                Some(b'\r') if b.get(i + 1) == Some(&b'\n') || i + 1 == b.len() && all => {
                    i += 1;
                    continue;
                }
                Some(b'\r') if i + 1 == b.len() => return Ok(None),
                Some(c) if c == h.delimiter => false,
                Some(c) if c == h.quote => {
                    (inside, quoted, i) = (true, true, i + 1);
                    continue;
                }
                Some(c) => {
                    vals.push(c);
                    i += 1;
                    continue;
                }
            };
            let name = self.of.get(ends.len()).map_or("", |c| c.0.as_str());
            let null = vals[start..] == *h.null.as_bytes() && if quoted { h.force_null.has(name) } else { !h.force_not_null.has(name) };
            ends.push((vals.len(), null));
            (start, quoted, i) = (vals.len(), false, i + 1);
            if end {
                return Ok(Some((i.min(b.len()), lines)));
            }
        }
    }

    fn binary(&mut self, b: &[u8], all: bool) -> Result<usize, Fault> {
        let bad = |m: &str| ("22P04", m.to_string());
        let int = |b: &[u8]| i32::from_be_bytes(b.try_into().unwrap());
        let mut at = 0;
        if self.head {
            let n = BINARY_HEAD.len();
            if b.len() < n {
                return if all { Err(bad("COPY file signature not recognized")) } else { Ok(0) };
            }
            if b[..11] != BINARY_HEAD[..11] {
                return Err(bad("COPY file signature not recognized"));
            }
            if int(&b[11..15]) != 0 {
                return Err(bad("unrecognized critical flags in COPY file header"));
            }
            let more = usize::try_from(int(&b[15..19])).map_err(|_| bad("invalid COPY file header (missing length)"))?;
            if b.len() < n + more {
                return if all { Err(bad("invalid COPY file header (wrong length)")) } else { Ok(0) };
            }
            at = n + more;
            self.head = false;
        }
        'rows: loop {
            let Some(n) = b.get(at..at + 2) else {
                // (without its last mark too, as PostgreSQL takes it)
                return if all && at < b.len() { Err(bad("unexpected EOF in COPY data")) } else { Ok(at) };
            };
            let n = i16::from_be_bytes(n.try_into().unwrap());
            if n == -1 {
                self.over = true;
                return Ok(b.len());
            }
            if n as usize != self.of.len() {
                return Err(bad(&format!("row field count is {n}, expected {}", self.of.len())));
            }
            let (mut i, mut vals) = (at + 2, Vec::with_capacity(self.of.len()));
            for _ in 0..n {
                let len = b.get(i..i + 4).map(int);
                let v = len.and_then(|l| if l < 0 { Some(None) } else { b.get(i + 4..i + 4 + l as usize).map(Some) });
                let Some(v) = v else {
                    if all {
                        return Err(bad("unexpected EOF in COPY data"));
                    }
                    break 'rows;
                };
                i += 4 + v.map_or(0, |v| v.len());
                vals.push(v);
            }
            for ((v, (name, oid)), c) in vals.into_iter().zip(&self.of).zip(&mut self.cols) {
                let size = match oid {
                    16 => Some(1),
                    21 => Some(2),
                    23 | 700 | 1082 => Some(4),
                    20 | 701 | 1114 | 1184 => Some(8),
                    2950 => Some(16),
                    _ => None,
                };
                if v.is_some_and(|v| size.is_some_and(|s| s != v.len())) {
                    return Err(("22P03", format!("incorrect binary data format in column \"{name}\"")));
                }
                let endless = || ("0A000", "infinite dates and times are not supported".to_string());
                match c {
                    Col::Text(b) => b.append_option(v.map(|v| told(v, *oid, true)).transpose()?),
                    Col::Bytes(b) => b.append_option(v),
                    Col::Time(x) => x.push(v.map(|v| {
                        let n = i64::from_be_bytes(v.try_into().unwrap());
                        if matches!(n, i64::MIN | i64::MAX) { None } else { n.checked_add(10_957 * 86_400_000_000) }.ok_or_else(endless)
                    }).transpose()?),
                    Col::Day(x) => x.push(v.map(|v| {
                        let n = int(v);
                        if matches!(n, i32::MIN | i32::MAX) { None } else { n.checked_add(10_957) }.ok_or_else(endless)
                    }).transpose()?),
                }
            }
            self.lines.push(self.line);
            self.line += 1;
            self.size += i - at;
            at = i;
        }
        Ok(at)
    }
}

/// A bytea as text: `\x00ff`, or the older form with `\\` and `\000`.
pub fn bytea(s: &str) -> Result<Vec<u8>, Fault> {
    let bad = || ("22P02", "invalid input syntax for type bytea".to_string());
    let b = s.as_bytes();
    if let Some(hex) = b.strip_prefix(b"\\x") {
        let d = |c: u8| (c as char).to_digit(16).ok_or_else(bad);
        if hex.len() % 2 != 0 {
            return Err(bad());
        }
        return hex.chunks(2).map(|p| Ok((d(p[0])? * 16 + d(p[1])?) as u8)).collect();
    }
    let (mut out, mut i) = (Vec::new(), 0);
    while i < b.len() {
        if b[i] != b'\\' {
            out.push(b[i]);
            i += 1;
        } else if b.get(i + 1) == Some(&b'\\') {
            out.push(b'\\');
            i += 2;
        } else {
            let n = b.get(i + 1..i + 4).and_then(|d| u32::from_str_radix(std::str::from_utf8(d).ok()?, 8).ok()).filter(|n| *n < 256).ok_or_else(bad)?;
            out.push(n as u8);
            i += 4;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::AsArray;

    fn how(sql: &str) -> How {
        parse(sql).unwrap().map_err(|e| e.1).unwrap().how
    }

    /// Reads `data` in pieces of `size` bytes.
    fn read(sql: &str, data: &[u8], n: usize, size: usize) -> Result<Vec<Vec<Option<String>>>, Fault> {
        let mut r = Reader::new(how(sql), (0..n).map(|i| (format!("c{i}"), 25)).collect());
        for p in data.chunks(size) {
            r.need = 0;
            r.push(p)?;
        }
        r.finish()?;
        let (c, lines) = r.take();
        Ok((0..lines.len()).map(|i| c.iter().map(|c| c.as_string::<i32>().iter().nth(i).unwrap().map(str::to_string)).collect()).collect())
    }

    #[test]
    fn what_is_written_is_read_again() {
        let rows: Vec<Vec<Option<&str>>> = vec![
            vec![Some("a\tb\\c\nd\re"), None, Some("")],
            vec![Some("\"q\" , x"), Some("\\N"), Some("\\.")],
            vec![Some("héllo"), Some("\u{8}\u{c}\u{b}|;"), Some("  two ")],
        ];
        let names: Vec<String> = (0..3).map(|i| format!("c{i}")).collect();
        for sql in ["COPY t FROM STDIN", "COPY t FROM STDIN (DELIMITER '|', NULL 'nix')", "COPY t FROM STDIN CSV", "COPY t FROM STDIN (FORMAT csv, DELIMITER ';', QUOTE '''', ESCAPE '\\', HEADER)", "COPY t FROM STDIN WITH CSV HEADER NULL AS 'nix'"] {
            let h = how(sql);
            let mut out = Vec::new();
            if h.header {
                h.write(&names, &[Some(b"x\ny"), Some(b"b"), Some(b"c")], &mut out);
            }
            for r in &rows {
                h.write(&names, &r.iter().map(|v| v.map(str::as_bytes)).collect::<Vec<_>>(), &mut out);
            }
            let want: Vec<Vec<Option<String>>> = rows.iter().map(|r| r.iter().map(|v| v.map(str::to_string)).collect()).collect();
            for size in [1, 2, 3, 7, 1000] {
                assert_eq!(read(sql, &out, 3, size).unwrap(), want, "{sql}, {size}: {}", String::from_utf8_lossy(&out));
            }
        }
    }

    #[test]
    fn wrong_lines_are_refused() {
        let code = |sql: &str, data: &[u8], n| read(sql, data, n, 5).unwrap_err().0;
        assert_eq!(code("COPY t FROM STDIN", b"1\t2\n3\n", 2), "22P04");
        assert_eq!(code("COPY t FROM STDIN", b"1\t2\t3\n", 2), "22P04");
        assert_eq!(code("COPY t FROM STDIN CSV", b"1,\"2\n", 2), "22P04");
        assert_eq!(code("COPY t FROM STDIN CSV", b"\xff,2\n", 2), "22021");
        assert_eq!(read("COPY t FROM STDIN", b"1\\x41\\101\\\n.\t2\r\n\\.\nrest", 2, 1).unwrap(), vec![vec![Some("1AA\n.".to_string()), Some("2".into())]]);
        let wrong = |sql: &str| parse(sql).unwrap().err().unwrap().0;
        assert_eq!(wrong("COPY t FROM '/etc/passwd'"), "0A000");
        assert_eq!(wrong("COPY t TO PROGRAM 'x'"), "0A000");
        assert_eq!(wrong("COPY t FROM STDIN (QUOTE 'x')"), "0A000");
        assert_eq!(wrong("COPY t FROM STDIN (FORMAT binary, HEADER)"), "42601");
        assert!(parse("SELECT 1").is_none() && parse("/* x */ COPY (SELECT 1) TO STDOUT (FORMAT csv, FORCE_QUOTE *)").unwrap().is_ok());
    }
}
