//! Reads PL/pgSQL. The SQL inside (expressions, queries, changes) is kept as text; the database's
//! own parser reads it, so everything it knows works in functions too.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Word,
    /// `"name"`.
    Quoted,
    /// `'text'`, `$$text$$`.
    Text,
    Number,
    Sign,
}

#[derive(Clone, Copy, Debug)]
pub struct Tok {
    pub kind: Kind,
    pub from: usize,
    pub to: usize,
}

/// A piece of SQL: an expression or a statement. The number finds what was made of it before.
#[derive(Debug)]
pub struct Frag {
    pub id: usize,
    pub sql: String,
}

impl Frag {
    pub fn new(sql: impl std::convert::Into<String>) -> Arc<Frag> {
        static NEXT: AtomicUsize = AtomicUsize::new(1);
        Arc::new(Frag { id: NEXT.fetch_add(1, Ordering::Relaxed), sql: sql.into() })
    }
}

type F = Arc<Frag>;

#[derive(Debug)]
pub struct Block {
    pub label: Option<String>,
    pub vars: Vec<Declared>,
    pub body: Vec<Stmt>,
    /// EXCEPTION: conditions and what to do.
    pub handlers: Vec<(Vec<String>, Vec<Stmt>)>,
}

#[derive(Debug)]
pub struct Declared {
    pub name: String,
    pub ty: String,
    pub constant: bool,
    pub not_null: bool,
    pub init: Option<F>,
}

/// `name` or `record.field`.
pub type Target = (String, Option<String>);

#[derive(Debug)]
pub struct Into {
    pub strict: bool,
    pub to: Vec<Target>,
}

#[derive(Debug)]
pub enum Stmt {
    Block(Block),
    Assign(Target, F),
    If(Vec<(F, Vec<Stmt>)>, Vec<Stmt>),
    /// CASE without ELSE that meets nothing is an error (None).
    Case(Option<F>, Vec<(Vec<F>, Vec<Stmt>)>, Option<Vec<Stmt>>),
    Loop(Option<String>, Vec<Stmt>),
    While(Option<String>, F, Vec<Stmt>),
    For { label: Option<String>, var: String, reverse: bool, from: F, to: F, by: Option<F>, body: Vec<Stmt> },
    ForRows { label: Option<String>, to: Vec<Target>, rows: Rows, body: Vec<Stmt> },
    ForEach { label: Option<String>, to: Target, list: F, body: Vec<Stmt> },
    /// (true: CONTINUE)
    Leave(bool, Option<String>, Option<F>),
    Return(Option<F>),
    /// A statement: with INTO, its first row goes there.
    Sql(F, Option<Into>),
    Perform(F),
    Execute(F, Vec<F>, Option<Into>),
    Raise { level: String, code: Option<String>, format: Option<String>, args: Vec<F>, options: Vec<(String, F)> },
    /// RAISE alone, in an exception handler.
    Again,
    Assert(F, Option<F>),
    /// GET [STACKED] DIAGNOSTICS.
    Diagnostics(Vec<(Target, String)>),
    Null,
}

#[derive(Debug)]
pub enum Rows {
    Query(F),
    Execute(F, Vec<F>),
}

pub fn scan(s: &str) -> Result<Vec<Tok>, String> {
    let b = s.as_bytes();
    let (mut i, mut out) = (0, Vec::new());
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80;
    while i < b.len() {
        let from = i;
        let kind = match b[i] {
            c if c.is_ascii_whitespace() => {
                i += 1;
                continue;
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                i += s[i..].find('\n').unwrap_or(s.len() - i);
                continue;
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                let mut depth = 0;
                loop {
                    match b.get(i..i + 2) {
                        Some(b"/*") => (depth, i) = (depth + 1, i + 2),
                        Some(b"*/") => (depth, i) = (depth - 1, i + 2),
                        Some(_) => i += 1,
                        None => return Err("unterminated comment".into()),
                    }
                    if depth == 0 {
                        break;
                    }
                }
                continue;
            }
            q @ (b'\'' | b'"') => {
                // E'..' has backslashes
                let slashes = q == b'\'' && out.last().is_some_and(|t: &Tok| t.kind == Kind::Word && t.to == i && s[t.from..t.to].eq_ignore_ascii_case("e"));
                i += 1;
                loop {
                    match b.get(i) {
                        None => return Err("unterminated quoted text".into()),
                        Some(b'\\') if slashes => i += 2,
                        Some(c) if *c == q && b.get(i + 1) == Some(&q) => i += 2,
                        Some(c) if *c == q => break,
                        _ => i += 1,
                    }
                }
                i += 1;
                if q == b'"' { Kind::Quoted } else { Kind::Text }
            }
            b'$' if b.get(i + 1).is_some_and(|c| *c == b'$' || (word(*c) && !c.is_ascii_digit())) => {
                let end = i + 1 + s[i + 1..].find('$').ok_or("unterminated dollar-quoted text")?;
                let tag = &s[i..=end];
                i = end + 1 + s[end + 1..].find(tag).ok_or("unterminated dollar-quoted text")? + tag.len();
                Kind::Text
            }
            b'$' => {
                i += 1;
                while i < b.len() && b[i].is_ascii_digit() {
                    i += 1;
                }
                Kind::Number
            }
            c if c.is_ascii_digit() => {
                while i < b.len() && (word(b[i]) || (b[i] == b'.' && b.get(i + 1) != Some(&b'.'))) {
                    i += 1;
                }
                Kind::Number
            }
            c if word(c) => {
                while i < b.len() && word(b[i]) {
                    i += 1;
                }
                Kind::Word
            }
            _ => {
                let two = b.get(i..i + 2).unwrap_or(&[]);
                i += if [&b":="[..], b"..", b"::", b"<<", b">>", b"<=", b">=", b"<>", b"!=", b"=>"].contains(&two) { 2 } else { 1 };
                Kind::Sign
            }
        };
        if i > b.len() {
            return Err("unterminated quoted text".into());
        }
        out.push(Tok { kind, from, to: i });
    }
    Ok(out)
}

/// The text of a `'..'` or `$tag$..$tag$` constant.
pub fn unquoted(s: &str) -> String {
    if s.starts_with('$') {
        let n = s[1..].find('$').map_or(0, |n| n + 2);
        return s[n..s.len() - n].to_string();
    }
    s[1..s.len() - 1].replace("''", "'")
}

struct P<'a> {
    s: &'a str,
    t: Vec<Tok>,
    i: usize,
    deep: usize,
}

type R<T> = Result<T, String>;

impl<'a> P<'a> {
    fn text(&self, i: usize) -> &'a str {
        self.t.get(i).map_or("", |t| &self.s[t.from..t.to])
    }
    fn is(&self, w: &str) -> bool {
        self.is_at(self.i, w)
    }
    fn is_at(&self, i: usize, w: &str) -> bool {
        self.t.get(i).is_some_and(|t| matches!(t.kind, Kind::Word | Kind::Sign)) && self.text(i).eq_ignore_ascii_case(w)
    }
    fn eat(&mut self, w: &str) -> bool {
        let y = self.is(w);
        self.i += y as usize;
        y
    }
    fn wrong<T>(&self, wanted: &str) -> R<T> {
        let line = self.t.get(self.i).map_or(self.s.lines().count(), |t| self.s[..t.from].matches('\n').count() + 1);
        let near = self.text(self.i);
        Err(format!("syntax error at or near \"{near}\", line {line} of the function: {wanted} expected"))
    }
    fn need(&mut self, w: &str) -> R<()> {
        if self.eat(w) { Ok(()) } else { self.wrong(w) }
    }
    fn name(&mut self) -> R<String> {
        let r = match self.t.get(self.i).map(|t| t.kind) {
            Some(Kind::Word) => self.text(self.i).to_lowercase(),
            Some(Kind::Quoted) => { let t = self.text(self.i); t[1..t.len() - 1].replace("\"\"", "\"") }
            _ => return self.wrong("a name"),
        };
        self.i += 1;
        Ok(r)
    }

    /// The text up to one of `ends` outside parentheses and CASE .. END (not taken itself).
    fn until(&mut self, ends: &[&str]) -> R<String> {
        let start = self.i;
        let (mut depth, mut cases) = (0i32, 0);
        while self.i < self.t.len() {
            if depth == 0 && cases == 0 && ends.iter().any(|e| self.is(e)) {
                break;
            }
            match self.text(self.i) {
                "(" | "[" => depth += 1,
                ")" | "]" => depth -= 1,
                ";" if depth <= 0 => return self.wrong(ends[0]),
                x if self.t[self.i].kind == Kind::Word && x.eq_ignore_ascii_case("case") => cases += 1,
                x if self.t[self.i].kind == Kind::Word && cases > 0 && x.eq_ignore_ascii_case("end") => cases -= 1,
                _ => {}
            }
            self.i += 1;
        }
        if self.i == start || self.i == self.t.len() {
            return self.wrong(if self.i == start { "an expression" } else { ends[0] });
        }
        Ok(self.s[self.t[start].from..self.t[self.i - 1].to].to_string())
    }
    fn expr(&mut self, ends: &[&str]) -> R<F> {
        Ok(Frag::new(self.until(ends)?))
    }

    fn target(&mut self) -> R<Target> {
        let n = self.name()?;
        Ok((n, if self.eat(".") { Some(self.name()?) } else { None }))
    }
    fn into(&mut self) -> R<Into> {
        let strict = self.eat("strict");
        let mut to = vec![self.target()?];
        while self.eat(",") {
            to.push(self.target()?);
        }
        Ok(Into { strict, to })
    }

    fn block(&mut self, label: Option<String>) -> R<Block> {
        let mut vars = Vec::new();
        while self.eat("declare") {
            while !self.is("begin") && !self.is("declare") {
                let name = self.name()?;
                if self.is("alias") || self.is("cursor") || self.is("no") || self.is("scroll") {
                    return Err(format!("DECLARE {name} {}: not supported", self.text(self.i).to_uppercase()));
                }
                let constant = self.eat("constant");
                let mut ty = self.until(&["not", ":=", "=", "default", ";"])?;
                if ty.eq_ignore_ascii_case("refcursor") {
                    return Err(format!("DECLARE {name} REFCURSOR: cursors are not supported; use FOR .. IN SELECT"));
                }
                ty = ty.trim().to_string();
                let not_null = self.eat("not");
                if not_null {
                    self.need("null")?;
                }
                let init = if self.eat(":=") || self.eat("=") || self.eat("default") { Some(self.expr(&[";"])?) } else { None };
                self.need(";")?;
                vars.push(Declared { name, ty, constant, not_null, init });
            }
        }
        self.need("begin")?;
        let body = self.stmts()?;
        let mut handlers = Vec::new();
        if self.eat("exception") {
            while self.eat("when") {
                let mut conds = Vec::new();
                loop {
                    let mut c = self.name()?;
                    if c == "sqlstate" {
                        if self.t.get(self.i).is_none_or(|t| t.kind != Kind::Text) {
                            return self.wrong("a code like '22012'");
                        }
                        c = unquoted(self.text(self.i));
                        self.i += 1;
                    } else if condition(&c).is_none() && c != "others" {
                        return Err(format!("unrecognized exception condition \"{c}\""));
                    }
                    conds.push(c);
                    if !self.eat("or") {
                        break;
                    }
                }
                self.need("then")?;
                handlers.push((conds, self.stmts()?));
            }
            if handlers.is_empty() {
                return self.wrong("WHEN");
            }
        }
        self.need("end")?;
        if !self.is(";") && self.i < self.t.len() {
            self.name()?; // the label again
        }
        if self.i < self.t.len() {
            self.need(";")?;
        }
        Ok(Block { label, vars, body, handlers })
    }

    fn stmts(&mut self) -> R<Vec<Stmt>> {
        self.deep += 1;
        if self.deep > 100 {
            return Err("blocks nested too deep".into());
        }
        let mut out = Vec::new();
        while !["end", "exception", "when", "else", "elsif", "elseif"].iter().any(|w| self.is(w)) {
            if self.i >= self.t.len() {
                return self.wrong("END");
            }
            if !self.eat(";") {
                out.push(self.stmt()?);
            }
        }
        self.deep -= 1;
        Ok(out)
    }

    fn looped(&mut self) -> R<Vec<Stmt>> {
        self.need("loop")?;
        let b = self.stmts()?;
        self.need("end")?;
        self.need("loop")?;
        if !self.is(";") {
            self.name()?;
        }
        self.need(";")?;
        Ok(b)
    }

    fn stmt(&mut self) -> R<Stmt> {
        let mut label = None;
        if self.eat("<<") {
            label = Some(self.name()?);
            self.need(">>")?;
        }
        if self.is("declare") || (self.is("begin") && !self.is_at(self.i + 1, ";")) {
            return Ok(Stmt::Block(self.block(label)?));
        }
        // `x := ..`, `x = ..`, `r.f := ..`
        if matches!(self.t.get(self.i).map(|t| t.kind), Some(Kind::Word | Kind::Quoted)) {
            let k = if self.is_at(self.i + 1, ".") { self.i + 3 } else { self.i + 1 };
            if self.is_at(k, ":=") || self.is_at(k, "=") {
                let to = self.target()?;
                self.i += 1;
                let e = self.expr(&[";"])?;
                self.need(";")?;
                return Ok(Stmt::Assign(to, e));
            }
            if self.is_at(k, "[") {
                return Err("assignment to an element of an array: not supported".into());
            }
        }
        let start = self.i;
        let word = self.text(self.i).to_lowercase();
        self.i += 1;
        let st = match word.as_str() {
            "null" => Stmt::Null,
            "if" => {
                let mut branches = Vec::new();
                let mut rest = Vec::new();
                loop {
                    let c = self.expr(&["then"])?;
                    self.need("then")?;
                    branches.push((c, self.stmts()?));
                    if self.eat("elsif") || self.eat("elseif") {
                        continue;
                    }
                    if self.eat("else") {
                        rest = self.stmts()?;
                    }
                    break;
                }
                self.need("end")?;
                self.need("if")?;
                Stmt::If(branches, rest)
            }
            "case" => {
                let of = if self.is("when") { None } else { Some(self.expr(&["when"])?) };
                let (mut branches, mut rest) = (Vec::new(), None);
                while self.eat("when") {
                    let mut vals = vec![self.expr(if of.is_some() { &["then", ","] } else { &["then"] })?];
                    while self.eat(",") {
                        vals.push(self.expr(&["then", ","])?);
                    }
                    self.need("then")?;
                    branches.push((vals, self.stmts()?));
                }
                if self.eat("else") {
                    rest = Some(self.stmts()?);
                }
                self.need("end")?;
                self.need("case")?;
                Stmt::Case(of, branches, rest)
            }
            "loop" => {
                self.i -= 1;
                return Ok(Stmt::Loop(label, self.looped()?));
            }
            "while" => {
                let c = self.expr(&["loop"])?;
                return Ok(Stmt::While(label, c, self.looped()?));
            }
            "foreach" => {
                let to = self.target()?;
                if self.eat("slice") {
                    return Err("FOREACH .. SLICE: not supported".into());
                }
                self.need("in")?;
                self.need("array")?;
                let list = self.expr(&["loop"])?;
                return Ok(Stmt::ForEach { label, to, list, body: self.looped()? });
            }
            "for" => {
                let mut to = vec![self.target()?];
                while self.eat(",") {
                    to.push(self.target()?);
                }
                self.need("in")?;
                if self.eat("execute") {
                    let q = self.expr(&["using", "loop"])?;
                    let args = if self.eat("using") { self.list(&["loop"])? } else { vec![] };
                    return Ok(Stmt::ForRows { label, to, rows: Rows::Execute(q, args), body: self.looped()? });
                }
                let reverse = self.eat("reverse");
                // a range has `..` before LOOP
                let at = self.i;
                let whole = self.until(&["..", "loop"])?;
                if !self.is("..") {
                    if self.i > at && !["select", "with", "(", "values", "insert", "update", "delete"].iter().any(|w| self.is_at(at, w)) {
                        return Err("FOR .. IN: a range (1..10), a query, or EXECUTE; cursors are not supported".into());
                    }
                    return Ok(Stmt::ForRows { label, to, rows: Rows::Query(Frag::new(whole)), body: self.looped()? });
                }
                self.i += 1;
                let last = self.expr(&["by", "loop"])?;
                let by = if self.eat("by") { Some(self.expr(&["loop"])?) } else { None };
                let [(var, None)] = to.as_slice() else { return Err("FOR over a range: one variable".into()) };
                return Ok(Stmt::For { label, var: var.clone(), reverse, from: Frag::new(whole), to: last, by, body: self.looped()? });
            }
            "exit" | "continue" => {
                let to = if self.is("when") || self.is(";") { None } else { Some(self.name()?) };
                let cond = if self.eat("when") { Some(self.expr(&[";"])?) } else { None };
                Stmt::Leave(word == "continue", to, cond)
            }
            "return" => {
                if (self.is("query") || self.is("next")) && !self.is_at(self.i + 1, ";") {
                    return Err(format!("RETURN {}: functions that return sets are not supported", self.text(self.i).to_uppercase()));
                }
                Stmt::Return(if self.is(";") { None } else { Some(self.expr(&[";"])?) })
            }
            "perform" => Stmt::Perform(Frag::new(format!("SELECT {}", self.until(&[";"])?))),
            "execute" => {
                let q = self.expr(&["into", "using", ";"])?;
                let (mut into, mut args) = (None, vec![]);
                loop {
                    if self.eat("into") {
                        into = Some(self.into()?);
                    } else if self.eat("using") {
                        args = self.list(&["into", ";"])?;
                    } else {
                        break;
                    }
                }
                Stmt::Execute(q, args, into)
            }
            "assert" => {
                let c = self.expr(&[",", ";"])?;
                Stmt::Assert(c, if self.eat(",") { Some(self.expr(&[";"])?) } else { None })
            }
            "get" => {
                let _ = self.eat("stacked") || self.eat("current");
                self.need("diagnostics")?;
                let mut items = Vec::new();
                loop {
                    let to = self.target()?;
                    if !self.eat("=") {
                        self.need(":=")?;
                    }
                    let what = self.name()?;
                    if !["row_count", "message_text", "returned_sqlstate"].contains(&what.as_str()) {
                        return Err(format!("GET DIAGNOSTICS {}: not supported", what.to_uppercase()));
                    }
                    items.push((to, what));
                    if !self.eat(",") {
                        break;
                    }
                }
                Stmt::Diagnostics(items)
            }
            "raise" => self.raise()?,
            "commit" | "rollback" | "savepoint" | "start" | "begin" => return Err(format!("{}: functions and procedures run inside their caller's transaction; use BEGIN .. EXCEPTION .. END to undo a part", word.to_uppercase())),
            "open" | "fetch" | "close" | "move" => return Err(format!("{}: cursors are not supported; use FOR .. IN SELECT", word.to_uppercase())),
            "select" | "with" | "insert" | "update" | "delete" | "values" | "call" | "create" | "drop" | "alter" | "truncate" | "(" => return self.sql(start),
            _ => {
                self.i = start;
                return self.wrong("a statement");
            }
        };
        self.need(";")?;
        Ok(st)
    }

    fn list(&mut self, ends: &[&str]) -> R<Vec<F>> {
        let ends = [&[","], ends].concat();
        let mut v = vec![self.expr(&ends)?];
        while self.eat(",") {
            v.push(self.expr(&ends)?);
        }
        Ok(v)
    }

    fn sql(&mut self, start: usize) -> R<Stmt> {
        self.i = start;
        let ddl = ["create", "drop", "alter", "truncate", "call"].iter().any(|w| self.is(w));
        let (mut depth, mut into, mut text) = (0i32, None, String::new());
        let mut from = self.t[start].from;
        while self.i < self.t.len() && !(depth == 0 && self.is(";")) {
            match self.text(self.i) {
                "(" => depth += 1,
                ")" => depth -= 1,
                _ => {}
            }
            if depth == 0 && !ddl && into.is_none() && self.i > start && self.is("into") && !self.is_at(self.i - 1, "insert") {
                text = self.s[from..self.t[self.i].from].to_string();
                self.i += 1;
                into = Some(self.into()?);
                from = self.t.get(self.i).map_or(self.s.len(), |t| t.from);
                continue;
            }
            self.i += 1;
        }
        let to = self.t.get(self.i).map_or(self.s.len(), |t| t.from);
        text += &self.s[from.min(to)..to];
        self.need(";")?;
        Ok(Stmt::Sql(Frag::new(text.trim()), into))
    }

    fn raise(&mut self) -> R<Stmt> {
        if self.is(";") {
            return Ok(Stmt::Again);
        }
        let level = ["debug", "log", "info", "notice", "warning", "exception"].iter().find(|l| self.is(l)).map(|l| l.to_string());
        self.i += level.is_some() as usize;
        let level = level.unwrap_or("exception".into());
        let (mut code, mut format, mut args, mut options) = (None, None, vec![], vec![]);
        match self.t.get(self.i).map(|t| t.kind) {
            Some(Kind::Text) => {
                format = Some(unquoted(self.text(self.i)));
                self.i += 1;
                if self.eat(",") {
                    args = self.list(&["using", ";"])?;
                }
                let marks = format.as_ref().unwrap().replace("%%", "").matches('%').count();
                if marks != args.len() {
                    return Err(format!("too {} parameters specified for RAISE", if marks > args.len() { "few" } else { "many" }));
                }
            }
            Some(Kind::Word) if !self.is("using") => {
                let n = self.name()?;
                code = Some(if n == "sqlstate" {
                    let c = unquoted(self.text(self.i));
                    self.i += 1;
                    c
                } else {
                    condition(&n).ok_or_else(|| format!("unrecognized exception condition \"{n}\""))?.to_string()
                });
            }
            _ => {}
        }
        if self.eat("using") {
            loop {
                let n = self.name()?;
                if !["errcode", "message", "detail", "hint", "constraint", "table", "column", "schema", "datatype"].contains(&n.as_str()) {
                    return Err(format!("unrecognized RAISE statement option \"{n}\""));
                }
                if !self.eat("=") {
                    self.need(":=")?;
                }
                options.push((n, self.expr(&[",", ";"])?));
                if !self.eat(",") {
                    break;
                }
            }
        }
        Ok(Stmt::Raise { level, code, format, args, options })
    }
}

/// The SQLSTATE of a condition's name.
pub fn condition(name: &str) -> Option<&'static str> {
    Some(match name {
        "unique_violation" => "23505",
        "foreign_key_violation" => "23503",
        "not_null_violation" => "23502",
        "check_violation" => "23514",
        "integrity_constraint_violation" => "23000",
        "no_data_found" => "P0002",
        "too_many_rows" => "P0003",
        "raise_exception" => "P0001",
        "assert_failure" => "P0004",
        "division_by_zero" => "22012",
        "numeric_value_out_of_range" => "22003",
        "invalid_text_representation" => "22P02",
        "string_data_right_truncation" => "22001",
        "null_value_not_allowed" => "22004",
        "invalid_parameter_value" => "22023",
        "data_exception" => "22000",
        "undefined_table" => "42P01",
        "undefined_column" => "42703",
        "undefined_function" => "42883",
        "duplicate_table" => "42P07",
        "insufficient_privilege" => "42501",
        "syntax_error" => "42601",
        "serialization_failure" => "40001",
        "deadlock_detected" => "40P01",
        "lock_not_available" => "55P03",
        "object_not_in_prerequisite_state" => "55000",
        "case_not_found" => "20000",
        "query_canceled" => "57014",
        "feature_not_supported" => "0A000",
        _ => return None,
    })
}

pub fn parse(src: &str) -> R<Block> {
    let mut p = P { s: src, t: scan(src)?, i: 0, deep: 0 };
    let mut label = None;
    if p.eat("<<") {
        label = Some(p.name()?);
        p.need(">>")?;
    }
    let b = p.block(label)?;
    if p.i < p.t.len() {
        return p.wrong("the end");
    }
    Ok(b)
}

/// The statements of a `LANGUAGE sql` function; the last one gives the result.
pub fn parse_sql_body(src: &str) -> R<Block> {
    let mut body = Vec::new();
    let (mut depth, mut from) = (0, None);
    let toks = scan(src)?;
    for (i, t) in toks.iter().enumerate() {
        let s = &src[t.from..t.to];
        match s {
            "(" => depth += 1,
            ")" => depth -= 1,
            _ => {}
        }
        let end = depth == 0 && s == ";";
        if !end {
            from.get_or_insert(t.from);
        }
        if let (true, Some(f)) = (end || i + 1 == toks.len(), from) {
            body.push(Stmt::Sql(Frag::new(&src[f..if end { t.from } else { t.to }]), None));
            from = None;
        }
    }
    if body.is_empty() {
        return Err("a function's body cannot be empty".into());
    }
    Ok(Block { label: None, vars: vec![], body, handlers: vec![] })
}

/// Every piece of SQL in a body, with whether it is an expression.
pub fn pieces<'a>(b: &'a [Stmt], f: &mut dyn FnMut(&'a Frag, bool) -> R<()>) -> R<()> {
    for s in b {
        match s {
            Stmt::Block(b) => block_pieces(b, f)?,
            Stmt::Assign(_, e) | Stmt::Return(Some(e)) => f(e, true)?,
            Stmt::If(v, rest) => {
                for (c, b) in v {
                    f(c, true)?;
                    pieces(b, f)?;
                }
                pieces(rest, f)?;
            }
            Stmt::Case(of, v, rest) => {
                of.iter().try_for_each(|e| f(e, true))?;
                for (c, b) in v {
                    c.iter().try_for_each(|e| f(e, true))?;
                    pieces(b, f)?;
                }
                rest.iter().try_for_each(|b| pieces(b, f))?;
            }
            Stmt::Loop(_, b) => pieces(b, f)?,
            Stmt::While(_, c, b) => {
                f(c, true)?;
                pieces(b, f)?;
            }
            Stmt::For { from, to, by, body, .. } => {
                [Some(from), Some(to), by.as_ref()].into_iter().flatten().try_for_each(|e| f(e, true))?;
                pieces(body, f)?;
            }
            Stmt::ForRows { rows, body, .. } => {
                match rows {
                    Rows::Query(q) => f(q, false)?,
                    Rows::Execute(q, a) => std::iter::once(q).chain(a).try_for_each(|e| f(e, true))?,
                }
                pieces(body, f)?;
            }
            Stmt::ForEach { list, body, .. } => {
                f(list, true)?;
                pieces(body, f)?;
            }
            Stmt::Leave(_, _, c) => c.iter().try_for_each(|e| f(e, true))?,
            Stmt::Sql(q, _) | Stmt::Perform(q) => f(q, false)?,
            Stmt::Execute(q, a, _) => std::iter::once(q).chain(a).try_for_each(|e| f(e, true))?,
            Stmt::Raise { args, options, .. } => args.iter().chain(options.iter().map(|o| &o.1)).try_for_each(|e| f(e, true))?,
            Stmt::Assert(c, m) => std::iter::once(c).chain(m).try_for_each(|e| f(e, true))?,
            Stmt::Return(None) | Stmt::Again | Stmt::Diagnostics(_) | Stmt::Null => {}
        }
    }
    Ok(())
}

pub fn block_pieces<'a>(b: &'a Block, f: &mut dyn FnMut(&'a Frag, bool) -> R<()>) -> R<()> {
    b.vars.iter().filter_map(|v| v.init.as_ref()).try_for_each(|e| f(e, true))?;
    pieces(&b.body, f)?;
    b.handlers.iter().try_for_each(|h| pieces(&h.1, f))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_every_form() {
        let b = parse(
            "<<outer>> DECLARE n INT NOT NULL := 1; r RECORD; t a.b%TYPE; BEGIN
             /* c /* nested */ */ FOR i IN REVERSE 10..n+1 BY 2 LOOP CONTINUE outer WHEN i = 3; END LOOP;
             FOR r IN SELECT CASE WHEN a THEN 1 ELSE 2 END AS x FROM t LOOP n := n + r.x; END LOOP;
             IF CASE WHEN n > 1 THEN true ELSE false END THEN NULL; ELSIF n = 2 THEN r.x = 5; ELSE RAISE NOTICE 'at % of %%', n; END IF;
             SELECT a, b INTO STRICT n, r.x FROM t WHERE c IN (SELECT 1); INSERT INTO t (a) VALUES ('it''s; ok') RETURNING a INTO n;
             CASE n WHEN 1, 2 THEN NULL; ELSE PERFORM f(n); END CASE;
             EXECUTE 'select ' || quote_literal(n) INTO n USING 1, n + 1;
             BEGIN n := 1 / 0; EXCEPTION WHEN division_by_zero OR SQLSTATE '22003' THEN RAISE; WHEN OTHERS THEN GET STACKED DIAGNOSTICS n = MESSAGE_TEXT; END;
             RETURN n; END",
        )
        .unwrap();
        assert_eq!((b.vars.len(), b.body.len(), b.vars[2].ty.as_str()), (3, 9, "a.b%TYPE"));
        let Stmt::Sql(q, Some(i)) = &b.body[3] else { panic!("{:?}", b.body[3]) };
        assert_eq!((q.sql.as_str(), i.strict, i.to.len()), ("SELECT a, b FROM t WHERE c IN (SELECT 1)", true, 2));
        for bad in ["BEGIN x := ; END", "BEGIN IF a THEN END", "BEGIN COMMIT; END", "BEGIN RAISE 'a %'; END", "BEGIN RETURN NEXT 1; END", "BEGIN foo; END", "BEGIN NULL; END; x", "BEGIN a := 'x; END"] {
            assert!(parse(bad).is_err(), "{bad}");
        }
        assert_eq!(parse_sql_body("INSERT INTO t VALUES (';'); SELECT 1").unwrap().body.len(), 2);
    }

    #[test]
    fn do_and_procedures_in_plain_forms() {
        assert_eq!(super::super::plain("SELECT 1; DO $x$ BEGIN a := 'b;'; END $x$ LANGUAGE plpgsql; SELECT 2").unwrap(), format!("SELECT 1; CALL {}(' BEGIN a := ''b;''; END '); SELECT 2", super::super::DO));
        assert_eq!(super::super::plain("CREATE OR REPLACE PROCEDURE p(a NUMERIC(5, 2)) LANGUAGE sql AS $$ SELECT 1 $$").unwrap(), "CREATE OR REPLACE FUNCTION p(a NUMERIC(5, 2)) RETURNS speedydb_procedure LANGUAGE sql AS $$ SELECT 1 $$");
        assert!(super::super::plain("INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING").is_none());
        assert!(super::super::plain("SELECT 'DO $$ x $$'").is_none());
    }
}
