//! Functions, procedures and triggers of application tables (A7): what is kept of them, and how
//! their text is read. `sql::functions` runs them.

pub mod parser;

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use crate::rows::value::{put_bytes, put_u64, Reader};
use parser::{Block, Frag};

pub const ON_INSERT: u8 = 1;
pub const ON_UPDATE: u8 = 2;
pub const ON_DELETE: u8 = 4;

#[derive(Clone, Debug, PartialEq)]
pub struct Param {
    pub name: String,
    pub ty: String,
    pub default: Option<String>,
}

#[derive(Debug)]
pub struct Func {
    pub name: String,
    pub params: Vec<Param>,
    /// The type's text; `void`, `trigger`.
    pub returns: String,
    /// `LANGUAGE sql`, else PL/pgSQL.
    pub sql: bool,
    pub body: String,
    /// A NULL argument gives NULL without a run.
    pub strict: bool,
    /// Called with CALL.
    pub procedure: bool,
    code: OnceLock<Result<Arc<Block>, String>>,
}

impl Func {
    pub fn new(name: String, params: Vec<Param>, returns: String, sql: bool, body: String, strict: bool, procedure: bool) -> Func {
        Func { name, params, returns, sql, body, strict, procedure, code: OnceLock::new() }
    }

    pub fn code(&self) -> Result<Arc<Block>, String> {
        self.code.get_or_init(|| if self.sql { parser::parse_sql_body(&self.body) } else { parser::parse(&self.body) }.map(Arc::new)).clone()
    }

    fn put(&self, w: &mut Vec<u8>) {
        put_bytes(w, self.name.as_bytes());
        put_u64(w, self.params.len() as u64);
        for p in &self.params {
            put_bytes(w, p.name.as_bytes());
            put_bytes(w, p.ty.as_bytes());
            w.push(p.default.is_some() as u8);
            if let Some(d) = &p.default {
                put_bytes(w, d.as_bytes());
            }
        }
        put_bytes(w, self.returns.as_bytes());
        put_bytes(w, self.body.as_bytes());
        w.push(self.sql as u8 | (self.strict as u8) << 1 | (self.procedure as u8) << 2);
    }

    fn get(r: &mut Reader) -> Result<Func, String> {
        let name = r.text()?;
        let mut params = Vec::new();
        for _ in 0..r.count()? {
            params.push(Param { name: r.text()?, ty: r.text()?, default: if r.u8()? == 1 { Some(r.text()?) } else { None } });
        }
        let (returns, body, how) = (r.text()?, r.text()?, r.u8()?);
        Ok(Func::new(name, params, returns, how & 1 != 0, body, how & 2 != 0, how & 4 != 0))
    }
}

#[derive(Debug)]
pub struct Trigger {
    pub name: String,
    /// The table's `Meta::number`.
    pub table: u32,
    pub before: bool,
    /// FOR EACH ROW, else once for the statement.
    pub row: bool,
    pub events: u8,
    /// `UPDATE OF` these columns only; none: any.
    pub columns: Vec<String>,
    pub when: Option<String>,
    pub func: String,
    pub cond: OnceLock<Arc<Frag>>,
}

impl Trigger {
    fn put(&self, w: &mut Vec<u8>) {
        put_bytes(w, self.name.as_bytes());
        put_u64(w, self.table as u64);
        w.push(self.before as u8 | (self.row as u8) << 1 | (self.when.is_some() as u8) << 2);
        w.push(self.events);
        put_u64(w, self.columns.len() as u64);
        self.columns.iter().for_each(|c| put_bytes(w, c.as_bytes()));
        if let Some(c) = &self.when {
            put_bytes(w, c.as_bytes());
        }
        put_bytes(w, self.func.as_bytes());
    }

    fn get(r: &mut Reader) -> Result<Trigger, String> {
        let (name, table, how, events) = (r.text()?, r.u64()? as u32, r.u8()?, r.u8()?);
        let columns = (0..r.count()?).map(|_| r.text()).collect::<Result<_, _>>()?;
        let when = if how & 4 != 0 { Some(r.text()?) } else { None };
        Ok(Trigger { name, table, before: how & 1 != 0, row: how & 2 != 0, events, columns, when, func: r.text()?, cond: OnceLock::new() })
    }
}

/// A change of the functions and triggers, as the log has it.
#[derive(Clone, Debug)]
pub enum CodeOp {
    Func(Arc<Func>),
    DropFunc(String),
    Trigger(Arc<Trigger>),
    DropTrigger(u32, String),
}

impl CodeOp {
    pub fn put(&self, w: &mut Vec<u8>) {
        match self {
            CodeOp::Func(f) => {
                w.push(1);
                f.put(w);
            }
            CodeOp::DropFunc(n) => {
                w.push(2);
                put_bytes(w, n.as_bytes());
            }
            CodeOp::Trigger(t) => {
                w.push(3);
                t.put(w);
            }
            CodeOp::DropTrigger(t, n) => {
                w.push(4);
                put_u64(w, *t as u64);
                put_bytes(w, n.as_bytes());
            }
        }
    }

    pub fn get(r: &mut Reader) -> Result<CodeOp, String> {
        Ok(match r.u8()? {
            1 => CodeOp::Func(Arc::new(Func::get(r)?)),
            2 => CodeOp::DropFunc(r.text()?),
            3 => CodeOp::Trigger(Arc::new(Trigger::get(r)?)),
            4 => CodeOp::DropTrigger(r.u64()? as u32, r.text()?),
            k => return Err(format!("unknown change of functions {k}")),
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct Code {
    pub funcs: BTreeMap<String, Arc<Func>>,
    /// By table number and name: several on one table run in the order of their names.
    pub triggers: BTreeMap<(u32, String), Arc<Trigger>>,
}

impl Code {
    pub fn apply(&mut self, op: &CodeOp) {
        match op {
            CodeOp::Func(f) => drop(self.funcs.insert(f.name.clone(), f.clone())),
            CodeOp::DropFunc(n) => drop(self.funcs.remove(n)),
            CodeOp::Trigger(t) => drop(self.triggers.insert((t.table, t.name.clone()), t.clone())),
            CodeOp::DropTrigger(t, n) => drop(self.triggers.remove(&(*t, n.clone()))),
        }
    }

    pub fn drop_table(&mut self, number: u32) {
        self.triggers.retain(|k, _| k.0 != number);
    }

    pub fn of_table(&self, number: u32) -> impl Iterator<Item = &Arc<Trigger>> {
        self.triggers.range((number, String::new())..).take_while(move |x| x.0.0 == number).map(|x| x.1)
    }

    pub fn is_empty(&self) -> bool {
        self.funcs.is_empty() && self.triggers.is_empty()
    }

    pub fn put(&self, w: &mut Vec<u8>) {
        put_u64(w, self.funcs.len() as u64);
        self.funcs.values().for_each(|f| f.put(w));
        put_u64(w, self.triggers.len() as u64);
        self.triggers.values().for_each(|t| t.put(w));
    }

    pub fn get(r: &mut Reader) -> Result<Code, String> {
        let mut c = Code::default();
        for _ in 0..r.count()? {
            c.apply(&CodeOp::Func(Arc::new(Func::get(r)?)));
        }
        for _ in 0..r.count()? {
            c.apply(&CodeOp::Trigger(Arc::new(Trigger::get(r)?)));
        }
        Ok(c)
    }
}

/// The function a DO block is called as.
pub const DO: &str = "speedydb_do_block";

/// `DO $$ .. $$` and `CREATE PROCEDURE` in forms the SQL parser takes: a CALL with the block's
/// text, and a function that returns nothing.
pub fn plain(sql: &str) -> Option<String> {
    let up = sql.to_ascii_uppercase();
    if !up.contains("DO") && !up.contains("PROCEDURE") {
        return None;
    }
    let toks = parser::scan(sql).ok()?;
    let is = |i: usize, w: &str| toks.get(i).is_some_and(|t| t.kind == parser::Kind::Word && sql[t.from..t.to].eq_ignore_ascii_case(w));
    let sign = |i: usize, s: &str| toks.get(i).is_some_and(|t| t.kind == parser::Kind::Sign && &sql[t.from..t.to] == s);
    let (mut out, mut at, mut first) = (String::new(), 0, true);
    for i in 0..toks.len() {
        if first && is(i, "DO") {
            let mut k = i + 1;
            if is(k, "LANGUAGE") {
                k += 2;
            }
            let Some(t) = toks.get(k).filter(|t| t.kind == parser::Kind::Text) else { first = false; continue };
            let body = parser::unquoted(&sql[t.from..t.to]);
            let mut to = t.to;
            if is(k + 1, "LANGUAGE") {
                to = toks.get(k + 2)?.to;
            }
            out += &sql[at..toks[i].from];
            out += &format!("CALL {DO}('{}')", body.replace('\'', "''"));
            at = to;
        }
        if first && is(i, "CREATE") {
            let k = if is(i + 1, "OR") { i + 3 } else { i + 1 };
            if is(k, "PROCEDURE") {
                // the arguments end at the closing parenthesis
                let (mut depth, mut j) = (0, k + 1);
                while j < toks.len() {
                    if sign(j, "(") { depth += 1 } else if sign(j, ")") { depth -= 1; if depth == 0 { break } }
                    j += 1;
                }
                out += &sql[at..toks[k].from];
                out += "FUNCTION";
                out += &sql[toks[k].to..toks.get(j)?.to];
                out += " RETURNS speedydb_procedure";
                at = toks[j].to;
            }
        }
        first = sign(i, ";");
    }
    if at == 0 {
        return None;
    }
    out += &sql[at..];
    Some(out)
}
