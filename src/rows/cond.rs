//! Which rows an index holds (`CREATE INDEX .. WHERE`): conditions on one row's own columns, kept
//! as a tree that the store can test by itself, also while it reads its log.

use std::cmp::Ordering;

use super::value::{put_row, put_u64, Reader, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cmp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Cond {
    All(Vec<Cond>),
    Any(Vec<Cond>),
    Not(Box<Cond>),
    /// The column is NULL.
    Null(usize),
    /// A yes-or-no column's own value.
    Bool(usize),
    Is(usize, Cmp, Value),
    In(usize, Vec<Value>),
    /// `IS TRUE`, `IS FALSE`: never NULL.
    Sure(Box<Cond>, bool),
}

/// A column whose value is not known here.
pub struct Unknown;

impl Cond {
    /// True, false or (None) NULL. `of`: a column's value, None if it is not known.
    pub fn eval<'a>(&self, of: &dyn Fn(usize) -> Option<&'a Value>) -> Result<Option<bool>, Unknown> {
        // (one part may settle it whatever the unknown ones are)
        let join = |v: &[Cond], settles: bool| {
            let (mut null, mut unknown) = (false, false);
            for c in v {
                match c.eval(of) {
                    Ok(Some(b)) if b == settles => return Ok(Some(settles)),
                    Ok(Some(_)) => {}
                    Ok(None) => null = true,
                    Err(_) => unknown = true,
                }
            }
            if unknown { Err(Unknown) } else { Ok((!null).then_some(!settles)) }
        };
        let get = |c: usize| of(c).ok_or(Unknown);
        Ok(match self {
            Cond::All(v) => join(v, false)?,
            Cond::Any(v) => join(v, true)?,
            Cond::Not(c) => c.eval(of)?.map(|b| !b),
            Cond::Null(c) => Some(get(*c)?.is_null()),
            Cond::Bool(c) => if let Value::Bool(b) = get(*c)? { Some(*b) } else { None },
            Cond::Is(c, how, v) => match get(*c)? {
                Value::Null => None,
                x => {
                    let o = x.cmp(v);
                    Some(match how {
                        Cmp::Eq => o == Ordering::Equal,
                        Cmp::Ne => o != Ordering::Equal,
                        Cmp::Lt => o == Ordering::Less,
                        Cmp::Le => o != Ordering::Greater,
                        Cmp::Gt => o == Ordering::Greater,
                        Cmp::Ge => o != Ordering::Less,
                    })
                }
            },
            Cond::In(c, v) => match get(*c)? {
                Value::Null => None,
                x => Some(v.contains(x)),
            },
            Cond::Sure(c, b) => Some(c.eval(of)? == Some(*b)),
        })
    }

    /// Whether a whole row fulfils it.
    pub fn holds(&self, row: &[Value]) -> bool {
        matches!(self.eval(&|c| row.get(c)), Ok(Some(true)))
    }

    /// Changes the numbers of the columns.
    pub fn columns(&mut self, f: &mut dyn FnMut(&mut usize)) {
        match self {
            Cond::All(v) | Cond::Any(v) => v.iter_mut().for_each(|c| c.columns(f)),
            Cond::Not(c) | Cond::Sure(c, _) => c.columns(f),
            Cond::Null(c) | Cond::Bool(c) | Cond::Is(c, ..) | Cond::In(c, _) => f(c),
        }
    }

    pub fn uses(&self, column: usize) -> bool {
        let mut any = false;
        self.clone().columns(&mut |c| any |= *c == column);
        any
    }

    pub fn put(&self, w: &mut Vec<u8>) {
        let mut many = |tag: u8, v: &[Cond]| {
            w.push(tag);
            put_u64(w, v.len() as u64);
            v.iter().for_each(|c| c.put(w));
        };
        match self {
            Cond::All(v) => many(0, v),
            Cond::Any(v) => many(1, v),
            Cond::Not(c) => {
                w.push(2);
                c.put(w);
            }
            Cond::Null(c) => {
                w.push(3);
                put_u64(w, *c as u64);
            }
            Cond::Bool(c) => {
                w.push(4);
                put_u64(w, *c as u64);
            }
            Cond::Is(c, how, v) => {
                w.extend_from_slice(&[5, *how as u8]);
                put_u64(w, *c as u64);
                put_row(w, std::slice::from_ref(v));
            }
            Cond::In(c, v) => {
                w.push(6);
                put_u64(w, *c as u64);
                put_row(w, v);
            }
            Cond::Sure(c, b) => {
                w.extend_from_slice(&[7, *b as u8]);
                c.put(w);
            }
        }
    }

    pub fn get(r: &mut Reader, deep: usize) -> Result<Cond, String> {
        if deep > 100 {
            return Err("an index's condition is nested too deeply".into());
        }
        let many = |r: &mut Reader| (0..r.count()?).map(|_| Cond::get(r, deep + 1)).collect::<Result<Vec<_>, String>>();
        Ok(match r.u8()? {
            0 => Cond::All(many(r)?),
            1 => Cond::Any(many(r)?),
            2 => Cond::Not(Box::new(Cond::get(r, deep + 1)?)),
            3 => Cond::Null(r.u64()? as usize),
            4 => Cond::Bool(r.u64()? as usize),
            5 => {
                let how = [Cmp::Eq, Cmp::Ne, Cmp::Lt, Cmp::Le, Cmp::Gt, Cmp::Ge].get(r.u8()? as usize).copied().ok_or("unknown comparison")?;
                let c = r.u64()? as usize;
                Cond::Is(c, how, r.row()?.first().cloned().ok_or("a value is missing")?)
            }
            6 => {
                let c = r.u64()? as usize;
                Cond::In(c, r.row()?.to_vec())
            }
            7 => {
                let b = r.u8()? != 0;
                Cond::Sure(Box::new(Cond::get(r, deep + 1)?), b)
            }
            t => return Err(format!("unknown condition {t}")),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conditions_follow_sql_and_survive_writing() {
        let c = Cond::Any(vec![Cond::All(vec![Cond::Null(0), Cond::Not(Box::new(Cond::Bool(1)))]), Cond::Is(2, Cmp::Ge, Value::Int(5)), Cond::In(2, vec![Value::Int(1)]), Cond::Sure(Box::new(Cond::Bool(1)), true)]);
        let mut w = Vec::new();
        c.put(&mut w);
        assert_eq!(Cond::get(&mut Reader { b: &w }, 0).unwrap(), c);
        let row = |a, b, n| vec![a, b, n];
        assert!(c.holds(&row(Value::Null, Value::Bool(false), Value::Null)));
        assert!(!c.holds(&row(Value::Null, Value::Null, Value::Int(4))));
        assert!(c.holds(&row(Value::Int(1), Value::Bool(false), Value::Int(5))));
        // (NOT NULL is NULL; an unknown column stays unknown unless another part settles it)
        assert!(matches!(Cond::Not(Box::new(Cond::Bool(0))).eval(&|_| Some(&Value::Null)), Ok(None)));
        assert!(Cond::Bool(0).eval(&|_| None).is_err());
        let five = Value::Int(5);
        assert!(matches!(c.eval(&|i| (i == 2).then_some(&five)), Ok(Some(true))));
        for n in 0..w.len() {
            assert!(Cond::get(&mut Reader { b: &w[..n] }, 0).is_err());
        }
    }
}
