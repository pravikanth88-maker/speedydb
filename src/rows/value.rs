//! Values, column types and rows of application tables, and how they are written to disk.

use std::cmp::Ordering;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    /// The digits; the scale is the column's.
    Dec(i128),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since 1970-01-01.
    Time(i64),
    Text(Arc<str>),
    Bytes(Arc<[u8]>),
    /// An array; its values are of one simple type or NULL.
    List(Arc<[Value]>),
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    fn rank(&self) -> u8 {
        match self {
            Value::Bool(_) => 0,
            Value::Int(_) => 1,
            Value::Float(_) => 2,
            Value::Dec(_) => 3,
            Value::Date(_) => 4,
            Value::Time(_) => 5,
            Value::Text(_) => 6,
            Value::Bytes(_) => 7,
            Value::List(_) => 8,
            Value::Null => 9, // last, as PostgreSQL sorts them
        }
    }
}

/// PostgreSQL's order of doubles: -0 equals 0, NaN equals NaN and is the largest.
fn cmp_f64(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
}

/// A total order (for keys): NULL equals NULL here; that NULLs never clash in a unique key is the
/// key's rule (`Key::clashes`), not the order's.
impl Ord for Value {
    fn cmp(&self, o: &Self) -> Ordering {
        match (self, o) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            (Value::Int(a), Value::Int(b)) => a.cmp(b),
            (Value::Float(a), Value::Float(b)) => cmp_f64(*a, *b),
            (Value::Dec(a), Value::Dec(b)) => a.cmp(b),
            (Value::Date(a), Value::Date(b)) => a.cmp(b),
            (Value::Time(a), Value::Time(b)) => a.cmp(b),
            (Value::Text(a), Value::Text(b)) => a.cmp(b),
            (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),
            (Value::List(a), Value::List(b)) => a.cmp(b),
            _ => self.rank().cmp(&o.rank()),
        }
    }
}
impl PartialOrd for Value {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl PartialEq for Value {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for Value {}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Type {
    Bool,
    /// Whole numbers of 2, 4 or 8 bytes.
    Int(u8),
    /// 4 or 8 bytes.
    Float(u8),
    Dec(u8, i8),
    Date,
    /// Without a time zone, or (true) with one, kept in UTC.
    Time(bool),
    Text,
    Bytes,
    /// Text in `rows::json`'s form.
    Json,
    Uuid,
    /// An array of a simple type, which stands here as it is written to disk.
    List([u8; 3]),
}

/// Marks an array among the types on disk.
const LIST: u8 = 0x40;

impl Type {
    /// The array of this type; None: it is one.
    pub fn list(self) -> Option<Type> {
        let mut w = Vec::new();
        self.put(&mut w);
        (!matches!(self, Type::List(_))).then(|| Type::List([w[0], w[1], w[2]]))
    }

    /// What an array holds.
    pub fn item(self) -> Option<Type> {
        let Type::List(b) = self else { return None };
        Type::get(&mut Reader { b: &b }).ok()
    }

    /// Whether `v` can be stored in a column of this type.
    pub fn holds(&self, v: &Value) -> bool {
        match (self, v) {
            (_, Value::Null) | (Type::Bool, Value::Bool(_)) | (Type::Float(_), Value::Float(_)) => true,
            (Type::Int(n), Value::Int(x)) => match n {
                2 => i16::try_from(*x).is_ok(),
                4 => i32::try_from(*x).is_ok(),
                _ => true,
            },
            (Type::Dec(p, _), Value::Dec(x)) => x.unsigned_abs() < 10u128.pow(*p as u32),
            (Type::Date, Value::Date(_)) | (Type::Time(_), Value::Time(_)) | (Type::Text | Type::Json | Type::Uuid, Value::Text(_)) | (Type::Bytes, Value::Bytes(_)) => true,
            (Type::List(_), Value::List(v)) => self.item().is_some_and(|t| v.iter().all(|v| t.holds(v))),
            _ => false,
        }
    }

    pub fn put(&self, w: &mut Vec<u8>) {
        let (a, b, c) = match *self {
            Type::Bool => (0, 0, 0),
            Type::Int(n) => (1, n, 0),
            Type::Float(n) => (2, n, 0),
            Type::Dec(p, s) => (3, p, s as u8),
            Type::Date => (4, 0, 0),
            Type::Time(z) => (5, z as u8, 0),
            Type::Text => (6, 0, 0),
            Type::Bytes => (7, 0, 0),
            Type::Json => (8, 0, 0),
            Type::Uuid => (9, 0, 0),
            Type::List([a, b, c]) => (a | LIST, b, c),
        };
        w.extend_from_slice(&[a, b, c]);
    }

    pub fn get(r: &mut Reader) -> Result<Type, String> {
        let t = r.take(3)?;
        Ok(match (t[0], t[1], t[2]) {
            (0, ..) => Type::Bool,
            (1, n @ (2 | 4 | 8), _) => Type::Int(n),
            (2, n @ (4 | 8), _) => Type::Float(n),
            (3, p @ 1..=38, s) => Type::Dec(p, s as i8),
            (4, ..) => Type::Date,
            (5, z, _) => Type::Time(z == 1),
            (6, ..) => Type::Text,
            (7, ..) => Type::Bytes,
            (8, ..) => Type::Json,
            (9, ..) => Type::Uuid,
            (a, b, c) if a & LIST != 0 => {
                let of = [a & !LIST, b, c];
                if of[0] & LIST != 0 || Type::get(&mut Reader { b: &of }).is_err() {
                    return Err(format!("unknown column type {t:?}"));
                }
                Type::List(of)
            }
            _ => return Err(format!("unknown column type {t:?}")),
        })
    }
}

pub type Row = Arc<[Value]>;

/// Whole numbers in as few bytes as they need, 7 bits each.
pub fn put_u64(w: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        w.push(v as u8 | 0x80);
        v >>= 7;
    }
    w.push(v as u8);
}

pub fn put_bytes(w: &mut Vec<u8>, b: &[u8]) {
    put_u64(w, b.len() as u64);
    w.extend_from_slice(b);
}

pub fn put_value(w: &mut Vec<u8>, v: &Value) {
    let zigzag = |x: i64| ((x << 1) ^ (x >> 63)) as u64;
    match v {
        Value::Null => w.push(0),
        Value::Bool(b) => w.push(1 + *b as u8),
        Value::Int(x) => {
            w.push(3);
            put_u64(w, zigzag(*x));
        }
        Value::Float(x) => {
            w.push(4);
            w.extend_from_slice(&x.to_le_bytes());
        }
        Value::Dec(x) => {
            w.push(5);
            w.extend_from_slice(&x.to_le_bytes());
        }
        Value::Date(x) => {
            w.push(6);
            put_u64(w, zigzag(*x as i64));
        }
        Value::Time(x) => {
            w.push(7);
            put_u64(w, zigzag(*x));
        }
        Value::Text(x) => {
            w.push(8);
            put_bytes(w, x.as_bytes());
        }
        Value::Bytes(x) => {
            w.push(9);
            put_bytes(w, x);
        }
        Value::List(x) => {
            w.push(10);
            put_row(w, x);
        }
    }
}

pub fn put_row(w: &mut Vec<u8>, r: &[Value]) {
    put_u64(w, r.len() as u64);
    r.iter().for_each(|v| put_value(w, v));
}

/// Reads what the `put_` functions wrote. Damaged bytes give an error, never a panic.
pub struct Reader<'a> {
    pub b: &'a [u8],
}

impl<'a> Reader<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if n > self.b.len() {
            return Err("record ends too early".into());
        }
        let (a, b) = self.b.split_at(n);
        self.b = b;
        Ok(a)
    }

    pub fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    pub fn u64(&mut self) -> Result<u64, String> {
        let mut v = 0u64;
        for i in 0..10 {
            let b = self.u8()?;
            v |= ((b & 0x7f) as u64) << (7 * i);
            if b < 0x80 {
                return Ok(v);
            }
        }
        Err("number too long".into())
    }

    /// A count of things that take at least a byte each.
    pub fn count(&mut self) -> Result<usize, String> {
        let n = self.u64()?;
        if n > self.b.len() as u64 {
            return Err("count larger than its record".into());
        }
        Ok(n as usize)
    }

    pub fn bytes(&mut self) -> Result<&'a [u8], String> {
        let n = self.count()?;
        self.take(n)
    }

    pub fn text(&mut self) -> Result<String, String> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| "text is not UTF-8".into())
    }

    fn signed(&mut self) -> Result<i64, String> {
        let v = self.u64()?;
        Ok((v >> 1) as i64 ^ -((v & 1) as i64))
    }

    pub fn value(&mut self) -> Result<Value, String> {
        Ok(match self.u8()? {
            0 => Value::Null,
            1 => Value::Bool(false),
            2 => Value::Bool(true),
            3 => Value::Int(self.signed()?),
            4 => Value::Float(f64::from_le_bytes(self.take(8)?.try_into().unwrap())),
            5 => Value::Dec(i128::from_le_bytes(self.take(16)?.try_into().unwrap())),
            6 => Value::Date(i32::try_from(self.signed()?).map_err(|_| "date out of range")?),
            7 => Value::Time(self.signed()?),
            8 => Value::Text(std::str::from_utf8(self.bytes()?).map_err(|_| "text is not UTF-8")?.into()),
            9 => Value::Bytes(self.bytes()?.into()),
            10 => {
                let n = self.count()?;
                let one = |r: &mut Self| if r.b.first() == Some(&10) { Err("an array in an array".to_string()) } else { r.value() };
                Value::List((0..n).map(|_| one(self)).collect::<Result<Vec<_>, _>>()?.into())
            }
            t => return Err(format!("unknown value tag {t}")),
        })
    }

    pub fn row(&mut self) -> Result<Row, String> {
        let n = self.count()?;
        (0..n).map(|_| self.value()).collect::<Result<Vec<_>, _>>().map(Into::into)
    }
}
