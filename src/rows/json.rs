//! JSON values as PostgreSQL's `jsonb` keeps them: keys in order (shorter first), the last of two
//! equal keys, numbers with all their digits, one way of writing.

use std::fmt::Write;

#[derive(Clone, Debug, PartialEq)]
pub enum Json {
    Null,
    Bool(bool),
    /// Its digits, without an exponent.
    Num(String),
    Text(String),
    List(Vec<Json>),
    Map(Vec<(String, Json)>),
}

struct P<'a> {
    s: &'a str,
    at: usize,
}

impl P<'_> {
    fn bad<T>(&self) -> Result<T, String> {
        Err("invalid input syntax for type json".into())
    }
    fn space(&mut self) {
        self.at += self.s[self.at..].len() - self.s[self.at..].trim_start_matches([' ', '\t', '\n', '\r']).len();
    }
    fn next(&self) -> Option<u8> {
        self.s.as_bytes().get(self.at).copied()
    }
    fn eat(&mut self, c: u8) -> bool {
        self.space();
        let yes = self.next() == Some(c);
        self.at += yes as usize;
        yes
    }

    fn value(&mut self, depth: usize) -> Result<Json, String> {
        if depth > 512 {
            return Err("JSON is nested too deeply".into());
        }
        self.space();
        for (word, v) in [("null", Json::Null), ("true", Json::Bool(true)), ("false", Json::Bool(false))] {
            if self.s[self.at..].starts_with(word) {
                self.at += word.len();
                return Ok(v);
            }
        }
        match self.next() {
            Some(b'"') => self.text().map(Json::Text),
            Some(b'[') => {
                self.at += 1;
                let mut v = Vec::new();
                if self.eat(b']') {
                    return Ok(Json::List(v));
                }
                loop {
                    v.push(self.value(depth + 1)?);
                    if self.eat(b']') {
                        return Ok(Json::List(v));
                    }
                    if !self.eat(b',') {
                        return self.bad();
                    }
                }
            }
            Some(b'{') => {
                self.at += 1;
                let mut v = Vec::new();
                if self.eat(b'}') {
                    return Ok(Json::Map(v));
                }
                loop {
                    self.space();
                    if self.next() != Some(b'"') {
                        return self.bad();
                    }
                    let k = self.text()?;
                    if !self.eat(b':') {
                        return self.bad();
                    }
                    v.push((k, self.value(depth + 1)?));
                    if self.eat(b'}') {
                        return Ok(map(v));
                    }
                    if !self.eat(b',') {
                        return self.bad();
                    }
                }
            }
            Some(b'-' | b'0'..=b'9') => self.number(),
            _ => self.bad(),
        }
    }

    fn digits(&mut self) -> Result<String, String> {
        let from = self.at;
        while self.next().is_some_and(|c| c.is_ascii_digit()) {
            self.at += 1;
        }
        if self.at == from { self.bad() } else { Ok(self.s[from..self.at].to_string()) }
    }

    fn number(&mut self) -> Result<Json, String> {
        let minus = self.next() == Some(b'-');
        self.at += minus as usize;
        let mut whole = self.digits()?;
        if whole.len() > 1 && whole.starts_with('0') {
            return self.bad();
        }
        let mut part = String::new();
        if self.next() == Some(b'.') {
            self.at += 1;
            part = self.digits()?;
        }
        if matches!(self.next(), Some(b'e' | b'E')) {
            self.at += 1;
            let down = self.next() == Some(b'-');
            self.at += matches!(self.next(), Some(b'-' | b'+')) as usize;
            let n: usize = self.digits()?.parse().ok().filter(|n| *n <= 1000).ok_or("a JSON number is out of range")?;
            // the point moves n places
            for _ in 0..n {
                if down {
                    part.insert(0, whole.pop().unwrap_or('0'));
                } else {
                    whole.push(if part.is_empty() { '0' } else { part.remove(0) });
                }
            }
            let w = whole.trim_start_matches('0');
            whole = if w.is_empty() { "0".into() } else { w.to_string() };
        }
        let zero = whole.bytes().chain(part.bytes()).all(|c| c == b'0');
        Ok(Json::Num(format!("{}{whole}{}{part}", if minus && !zero { "-" } else { "" }, if part.is_empty() { "" } else { "." })))
    }

    fn text(&mut self) -> Result<String, String> {
        self.at += 1;
        let mut out = String::new();
        loop {
            let rest = &self.s[self.at..];
            let n = rest.find(|c: char| c == '"' || c == '\\' || c < ' ').ok_or("invalid input syntax for type json")?;
            out.push_str(&rest[..n]);
            self.at += n + 1;
            match rest.as_bytes()[n] {
                b'"' => return Ok(out),
                b'\\' => {
                    let c = self.next();
                    self.at += 1;
                    out.push(match c {
                        Some(c @ (b'"' | b'\\' | b'/')) => c as char,
                        Some(b'b') => '\u{8}',
                        Some(b'f') => '\u{c}',
                        Some(b'n') => '\n',
                        Some(b'r') => '\r',
                        Some(b't') => '\t',
                        Some(b'u') => {
                            let mut code = self.hex()?;
                            if (0xd800..0xdc00).contains(&code) && self.s[self.at..].starts_with("\\u") {
                                self.at += 2;
                                let low = self.hex()?;
                                if !(0xdc00..0xe000).contains(&low) {
                                    return self.bad();
                                }
                                code = 0x10000 + ((code - 0xd800) << 10) + (low - 0xdc00);
                            }
                            char::from_u32(code).filter(|c| *c != '\0').ok_or("unsupported Unicode escape sequence")?
                        }
                        _ => return self.bad(),
                    });
                }
                _ => return self.bad(),
            }
        }
    }

    fn hex(&mut self) -> Result<u32, String> {
        let h = self.s.get(self.at..self.at + 4).filter(|h| h.bytes().all(|b| b.is_ascii_hexdigit())).ok_or("invalid input syntax for type json")?;
        self.at += 4;
        u32::from_str_radix(h, 16).map_err(|e| e.to_string())
    }
}

/// A map from its parts: the last of equal keys, keys in `jsonb`'s order.
pub fn map(parts: Vec<(String, Json)>) -> Json {
    let mut v: Vec<(String, Json)> = Vec::with_capacity(parts.len());
    let mut at = std::collections::HashMap::new();
    for (k, x) in parts {
        match at.get(&k) {
            Some(&i) => v[i] = (k, x),
            None => {
                at.insert(k.clone(), v.len());
                v.push((k, x));
            }
        }
    }
    v.sort_by(|a, b| (a.0.len(), &a.0).cmp(&(b.0.len(), &b.0)));
    Json::Map(v)
}

pub fn parse(s: &str) -> Result<Json, String> {
    let mut p = P { s, at: 0 };
    let v = p.value(0)?;
    p.space();
    if p.at == s.len() { Ok(v) } else { p.bad() }
}

pub fn quote(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if c < ' ' => write!(out, "\\u{:04x}", c as u32).unwrap(),
            c => out.push(c),
        }
    }
    out.push('"');
}

impl std::fmt::Display for Json {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let text = |s: &str| {
            let mut o = String::new();
            quote(s, &mut o);
            o
        };
        match self {
            Json::Null => f.write_str("null"),
            Json::Bool(b) => write!(f, "{b}"),
            Json::Num(n) => f.write_str(n),
            Json::Text(s) => f.write_str(&text(s)),
            Json::List(v) => {
                f.write_str("[")?;
                for (i, x) in v.iter().enumerate() {
                    write!(f, "{}{x}", if i > 0 { ", " } else { "" })?;
                }
                f.write_str("]")
            }
            Json::Map(v) => {
                f.write_str("{")?;
                for (i, (k, x)) in v.iter().enumerate() {
                    write!(f, "{}{}: {x}", if i > 0 { ", " } else { "" }, text(k))?;
                }
                f.write_str("}")
            }
        }
    }
}

fn same_number(a: &str, b: &str) -> bool {
    let plain = |s: &str| if s.contains('.') { s.trim_end_matches('0').trim_end_matches('.').to_string() } else { s.to_string() };
    a == b || plain(a) == plain(b)
}

impl Json {
    /// `->` with a key, or a place in a list (from the end if negative).
    pub fn get(&self, key: &str) -> Option<&Json> {
        match self {
            Json::Map(m) => m.iter().find(|x| x.0 == key).map(|x| &x.1),
            Json::List(v) => key.parse().ok().and_then(|i| Self::place(v, i)).map(|i| &v[i]),
            _ => None,
        }
    }

    fn place(v: &[Json], i: i64) -> Option<usize> {
        let i = if i < 0 { i + v.len() as i64 } else { i };
        usize::try_from(i).ok().filter(|i| *i < v.len())
    }

    /// As `->>` gives it: text without quotes, JSON's null as NULL.
    pub fn plain(&self) -> Option<String> {
        match self {
            Json::Null => None,
            Json::Text(s) => Some(s.clone()),
            x => Some(x.to_string()),
        }
    }

    /// `@>`.
    pub fn contains(&self, o: &Json) -> bool {
        match (self, o) {
            (Json::Map(a), Json::Map(b)) => b.iter().all(|(k, y)| a.iter().any(|(j, x)| j == k && x.contains(y))),
            (Json::List(a), Json::List(b)) => b.iter().all(|y| a.iter().any(|x| matches!((x, y), (Json::List(_), Json::List(_)) | (Json::Map(_), Json::Map(_))) && x.contains(y) || x.same(y))),
            (Json::List(a), y) if !matches!(y, Json::Map(_)) => a.iter().any(|x| x.same(y)),
            (a, b) => a.same(b),
        }
    }

    fn same(&self, o: &Json) -> bool {
        match (self, o) {
            (Json::Num(a), Json::Num(b)) => same_number(a, b),
            (Json::List(a), Json::List(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.same(b)),
            (Json::Map(a), Json::Map(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.0 == b.0 && a.1.same(&b.1)),
            _ => self == o,
        }
    }

    /// `jsonb_set`.
    pub fn set(self, path: &[String], new: &Json, create: bool) -> Json {
        let Some((k, rest)) = path.split_first() else { return new.clone() };
        match self {
            Json::Map(mut m) => {
                match m.iter().position(|x| x.0 == *k) {
                    Some(i) => {
                        let x = std::mem::replace(&mut m[i].1, Json::Null);
                        m[i].1 = x.set(rest, new, create);
                    }
                    None if rest.is_empty() && create => m.push((k.clone(), new.clone())),
                    None => {}
                }
                map(m)
            }
            Json::List(mut v) => {
                let Ok(i) = k.parse::<i64>() else { return Json::List(v) };
                match Self::place(&v, i) {
                    Some(i) => {
                        let x = std::mem::replace(&mut v[i], Json::Null);
                        v[i] = x.set(rest, new, create);
                    }
                    None if rest.is_empty() && create => if i < 0 { v.insert(0, new.clone()) } else { v.push(new.clone()) },
                    None => {}
                }
                Json::List(v)
            }
            x => x,
        }
    }

    /// `||`.
    pub fn join(self, o: Json) -> Json {
        match (self, o) {
            (Json::Map(mut a), Json::Map(b)) => {
                a.extend(b);
                map(a)
            }
            (a, b) => {
                let list = |x| if let Json::List(v) = x { v } else { vec![x] };
                let mut a = list(a);
                a.extend(list(b));
                Json::List(a)
            }
        }
    }

    /// `-` with a key, or a place in a list.
    pub fn without(self, key: &str) -> Json {
        match self {
            Json::Map(mut m) => {
                m.retain(|x| x.0 != key);
                Json::Map(m)
            }
            Json::List(mut v) => {
                match key.parse().ok().and_then(|i| Self::place(&v, i)) {
                    Some(i) => drop(v.remove(i)),
                    None => v.retain(|x| *x != Json::Text(key.into())),
                }
                Json::List(v)
            }
            x => x,
        }
    }
}

/// `{a,b}`, PostgreSQL's way to write a path.
pub fn path(s: &str) -> Option<Vec<String>> {
    let s = s.trim().strip_prefix('{')?.strip_suffix('}')?;
    Some(if s.is_empty() { vec![] } else { s.split(',').map(|x| x.trim().trim_matches('"').to_string()).collect() })
}

/// A UUID as it is stored: small letters, with dashes.
pub fn uuid(s: &str) -> Result<String, String> {
    let t = s.trim();
    let hex: String = t.strip_prefix('{').and_then(|x| x.strip_suffix('}')).unwrap_or(t).chars().filter(|c| *c != '-').map(|c| c.to_ascii_lowercase()).collect();
    if hex.len() != 32 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("invalid input syntax for type uuid: \"{s}\""));
    }
    Ok(format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_as_postgres_writes_it() {
        for (given, want) in [
            (r#"{"bb":1,"a":2,"bb":3}"#, r#"{"a": 2, "bb": 3}"#),
            (r#" [1, 2.50 ,1e2,1.5e-3, -0, null,true] "#, "[1, 2.50, 100, 0.0015, 0, null, true]"),
            (r#""é\u00e9\n\ud83d\ude00""#, "\"éé\\n😀\""),
            ("{}", "{}"),
            ("12345678901234567890.123", "12345678901234567890.123"),
        ] {
            assert_eq!(parse(given).unwrap().to_string(), want);
        }
        for bad in ["", "{", "[1,]", "{a:1}", "01", "1 2", "'x'", r#""\u0000""#, "nul"] {
            assert!(parse(bad).is_err(), "{bad}");
        }
        assert!(parse(&"[".repeat(100_000)).is_err());
        let has = |a: &str, b: &str| parse(a).unwrap().contains(&parse(b).unwrap());
        assert!(has(r#"{"a":1,"b":{"c":[1,2,{"d":3}]}}"#, r#"{"b":{"c":[{"d":3.0}, 2]}}"#) && has("[1,2]", "2") && !has("[1,2]", "[3]") && !has(r#"{"a":1}"#, r#"{"a":2}"#));
        assert_eq!(uuid("{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}").unwrap(), "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
        assert!(uuid("a0eebc99").is_err());
    }
}
