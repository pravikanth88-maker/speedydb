//! Users, roles, SCRAM-SHA-256 verifiers, and table privileges for application and column tables.
//!
//! Passwords are never stored or logged. Only the random salt, iteration count (>= 4,096),
//! StoredKey and ServerKey are persisted inside the row store's WAL and checkpoint.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use ring::{digest, hmac, pbkdf2};

use super::value::{put_bytes, put_u64, Reader};

pub const MIN_ITERATIONS: u32 = 4096;
pub const PUBLIC_ROLE: &str = "public";

/// Table privilege bitmask.
pub const PRIV_SELECT: u8 = 1 << 0;
pub const PRIV_INSERT: u8 = 1 << 1;
pub const PRIV_UPDATE: u8 = 1 << 2;
pub const PRIV_DELETE: u8 = 1 << 3;
/// To make tables (on the schema, `SCHEMA_PUBLIC`).
pub const PRIV_CREATE: u8 = 1 << 4;
/// To point foreign keys at the table.
pub const PRIV_REFERENCES: u8 = 1 << 5;
pub const PRIV_TRUNCATE: u8 = 1 << 6;
pub const PRIV_ALL: u8 = PRIV_SELECT | PRIV_INSERT | PRIV_UPDATE | PRIV_DELETE | PRIV_REFERENCES | PRIV_TRUNCATE;
/// Where rights on the schema are kept among those on tables (no table can have this name).
pub const SCHEMA_PUBLIC: &str = " schema public";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct User {
    pub name: String,
    pub login: bool,
    pub superuser: bool,
    pub has_password: bool,
    pub salt: Vec<u8>,
    pub iterations: u32,
    pub stored_key: [u8; 32],
    pub server_key: [u8; 32],
    pub member_of: BTreeSet<String>,
}

impl User {
    pub fn new(name: String, login: bool, superuser: bool) -> Self {
        Self {
            name,
            login,
            superuser,
            has_password: false,
            salt: Vec::new(),
            iterations: MIN_ITERATIONS,
            stored_key: [0u8; 32],
            server_key: [0u8; 32],
            member_of: BTreeSet::new(),
        }
    }

    pub fn set_password(&mut self, password: &str) -> Result<(), String> {
        let mut salt = [0u8; 16];
        getrandom::fill(&mut salt).map_err(|e| format!("random salt: {e}"))?;
        let (stored, server) = scram_keys(password, &salt, MIN_ITERATIONS);
        self.salt = salt.to_vec();
        self.iterations = MIN_ITERATIONS;
        self.stored_key = stored;
        self.server_key = server;
        self.has_password = true;
        Ok(())
    }

    pub fn put(&self, w: &mut Vec<u8>) {
        put_bytes(w, self.name.as_bytes());
        let flags = (self.login as u8) | ((self.superuser as u8) << 1) | ((self.has_password as u8) << 2);
        w.push(flags);
        put_u64(w, self.iterations as u64);
        put_bytes(w, &self.salt);
        if self.has_password {
            w.extend_from_slice(&self.stored_key);
            w.extend_from_slice(&self.server_key);
        }
        put_u64(w, self.member_of.len() as u64);
        for m in &self.member_of {
            put_bytes(w, m.as_bytes());
        }
    }

    pub fn get(r: &mut Reader) -> Result<Self, String> {
        let name = r.text()?;
        let flags = r.u8()?;
        let iterations = r.u64()? as u32;
        let salt = r.bytes()?.to_vec();
        let (mut stored_key, mut server_key) = ([0u8; 32], [0u8; 32]);
        let has_password = flags & 4 != 0;
        if has_password {
            if r.b.len() < 64 {
                return Err("truncated SCRAM keys".into());
            }
            stored_key.copy_from_slice(&r.b[..32]);
            server_key.copy_from_slice(&r.b[32..64]);
            r.b = &r.b[64..];
        }
        let mut member_of = BTreeSet::new();
        for _ in 0..r.count()? {
            member_of.insert(r.text()?);
        }
        Ok(Self {
            name,
            login: flags & 1 != 0,
            superuser: flags & 2 != 0,
            has_password,
            salt,
            iterations: iterations.max(1),
            stored_key,
            server_key,
            member_of,
        })
    }
}

/// Durable changes to users, roles, ownership and grants.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthOp {
    CreateUser(User),
    SetPassword { name: String, salt: Vec<u8>, iterations: u32, stored_key: [u8; 32], server_key: [u8; 32] },
    SetFlags { name: String, login: Option<bool>, superuser: Option<bool> },
    DropUser(String),
    GrantRole { role: String, member: String },
    RevokeRole { role: String, member: String },
    SetOwner { table: String, owner: String },
    GrantTable { table: String, role: String, privs: u8 },
    RevokeTable { table: String, role: String, privs: u8 },
    DropTableAcl(String),
}

impl AuthOp {
    pub fn put(&self, w: &mut Vec<u8>) {
        match self {
            AuthOp::CreateUser(u) => {
                w.push(1);
                u.put(w);
            }
            AuthOp::SetPassword { name, salt, iterations, stored_key, server_key } => {
                w.push(2);
                put_bytes(w, name.as_bytes());
                put_u64(w, *iterations as u64);
                put_bytes(w, salt);
                w.extend_from_slice(stored_key);
                w.extend_from_slice(server_key);
            }
            AuthOp::SetFlags { name, login, superuser } => {
                w.push(3);
                put_bytes(w, name.as_bytes());
                let f = login.map_or(0, |b| if b { 1 } else { 2 }) | (superuser.map_or(0, |b| if b { 1 } else { 2 }) << 2);
                w.push(f);
            }
            AuthOp::DropUser(name) => {
                w.push(4);
                put_bytes(w, name.as_bytes());
            }
            AuthOp::GrantRole { role, member } => {
                w.push(5);
                put_bytes(w, role.as_bytes());
                put_bytes(w, member.as_bytes());
            }
            AuthOp::RevokeRole { role, member } => {
                w.push(6);
                put_bytes(w, role.as_bytes());
                put_bytes(w, member.as_bytes());
            }
            AuthOp::SetOwner { table, owner } => {
                w.push(7);
                put_bytes(w, table.as_bytes());
                put_bytes(w, owner.as_bytes());
            }
            AuthOp::GrantTable { table, role, privs } => {
                w.push(8);
                put_bytes(w, table.as_bytes());
                put_bytes(w, role.as_bytes());
                w.push(*privs);
            }
            AuthOp::RevokeTable { table, role, privs } => {
                w.push(9);
                put_bytes(w, table.as_bytes());
                put_bytes(w, role.as_bytes());
                w.push(*privs);
            }
            AuthOp::DropTableAcl(table) => {
                w.push(10);
                put_bytes(w, table.as_bytes());
            }
        }
    }

    pub fn get(r: &mut Reader) -> Result<Self, String> {
        match r.u8()? {
            1 => Ok(AuthOp::CreateUser(User::get(r)?)),
            2 => {
                let name = r.text()?;
                let iterations = r.u64()? as u32;
                let salt = r.bytes()?.to_vec();
                if r.b.len() < 64 {
                    return Err("truncated SetPassword keys".into());
                }
                let mut stored_key = [0u8; 32];
                let mut server_key = [0u8; 32];
                stored_key.copy_from_slice(&r.b[..32]);
                server_key.copy_from_slice(&r.b[32..64]);
                r.b = &r.b[64..];
                Ok(AuthOp::SetPassword { name, salt, iterations, stored_key, server_key })
            }
            3 => {
                let name = r.text()?;
                let f = r.u8()?;
                let opt = |v: u8| match v {
                    1 => Some(true),
                    2 => Some(false),
                    _ => None,
                };
                Ok(AuthOp::SetFlags { name, login: opt(f & 3), superuser: opt((f >> 2) & 3) })
            }
            4 => Ok(AuthOp::DropUser(r.text()?)),
            5 => Ok(AuthOp::GrantRole { role: r.text()?, member: r.text()? }),
            6 => Ok(AuthOp::RevokeRole { role: r.text()?, member: r.text()? }),
            7 => Ok(AuthOp::SetOwner { table: r.text()?, owner: r.text()? }),
            8 => Ok(AuthOp::GrantTable { table: r.text()?, role: r.text()?, privs: r.u8()? }),
            9 => Ok(AuthOp::RevokeTable { table: r.text()?, role: r.text()?, privs: r.u8()? }),
            10 => Ok(AuthOp::DropTableAcl(r.text()?)),
            k => Err(format!("unknown auth op {k}")),
        }
    }
}

/// In-memory access control state, kept in sync with the row store's WAL and checkpoint.
#[derive(Clone, Debug, Default)]
pub struct Acl {
    pub users: BTreeMap<String, User>,
    pub owners: BTreeMap<String, String>,
    /// table_name -> role_name (lowercase, or "public") -> privilege bitmask
    pub grants: BTreeMap<String, BTreeMap<String, u8>>,
}

impl Acl {
    /// Whether anyone has rights on this table by name.
    pub fn knows(&self, table: &str) -> bool {
        self.grants.contains_key(table) || self.owners.contains_key(table)
    }

    pub fn apply(&mut self, op: &AuthOp) {
        match op {
            AuthOp::CreateUser(u) => {
                self.users.insert(u.name.to_ascii_lowercase(), u.clone());
            }
            AuthOp::SetPassword { name, salt, iterations, stored_key, server_key } => {
                if let Some(u) = self.users.get_mut(&name.to_ascii_lowercase()) {
                    u.salt = salt.clone();
                    u.iterations = *iterations;
                    u.stored_key = *stored_key;
                    u.server_key = *server_key;
                    u.has_password = true;
                }
            }
            AuthOp::SetFlags { name, login, superuser } => {
                if let Some(u) = self.users.get_mut(&name.to_ascii_lowercase()) {
                    if let Some(l) = login {
                        u.login = *l;
                    }
                    if let Some(s) = superuser {
                        u.superuser = *s;
                    }
                }
            }
            AuthOp::DropUser(name) => {
                let n = name.to_ascii_lowercase();
                self.users.remove(&n);
                for u in self.users.values_mut() {
                    u.member_of.remove(&n);
                }
                for m in self.grants.values_mut() {
                    m.remove(&n);
                }
            }
            AuthOp::GrantRole { role, member } => {
                if let Some(u) = self.users.get_mut(&member.to_ascii_lowercase()) {
                    u.member_of.insert(role.to_ascii_lowercase());
                }
            }
            AuthOp::RevokeRole { role, member } => {
                if let Some(u) = self.users.get_mut(&member.to_ascii_lowercase()) {
                    u.member_of.remove(&role.to_ascii_lowercase());
                }
            }
            AuthOp::SetOwner { table, owner } => {
                self.owners.insert(table.clone(), owner.to_ascii_lowercase());
            }
            AuthOp::GrantTable { table, role, privs } => {
                let entry = self.grants.entry(table.clone()).or_default();
                let cur = entry.entry(role.to_ascii_lowercase()).or_insert(0);
                *cur |= *privs;
            }
            AuthOp::RevokeTable { table, role, privs } => {
                let t = table;
                if let Some(entry) = self.grants.get_mut(t) {
                    let r = role.to_ascii_lowercase();
                    if let Some(cur) = entry.get_mut(&r) {
                        *cur &= !*privs;
                        if *cur == 0 {
                            entry.remove(&r);
                        }
                    }
                    if entry.is_empty() {
                        self.grants.remove(t);
                    }
                }
            }
            AuthOp::DropTableAcl(table) => {
                self.owners.remove(table);
                self.grants.remove(table);
            }
        }
    }

    pub fn user(&self, name: &str) -> Option<&User> {
        self.users.get(&name.to_ascii_lowercase())
    }

    pub fn is_superuser(&self, name: &str) -> bool {
        self.user(name).is_some_and(|u| u.superuser)
    }

    /// All role names effective for `user` (itself, transitive memberships, and `public`).
    pub fn effective_roles(&self, user: &str) -> BTreeSet<String> {
        let mut seen = BTreeSet::new();
        let mut stack = vec![user.to_ascii_lowercase()];
        while let Some(r) = stack.pop() {
            if seen.insert(r.clone())
                && let Some(u) = self.users.get(&r)
            {
                for m in &u.member_of {
                    if !seen.contains(m) {
                        stack.push(m.clone());
                    }
                }
            }
        }
        seen.insert(PUBLIC_ROLE.to_string());
        seen
    }

    /// Whether `user` holds all bits in `needed` on `table`.
    pub fn has_priv(&self, user: &str, table: &str, needed: u8) -> bool {
        let u_low = user.to_ascii_lowercase();
        if self.users.get(&u_low).is_some_and(|u| u.superuser) {
            return true;
        }
        let roles = self.effective_roles(&u_low);
        if self.owners.get(table).is_some_and(|o| roles.contains(o)) {
            return true;
        }
        let Some(entry) = self.grants.get(table) else {
            return false;
        };
        let mut have = 0u8;
        for r in &roles {
            if let Some(p) = entry.get(r) {
                have |= *p;
            }
        }
        (have & needed) == needed
    }

    /// Whether `user` may change or drop the table: its owner, a member of the role that owns it,
    /// or a superuser.
    pub fn owns(&self, user: &str, table: &str) -> bool {
        self.is_superuser(user) || self.owners.get(table).is_some_and(|o| self.effective_roles(user).contains(o))
    }

    /// Whether `user` has any right on the table.
    pub fn sees(&self, user: &str, table: &str) -> bool {
        self.owns(user, table) || self.grants.get(table).is_some_and(|m| self.effective_roles(user).iter().any(|r| m.contains_key(r)))
    }

    pub fn put(&self, w: &mut Vec<u8>) {
        put_u64(w, self.users.len() as u64);
        for u in self.users.values() {
            u.put(w);
        }
        put_u64(w, self.owners.len() as u64);
        for (t, o) in &self.owners {
            put_bytes(w, t.as_bytes());
            put_bytes(w, o.as_bytes());
        }
        put_u64(w, self.grants.len() as u64);
        for (t, m) in &self.grants {
            put_bytes(w, t.as_bytes());
            put_u64(w, m.len() as u64);
            for (r, p) in m {
                put_bytes(w, r.as_bytes());
                w.push(*p);
            }
        }
    }

    pub fn get(r: &mut Reader) -> Result<Self, String> {
        let mut users = BTreeMap::new();
        for _ in 0..r.count()? {
            let u = User::get(r)?;
            users.insert(u.name.to_ascii_lowercase(), u);
        }
        let mut owners = BTreeMap::new();
        for _ in 0..r.count()? {
            owners.insert(r.text()?, r.text()?);
        }
        let mut grants = BTreeMap::new();
        for _ in 0..r.count()? {
            let t = r.text()?;
            let mut m = BTreeMap::new();
            for _ in 0..r.count()? {
                m.insert(r.text()?, r.u8()?);
            }
            grants.insert(t, m);
        }
        Ok(Self { users, owners, grants })
    }
}

/// Computes SCRAM-SHA-256 `(StoredKey, ServerKey)` from password, salt and iteration count.
pub fn scram_keys(password: &str, salt: &[u8], iterations: u32) -> ([u8; 32], [u8; 32]) {
    let mut salted = [0u8; 32];
    let it = NonZeroU32::new(iterations.max(1)).unwrap();
    pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, it, salt, password.as_bytes(), &mut salted);

    let client_key = hmac_sha256(&salted, b"Client Key");
    let server_key = hmac_sha256(&salted, b"Server Key");
    let stored_digest = digest::digest(&digest::SHA256, &client_key);
    let mut stored_key = [0u8; 32];
    stored_key.copy_from_slice(stored_digest.as_ref());
    (stored_key, server_key)
}

pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let k = hmac::Key::new(hmac::HMAC_SHA256, key);
    let tag = hmac::sign(&k, msg);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

pub fn sha256(data: &[u8]) -> [u8; 32] {
    let d = digest::digest(&digest::SHA256, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

/// Constant-time equality for 32-byte digests.
pub fn ct_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Verifies a client's SCRAM-SHA-256 proof and returns the base64 ServerSignature if valid.
pub fn scram_verify(
    stored_key: &[u8; 32],
    server_key: &[u8; 32],
    auth_message: &str,
    client_proof: &[u8],
) -> Option<[u8; 32]> {
    if client_proof.len() != 32 {
        return None;
    }
    let client_sig = hmac_sha256(stored_key, auth_message.as_bytes());
    let mut client_key = [0u8; 32];
    for i in 0..32 {
        client_key[i] = client_proof[i] ^ client_sig[i];
    }
    let computed_stored = sha256(&client_key);
    if !ct_eq_32(&computed_stored, stored_key) {
        return None;
    }
    Some(hmac_sha256(server_key, auth_message.as_bytes()))
}

/// Generates a random base64 server nonce suffix.
pub fn scram_nonce() -> String {
    let mut b = [0u8; 18];
    getrandom::fill(&mut b).expect("OS random number generator unavailable");
    b64_encode(&b)
}

pub fn b64_encode(input: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(T[((n >> 18) & 63) as usize] as char);
        out.push(T[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 { T[((n >> 6) & 63) as usize] as char } else { '=' });
        out.push(if chunk.len() > 2 { T[(n & 63) as usize] as char } else { '=' });
    }
    out
}

pub fn b64_decode(input: &str) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0u32;
    for b in input.bytes() {
        if b == b'=' {
            break;
        }
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b' ' | b'\t' | b'\r' | b'\n' => continue,
            _ => return Err("invalid base64 character".into()),
        };
        buf = (buf << 6) | val as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
            buf &= (1 << bits) - 1;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scram_sha256_rfc7677_test_vector() {
        // RFC 7677 Section 3: SCRAM-SHA-256 test vector
        let salt = b64_decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let (stored_key, server_key) = scram_keys("pencil", &salt, 4096);
        let auth_msg = "n=user,r=rOprNGfwEbeRWgbNEkqO,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
        let proof = b64_decode("dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=").unwrap();
        let sig = scram_verify(&stored_key, &server_key, auth_msg, &proof).expect("RFC 7677 proof must verify");
        assert_eq!(b64_encode(&sig), "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");

        // Tampered proof must fail.
        let mut bad_proof = proof.clone();
        bad_proof[0] ^= 0xff;
        assert!(scram_verify(&stored_key, &server_key, auth_msg, &bad_proof).is_none());
    }

    #[test]
    fn acl_grants_roles_ownership_and_public() {
        let mut acl = Acl::default();
        acl.apply(&AuthOp::CreateUser(User::new("alice".into(), true, false)));
        acl.apply(&AuthOp::CreateUser(User::new("bob".into(), true, false)));
        acl.apply(&AuthOp::CreateUser(User::new("analysts".into(), false, false)));
        acl.apply(&AuthOp::CreateUser(User::new("root".into(), true, true)));

        acl.apply(&AuthOp::SetOwner { table: "orders".into(), owner: "alice".into() });
        acl.apply(&AuthOp::GrantRole { role: "analysts".into(), member: "bob".into() });
        acl.apply(&AuthOp::GrantTable { table: "orders".into(), role: "analysts".into(), privs: PRIV_SELECT });

        assert!(acl.has_priv("alice", "orders", PRIV_ALL));
        assert!(acl.has_priv("root", "orders", PRIV_ALL));
        assert!(acl.has_priv("bob", "orders", PRIV_SELECT));
        assert!(!acl.has_priv("bob", "orders", PRIV_INSERT));
        assert!(!acl.has_priv("bob", "secret", PRIV_SELECT));

        // PUBLIC grant
        acl.apply(&AuthOp::GrantTable { table: "secret".into(), role: "public".into(), privs: PRIV_SELECT });
        assert!(acl.has_priv("bob", "secret", PRIV_SELECT));

        // Revoke role membership removes inherited privilege
        acl.apply(&AuthOp::RevokeRole { role: "analysts".into(), member: "bob".into() });
        assert!(!acl.has_priv("bob", "orders", PRIV_SELECT));
    }

    #[test]
    fn acl_roundtrip_serialization() {
        let mut acl = Acl::default();
        let mut u = User::new("carol".into(), true, false);
        u.set_password("hunter2").unwrap();
        acl.apply(&AuthOp::CreateUser(u));
        acl.apply(&AuthOp::SetOwner { table: "t1".into(), owner: "carol".into() });
        acl.apply(&AuthOp::GrantTable { table: "t1".into(), role: "public".into(), privs: PRIV_SELECT | PRIV_INSERT });

        let mut buf = Vec::new();
        acl.put(&mut buf);
        let mut r = Reader { b: &buf };
        let got = Acl::get(&mut r).unwrap();
        assert!(r.b.is_empty());
        assert_eq!(got.users.len(), 1);
        assert!(got.user("carol").unwrap().has_password);
        assert!(got.has_priv("anyone", "t1", PRIV_SELECT | PRIV_INSERT));
        assert!(!got.has_priv("anyone", "t1", PRIV_DELETE));
    }
}
