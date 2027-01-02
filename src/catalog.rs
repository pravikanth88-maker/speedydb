// SpeedyDB — RBAC catalog and server authentication.
//
// Roles: Reader < Writer < Admin. Clients authenticate with a bearer token (HTTP
// `Authorization: Bearer <token>`, or the password for pgwire); the server maps the
// token to a role. A role is never taken from anything the client merely asserts.

use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Role {
    Reader = 1,
    Writer = 2,
    Admin = 3,
}

impl Role {
    pub fn check(&self, required: Role) -> Result<(), String> {
        if *self >= required {
            Ok(())
        } else {
            Err(format!("permission denied: role {:?} requires {:?}", self, required))
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Role::Reader => "reader",
            Role::Writer => "writer",
            Role::Admin => "admin",
        }
    }

    pub fn parse(s: &str) -> Option<Role> {
        match s.to_ascii_lowercase().as_str() {
            "reader" => Some(Role::Reader),
            "writer" => Some(Role::Writer),
            "admin" => Some(Role::Admin),
            _ => None,
        }
    }
}

pub const MIN_TOKEN_LEN: usize = 32;

/// Compare two byte strings in time that depends only on their lengths.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

/// 128-bit random token as 32 hex chars, from the OS random generator (getrandom:
/// `getrandom(2)` / `/dev/urandom` on Linux, `ProcessPrng`/`BCryptGenRandom` on Windows).
/// Panics if the OS generator is unavailable rather than issue a guessable token.
pub fn random_token() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("OS random number generator unavailable");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Clone, Debug, Default)]
pub struct AuthConfig {
    tokens: Vec<(String, Role)>,
    /// User name of each token (same order as `tokens`; the role name when the file gives none).
    users: Vec<String>,
    /// Browser origins allowed to call the HTTP API (exact match, e.g. `http://localhost:5173`).
    pub allowed_origins: Vec<String>,
    /// Accepted `Host` header values. Empty = accept any (only with `--allow-remote`).
    pub allowed_hosts: Vec<String>,
}

impl AuthConfig {
    pub fn with_tokens(tokens: Vec<(String, Role)>) -> Result<Self, String> {
        for (t, _) in &tokens {
            if t.len() < MIN_TOKEN_LEN {
                return Err(format!("token too short: need at least {MIN_TOKEN_LEN} characters"));
            }
        }
        let users = tokens.iter().map(|(_, r)| r.name().to_string()).collect();
        Ok(Self { tokens, users, ..Default::default() })
    }

    /// Role and user name for a presented token (constant time over all tokens).
    pub fn identify(&self, presented: &str) -> Option<(Role, &str)> {
        let mut found = None;
        for (i, (t, r)) in self.tokens.iter().enumerate() {
            if ct_eq(t.as_bytes(), presented.as_bytes()) {
                found = Some((*r, self.users[i].as_str()));
            }
        }
        found
    }

    /// Role for a client that proves it knows a token without sending it: `proves` is asked about
    /// every token.
    pub fn role_proved<T>(&self, proves: impl Fn(&str) -> Option<T>) -> Option<(Role, T)> {
        let mut found = None;
        for (t, r) in &self.tokens {
            if let Some(x) = proves(t) {
                found = Some((*r, x));
            }
        }
        found
    }

    /// A salt for a name: always the same for it, and of no use to tell whether there is a user
    /// of that name.
    pub fn salt_for(&self, name: &str) -> Vec<u8> {
        let all: Vec<&str> = self.tokens.iter().map(|t| t.0.as_str()).collect();
        crate::rows::auth::hmac_sha256(all.join("\n").as_bytes(), name.as_bytes())[..16].to_vec()
    }

    /// The first token with `role`.
    pub fn token_of(&self, role: Role) -> Option<&str> {
        self.tokens.iter().find(|t| t.1 == role).map(|t| t.0.as_str())
    }

    /// Role for a presented token. Every stored token is compared, so timing does not
    /// reveal which one (if any) matched.
    pub fn role_for_token(&self, presented: &str) -> Option<Role> {
        let mut found = None;
        for (t, r) in &self.tokens {
            if ct_eq(t.as_bytes(), presented.as_bytes()) {
                found = Some(*r);
            }
        }
        found
    }

    pub fn origin_allowed(&self, origin: &str) -> bool {
        self.allowed_origins.iter().any(|o| o == origin)
    }

    pub fn host_allowed(&self, host: Option<&str>) -> bool {
        if self.allowed_hosts.is_empty() {
            return true;
        }
        match host {
            Some(h) => self.allowed_hosts.iter().any(|a| a.eq_ignore_ascii_case(h)),
            None => false,
        }
    }

    /// Hosts a browser sends when talking to a loopback listener on `port`.
    pub fn loopback_hosts(port: u16) -> Vec<String> {
        vec![format!("127.0.0.1:{port}"), format!("localhost:{port}"), format!("[::1]:{port}")]
    }

    /// Load `<role> <token> [user]` lines, or create the file with one fresh token per role.
    /// Give each person their own line (and user name) so tokens can be revoked one by one and
    /// per-user limits apply.
    /// Returns the config and whether the file was newly created.
    pub fn load_or_create_token_file(path: &Path) -> Result<(Self, bool), String> {
        if path.exists() {
            let text = std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
            let mut tokens = Vec::new();
            let mut users = Vec::new();
            for (n, line) in text.lines().enumerate() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                let (r, t) = line
                    .split_once(char::is_whitespace)
                    .ok_or_else(|| format!("{}:{}: expected `<role> <token>`", path.display(), n + 1))?;
                let role = Role::parse(r.trim()).ok_or_else(|| format!("{}:{}: unknown role {r}", path.display(), n + 1))?;
                let mut rest = t.split_whitespace();
                let tok = rest.next().unwrap_or_default().to_string();
                users.push(rest.next().map_or_else(|| role.name().to_string(), str::to_string));
                tokens.push((tok, role));
            }
            if tokens.is_empty() {
                return Err(format!("{} contains no tokens", path.display()));
            }
            let mut cfg = Self::with_tokens(tokens)?;
            cfg.users = users;
            return Ok((cfg, false));
        }
        let tokens: Vec<(String, Role)> =
            [Role::Admin, Role::Writer, Role::Reader].iter().map(|r| (random_token(), *r)).collect();
        let mut body = String::from("# SpeedyDB server tokens: <role> <token> [user]. Keep this file private.\n");
        for (t, r) in &tokens {
            body.push_str(&format!("{} {}\n", r.name(), t));
        }
        write_private(path, body.as_bytes())?;
        Ok((Self::with_tokens(tokens)?, true))
    }
}

/// Adds a token for `user` with `role` to the token file (created if missing); returns it.
/// The server reads the file at start: restart it to use the new token.
pub fn add_token(path: &Path, role: Role, user: &str) -> Result<String, String> {
    if user.is_empty() || !user.chars().all(|c| c.is_ascii_alphanumeric() || "._-@".contains(c)) {
        return Err("user names are letters, digits and . _ - @".into());
    }
    let tok = random_token();
    let line = format!("{} {} {}\n", role.name(), tok, user);
    if path.exists() {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().append(true).open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
        f.write_all(line.as_bytes()).map_err(|e| e.to_string())?;
        f.sync_all().map_err(|e| e.to_string())?;
    } else {
        write_private(path, format!("# SpeedyDB server tokens: <role> <token> [user]. Keep this file private.\n{line}").as_bytes())?;
    }
    Ok(tok)
}

/// Removes every token of `user` from the token file; returns how many.
pub fn revoke_user(path: &Path, user: &str) -> Result<usize, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let mut n = 0;
    let kept: Vec<&str> = text
        .lines()
        .filter(|l| {
            let w: Vec<&str> = l.split_whitespace().collect();
            let hit = !l.trim_start().starts_with('#') && w.len() >= 3 && w[2] == user;
            n += hit as usize;
            !hit
        })
        .collect();
    let tmp = path.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    write_private(&tmp, (kept.join("\n") + "\n").as_bytes())?;
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())?;
    Ok(n)
}

pub(crate) fn write_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts.open(path).map_err(|e| format!("create {}: {e}", path.display()))?;
    f.write_all(bytes).map_err(|e| e.to_string())?;
    f.sync_all().map_err(|e| e.to_string())?;
    crate::format::fsync_parent(path).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_map_to_roles_and_unknown_tokens_get_nothing() {
        let a = random_token();
        let r = random_token();
        assert_eq!(a.len(), 32);
        assert_ne!(a, r);
        let cfg = AuthConfig::with_tokens(vec![(a.clone(), Role::Admin), (r.clone(), Role::Reader)]).unwrap();
        assert_eq!(cfg.role_for_token(&a), Some(Role::Admin));
        assert_eq!(cfg.role_for_token(&r), Some(Role::Reader));
        assert_eq!(cfg.role_for_token("admin"), None);
        assert_eq!(cfg.role_for_token(""), None);
        assert!(AuthConfig::with_tokens(vec![("short".into(), Role::Admin)]).is_err());
    }

    #[test]
    fn token_file_is_created_then_reloaded() {
        let dir = std::env::temp_dir().join(format!("speedydb_tok_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.tokens");
        let _ = std::fs::remove_file(&p);
        let (c1, created) = AuthConfig::load_or_create_token_file(&p).unwrap();
        assert!(created);
        let (c2, created2) = AuthConfig::load_or_create_token_file(&p).unwrap();
        assert!(!created2);
        let admin = c1.tokens.iter().find(|(_, r)| *r == Role::Admin).unwrap().0.clone();
        assert_eq!(c2.role_for_token(&admin), Some(Role::Admin));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
