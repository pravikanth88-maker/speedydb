// SpeedyDB — PostgreSQL Wire Protocol v3 Server (`pgwire`, zero external deps)
// Allows `psql -h 127.0.0.1 -p 5432` and other clients that send simple queries (not DBeaver or JDBC yet) to query
// SpeedyDB directly over TCP using the Postgres Simple Query protocol.
// Authentication: cleartext password = a server token (see `catalog::AuthConfig`);
// the token's role is enforced on every statement. Listens on loopback only, so the
// cleartext password never leaves the machine. Use SSH tunnelling for remote access.

use crate::catalog::{AuthConfig, Role};
use crate::sql::{pg_type_oid, text_rows, SqlEngine, SqlOutput};
use crate::server::try_acquire;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

pub const MAX_PG_CONNECTIONS: usize = 32;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;

const SSL_REQUEST_CODE: u32 = 80877103;
const PROTO_V3: u32 = 196608; // 3.0

fn write_msg(stream: &mut TcpStream, tag: u8, payload: &[u8]) -> std::io::Result<()> {
    let len = (payload.len() + 4) as u32;
    stream.write_all(&[tag])?;
    stream.write_all(&len.to_be_bytes())?;
    stream.write_all(payload)?;
    stream.flush()
}

fn write_auth_ok(stream: &mut TcpStream) -> std::io::Result<()> {
    write_msg(stream, b'R', &0i32.to_be_bytes())
}

fn write_auth_cleartext_request(stream: &mut TcpStream) -> std::io::Result<()> {
    write_msg(stream, b'R', &3i32.to_be_bytes())
}

fn write_fatal(stream: &mut TcpStream, code: &str, msg: &str) -> std::io::Result<()> {
    let mut p = Vec::new();
    p.push(b'S');
    p.extend_from_slice(b"FATAL\0");
    p.push(b'C');
    p.extend_from_slice(code.as_bytes());
    p.push(0);
    p.push(b'M');
    p.extend_from_slice(msg.as_bytes());
    p.push(0);
    p.push(0);
    write_msg(stream, b'E', &p)
}

/// Read the PasswordMessage ('p') and map it to a role. None = authentication failed.
fn authenticate(stream: &mut TcpStream, auth: &AuthConfig) -> std::io::Result<Option<Role>> {
    write_auth_cleartext_request(stream)?;
    let mut tag = [0u8; 1];
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut tag)?;
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if tag[0] != b'p' || !(5..=1024).contains(&len) {
        return Ok(None);
    }
    let mut pw = vec![0u8; len - 4];
    stream.read_exact(&mut pw)?;
    let pw = String::from_utf8_lossy(&pw).trim_end_matches('\0').to_string();
    Ok(auth.role_for_token(&pw))
}

fn write_param(stream: &mut TcpStream, key: &str, val: &str) -> std::io::Result<()> {
    let mut p = Vec::new();
    p.extend_from_slice(key.as_bytes());
    p.push(0);
    p.extend_from_slice(val.as_bytes());
    p.push(0);
    write_msg(stream, b'S', &p)
}

fn write_ready(stream: &mut TcpStream) -> std::io::Result<()> {
    write_msg(stream, b'Z', &[b'I'])
}

fn write_error(stream: &mut TcpStream, msg: &str) -> std::io::Result<()> {
    let mut p = Vec::new();
    p.push(b'S');
    p.extend_from_slice(b"ERROR\0");
    p.push(b'C');
    p.extend_from_slice(b"42000\0");
    p.push(b'M');
    p.extend_from_slice(msg.as_bytes());
    p.push(0);
    p.push(0);
    write_msg(stream, b'E', &p)
}

fn write_result_set(stream: &mut TcpStream, out: &SqlOutput) -> std::io::Result<()> {
    // Statements without result columns (DDL, INSERT) only send CommandComplete.
    if out.tag.starts_with("SELECT") && !out.schema.fields().is_empty() {
        // RowDescription ('T')
        let mut rd = Vec::new();
        rd.extend_from_slice(&(out.schema.fields().len() as i16).to_be_bytes());
        for f in out.schema.fields() {
            rd.extend_from_slice(f.name().as_bytes());
            rd.push(0);
            rd.extend_from_slice(&0i32.to_be_bytes()); // table OID
            rd.extend_from_slice(&0i16.to_be_bytes()); // attr num
            rd.extend_from_slice(&pg_type_oid(f.data_type()).to_be_bytes());
            rd.extend_from_slice(&(-1i16).to_be_bytes()); // typlen
            rd.extend_from_slice(&(-1i32).to_be_bytes()); // typmod
            rd.extend_from_slice(&0i16.to_be_bytes()); // format = text
        }
        write_msg(stream, b'T', &rd)?;

        // DataRow ('D')
        let rows = text_rows(out).map_err(std::io::Error::other)?;
        for row in rows {
            let mut dr = Vec::new();
            dr.extend_from_slice(&(row.len() as i16).to_be_bytes());
            for cell in row {
                match cell {
                    None => dr.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(s) => {
                        dr.extend_from_slice(&(s.len() as i32).to_be_bytes());
                        dr.extend_from_slice(s.as_bytes());
                    }
                }
            }
            write_msg(stream, b'D', &dr)?;
        }
    }

    // CommandComplete ('C')
    let tag = format!("{}\0", out.tag);
    write_msg(stream, b'C', tag.as_bytes())
}

fn handle_client(mut stream: TcpStream, engine: Arc<SqlEngine>, auth: Arc<AuthConfig>) -> std::io::Result<()> {
    loop {
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).is_err() {
            return Ok(());
        }
        let len = u32::from_be_bytes(len_buf) as usize;
        if len < 8 || len > 65_536 {
            return Ok(());
        }
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body)?;
        let code = u32::from_be_bytes(body[..4].try_into().unwrap());
        if code == SSL_REQUEST_CODE {
            stream.write_all(b"N")?; // decline SSL for local dev
            stream.flush()?;
            continue;
        }
        if code == PROTO_V3 {
            break;
        }
        return Ok(());
    }

    let role = match authenticate(&mut stream, &auth)? {
        Some(r) => r,
        None => {
            write_fatal(&mut stream, "28P01", "password authentication failed")?;
            return Ok(());
        }
    };
    // Authenticated sessions may sit idle (e.g. an open psql prompt).
    let _ = stream.set_read_timeout(None);
    write_auth_ok(&mut stream)?;
    write_param(&mut stream, "server_version", "16.0 (SpeedyDB)")?;
    write_param(&mut stream, "client_encoding", "UTF8")?;
    write_ready(&mut stream)?;

    let mut session = crate::sql::Session::default();
    loop {
        let mut tag_buf = [0u8; 1];
        if stream.read_exact(&mut tag_buf).is_err() {
            break;
        }
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).is_err() {
            break;
        }
        let len = u32::from_be_bytes(len_buf) as usize;
        if len < 4 || len > 16 * 1024 * 1024 {
            break;
        }
        let mut payload = vec![0u8; len - 4];
        if !payload.is_empty() {
            stream.read_exact(&mut payload)?;
        }

        match tag_buf[0] {
            b'Q' => {
                let q = String::from_utf8_lossy(&payload)
                    .trim_end_matches('\0')
                    .to_string();
                match engine.execute_in(&mut session, &q, role) {
                    Ok(out) => write_result_set(&mut stream, &out)?,
                    Err(e) => write_error(&mut stream, &e.to_string())?,
                }
                // ReadyForQuery: idle, or in a transaction block
                write_msg(&mut stream, b'Z', &[if session.in_transaction() { b'T' } else { b'I' }])?;
            }
            b'X' => break,
            _ => {
                write_error(&mut stream, "unsupported pgwire message")?;
                write_ready(&mut stream)?;
            }
        }
    }
    Ok(())
}

pub fn serve_pgwire(addr: &str, engine: Arc<SqlEngine>, auth: Arc<AuthConfig>) -> Result<(), String> {
    let listener = TcpListener::bind(addr).map_err(|e| format!("pgwire bind {addr} failed: {e}"))?;
    println!("SpeedyDB pgwire listening on {addr} (password = a token from the token file)");
    let live = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        if let Ok(s) = stream {
            let Some(guard) = try_acquire(&live, MAX_PG_CONNECTIONS) else {
                drop(s);
                continue;
            };
            // Unauthenticated clients get 10 s to finish the handshake.
            let _ = s.set_read_timeout(Some(Duration::from_secs(10)));
            let db_c = Arc::clone(&engine);
            let auth_c = Arc::clone(&auth);
            thread::spawn(move || {
                let _g = guard;
                let _ = handle_client(s, db_c, auth_c);
            });
        }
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
                let _ = handle_client(s, db_s, auth_s);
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
            let _ = handle_client(s, db_s, auth_s);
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
