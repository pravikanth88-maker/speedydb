//! A client's connection, plain or encrypted (TLS 1.2 and 1.3, rustls), and the server's certificate.
//!
//! `serve --allow-remote` listens beyond this computer, and then encryption is on: other computers
//! are refused without it. HTTP and the line protocol tell the two apart by the first byte, the
//! PostgreSQL protocol by its own SSLRequest. Programs on this computer may connect either way.

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ServerConfig, ServerConnection};
use std::io::{Error, ErrorKind, Read, Result as IoResult, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The server's certificate, ready to use.
pub type Tls = Arc<ServerConfig>;

/// Ends a connection after a last message, so that the message arrives: closing with something the
/// client sent still unread makes the system drop what was on its way (seen on Windows). Reads
/// at most 64 KB and one second.
pub fn hang_up(mut s: TcpStream) {
    let _ = s.shutdown(Shutdown::Write);
    let _ = s.set_read_timeout(Some(Duration::from_millis(200)));
    let (end, mut left, mut buf) = (std::time::Instant::now() + Duration::from_secs(1), 1 << 16, [0u8; 4096]);
    while left > 0 && std::time::Instant::now() < end {
        match s.read(&mut buf) {
            Ok(n) if n > 0 => left -= n.min(left),
            _ => break,
        }
    }
}

/// One end of a connection; clones share it, one of them reading while another writes.
pub enum Conn {
    Plain(TcpStream),
    Secure(Arc<Secure>),
}

pub struct Secure {
    socket: TcpStream,
    state: Mutex<ServerConnection>,
    /// Encrypted bytes read and not yet taken by `state`.
    unread: Mutex<Vec<u8>>,
    /// Held while encrypted bytes go out, so that they stay in order; whether a write has failed.
    sending: Mutex<bool>,
}

impl Secure {
    /// Encrypts some of `data` and sends what is waiting.
    fn send(&self, data: &[u8]) -> IoResult<usize> {
        let mut broken = self.sending.lock().unwrap();
        if *broken {
            return Err(ErrorKind::BrokenPipe.into());
        }
        let mut raw = Vec::new();
        let n = {
            let mut s = self.state.lock().unwrap();
            let n = if data.is_empty() { 0 } else { s.writer().write(data)? };
            while s.wants_write() {
                s.write_tls(&mut raw)?;
            }
            n
        };
        // half a record sent cannot be taken back: the connection ends
        (&self.socket).write_all(&raw).inspect_err(|_| *broken = true)?;
        Ok(n)
    }

    fn receive(&self, out: &mut [u8]) -> IoResult<usize> {
        let mut unread = self.unread.lock().unwrap();
        loop {
            let (stuck, reply) = {
                let mut s = self.state.lock().unwrap();
                match s.reader().read(out) {
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                    r => return r,
                }
                if unread.is_empty() {
                    (true, false)
                } else {
                    let mut rest = &unread[..];
                    s.read_tls(&mut rest)?;
                    let taken = unread.len() - rest.len();
                    unread.drain(..taken);
                    let r = s.process_new_packets();
                    let reply = s.wants_write();
                    if let Err(e) = r {
                        drop(s);
                        let _ = self.send(&[]); // says why
                        return Err(Error::new(ErrorKind::InvalidData, e));
                    }
                    (false, reply)
                }
            };
            if reply {
                self.send(&[])?;
            }
            if stuck {
                let mut buf = [0u8; 16 << 10];
                let n = (&self.socket).read(&mut buf)?;
                if n == 0 {
                    let mut s = self.state.lock().unwrap();
                    s.read_tls(&mut std::io::empty())?;
                    // an end without a goodbye may be someone cutting the connection
                    return s.reader().read(out);
                }
                unread.extend_from_slice(&buf[..n]);
            }
        }
    }
}

impl Drop for Secure {
    fn drop(&mut self) {
        if let Ok(s) = self.state.get_mut() {
            s.send_close_notify();
        }
        let _ = self.socket.set_write_timeout(Some(Duration::from_secs(1)));
        let _ = self.send(&[]);
    }
}

impl From<TcpStream> for Conn {
    fn from(s: TcpStream) -> Self {
        Conn::Plain(s)
    }
}

impl Conn {
    pub fn secure(socket: TcpStream, tls: &Tls) -> IoResult<Conn> {
        let state = ServerConnection::new(tls.clone()).map_err(Error::other)?;
        Ok(Conn::Secure(Arc::new(Secure { socket, state: Mutex::new(state), unread: Mutex::new(Vec::new()), sending: Mutex::new(false) })))
    }

    /// A new connection whose first byte tells whether it is encrypted. `Err(Some(..))`: it came
    /// from another computer without encryption, and may only be told so.
    pub fn accept(socket: TcpStream, tls: Option<&Tls>) -> Result<Conn, Option<TcpStream>> {
        let Some(tls) = tls else { return Ok(Conn::Plain(socket)) };
        let mut first = [0u8; 1];
        match socket.peek(&mut first) {
            Ok(1) if first[0] == 0x16 => Conn::secure(socket, tls).map_err(|_| None),
            Ok(1) if from_here(&socket) => Ok(Conn::Plain(socket)),
            Ok(1) => Err(Some(socket)),
            _ => Err(None),
        }
    }

    pub fn socket(&self) -> &TcpStream {
        match self {
            Conn::Plain(s) => s,
            Conn::Secure(s) => &s.socket,
        }
    }
    pub fn try_clone(&self) -> IoResult<Conn> {
        Ok(match self {
            Conn::Plain(s) => Conn::Plain(s.try_clone()?),
            Conn::Secure(s) => Conn::Secure(s.clone()),
        })
    }
    pub fn set_read_timeout(&self, t: Option<Duration>) -> IoResult<()> {
        self.socket().set_read_timeout(t)
    }
    pub fn set_write_timeout(&self, t: Option<Duration>) -> IoResult<()> {
        self.socket().set_write_timeout(t)
    }
    /// Ends the connection for every clone.
    pub fn close(&self) {
        if let Conn::Secure(s) = self {
            s.state.lock().unwrap().send_close_notify();
            let _ = s.send(&[]);
        }
        let _ = self.socket().shutdown(Shutdown::Both);
    }
}

/// Whether the other end is on this computer.
pub fn from_here(s: &TcpStream) -> bool {
    s.peer_addr().is_ok_and(|a| a.ip().to_canonical().is_loopback())
}

impl Read for &Conn {
    fn read(&mut self, out: &mut [u8]) -> IoResult<usize> {
        match self {
            Conn::Plain(s) => (&mut &*s).read(out),
            Conn::Secure(_) if out.is_empty() => Ok(0),
            Conn::Secure(s) => s.receive(out),
        }
    }
}
impl Write for &Conn {
    fn write(&mut self, data: &[u8]) -> IoResult<usize> {
        match self {
            Conn::Plain(s) => (&mut &*s).write(data),
            Conn::Secure(s) => s.send(data),
        }
    }
    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}
impl Read for Conn {
    fn read(&mut self, out: &mut [u8]) -> IoResult<usize> {
        (&*self).read(out)
    }
}
impl Write for Conn {
    fn write(&mut self, data: &[u8]) -> IoResult<usize> {
        (&*self).write(data)
    }
    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}

/// Reads the certificate and its key, or makes them if both files are missing: signed by itself,
/// for `names`, this computer's name and addresses, for ten years. Returns it, the SHA-256
/// fingerprint of the certificate, and whether it is new.
pub fn certificate(cert: &Path, key: &Path, listen: SocketAddr, names: &[String]) -> Result<(Tls, String, bool), String> {
    let new = !cert.exists() && !key.exists();
    if new {
        make(cert, key, listen, names)?;
    }
    let chain: Vec<CertificateDer> = CertificateDer::pem_file_iter(cert)
        .and_then(|i| i.collect())
        .map_err(|e| format!("read the certificate {}: {e}", cert.display()))?;
    let first = chain.first().ok_or_else(|| format!("no certificate in {}", cert.display()))?;
    let hash = ring::digest::digest(&ring::digest::SHA256, first);
    let print = hash.as_ref().iter().map(|b| format!("{b:02X}")).collect::<Vec<_>>().join(":");
    let private = PrivateKeyDer::from_pem_file(key).map_err(|e| format!("read the certificate's key {}: {e}", key.display()))?;
    let config = ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(chain, private)
        .map_err(|e| format!("{} and {}: {e}", cert.display(), key.display()))?;
    Ok((Arc::new(config), print, new))
}

fn make(cert: &Path, key: &Path, listen: SocketAddr, names: &[String]) -> Result<(), String> {
    let mut all: Vec<String> = names.to_vec();
    all.extend(["localhost", "127.0.0.1", "::1"].map(String::from));
    if let Some(n) = this_computer() {
        all.push(n);
    }
    if !listen.ip().is_unspecified() {
        all.push(listen.ip().to_string());
    } else if let Some(ip) = outward_address() {
        all.push(ip.to_string());
    }
    let mut seen = std::collections::HashSet::new();
    all.retain(|n| seen.insert(n.to_lowercase()));
    let fail = |e: rcgen::Error| format!("make a certificate: {e}");
    let mut p = rcgen::CertificateParams::new(all).map_err(fail)?;
    p.distinguished_name = rcgen::DistinguishedName::new();
    p.distinguished_name.push(rcgen::DnType::CommonName, "SpeedyDB server");
    let days = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs() / 86_400);
    let year = 1970 + (days as f64 / 365.2425) as i32;
    p.not_before = rcgen::date_time_ymd(year - 1, 1, 1);
    p.not_after = rcgen::date_time_ymd(year + 10, 1, 1);
    p.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let pair = rcgen::KeyPair::generate().map_err(fail)?;
    let c = p.self_signed(&pair).map_err(fail)?;
    crate::catalog::write_private(key, pair.serialize_pem().as_bytes())?;
    std::fs::write(cert, c.pem()).map_err(|e| format!("write {}: {e}", cert.display()))
}

/// This computer's name, if it can stand in a certificate.
fn this_computer() -> Option<String> {
    let n = std::env::var("COMPUTERNAME").ok().or_else(|| std::fs::read_to_string("/etc/hostname").ok())?;
    let n = n.trim().to_lowercase();
    (!n.is_empty() && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.')).then_some(n)
}

/// The address this computer uses towards others (nothing is sent to find it).
fn outward_address() -> Option<IpAddr> {
    let s = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    s.connect("192.0.2.1:9").ok()?;
    s.local_addr().ok().map(|a| a.ip()).filter(|i| !i.is_loopback() && !i.is_unspecified())
}
