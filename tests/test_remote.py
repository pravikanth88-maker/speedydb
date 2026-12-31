"""Remote access (`serve --allow-remote`): encrypted for HTTP, WebSocket, the PostgreSQL and the
line protocol, checked against the server's own certificate; refused unencrypted from another
computer. The machine's own network address stands in for another computer."""

import base64
import json
import os
import socket
import ssl
import stat
import struct
import subprocess
import threading
import time
import urllib.error
import urllib.request

import pytest

from spdb_testutil import find_binary
from test_pgwire import Pg, PgError

BIN = find_binary()


def address():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            s.connect(("192.0.2.1", 9))
            ip = s.getsockname()[0]
        except OSError:
            return None
    return None if ip.startswith("127.") else ip


HOST = address()
pytestmark = pytest.mark.skipif(BIN is None or HOST is None, reason="no speedydb binary, or no network address")


def ports(n):
    s = [socket.socket() for _ in range(n)]
    for x in s:
        x.bind(("0.0.0.0", 0))
    p = [x.getsockname()[1] for x in s]
    for x in s:
        x.close()
    return p


class Server:
    def __init__(self, d, *more):
        self.d, (self.http, self.pg, self.ilp) = d, ports(3)
        self.log = d / "log.txt"
        with open(self.log, "w") as f:
            self.p = subprocess.Popen([BIN, "serve", "--data-dir", str(d / "data"), "--http", f"0.0.0.0:{self.http}", "--pg-port", str(self.pg), "--ilp-port", str(self.ilp), "--allow-remote", *more], stdout=f, stderr=f)
        for port in (self.pg, self.ilp, self.http):
            for _ in range(200):
                try:
                    socket.create_connection(("127.0.0.1", port), timeout=1).close()
                    break
                except OSError:
                    assert self.p.poll() is None, self.log.read_text()
                    time.sleep(0.05)
        self.token = dict(x.split() for x in (d / "data" / "speedydb.tokens").read_text().splitlines() if x[:1] not in ("", "#"))["admin"]
        self.cert = d / "data" / "speedydb-cert.pem"

    def stop(self):
        self.p.terminate()
        self.p.wait(20)

    def tls(self):
        return ssl.create_default_context(cafile=self.cert)

    def ask(self, path, body=None, url=None, token=True):
        r = urllib.request.Request((url or f"https://{HOST}:{self.http}") + path, body, {"Authorization": "Bearer " + self.token} if token else {})
        with urllib.request.urlopen(r, timeout=60, context=self.tls()) as a:
            return json.load(a)

    def sql(self, q):
        return self.ask("/sql", q.encode())["rows"]


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    s = Server(tmp_path_factory.mktemp("remote"), "--tls-name", "db.example.org")
    s.sql("CREATE TABLE m (time TIMESTAMP NOT NULL, host TEXT, v DOUBLE) WITH (time='time')")
    yield s
    s.stop()


class SecurePg(Pg):
    """Pg, encrypted: replaces the socket after the server's `S`."""

    def __init__(self, server, extra=b""):
        raw = socket.create_connection((HOST, server.pg), timeout=60)
        raw.sendall(struct.pack(">II", 8, 80877103) + extra)
        assert raw.recv(1) == b"S"
        self.s = server.tls().wrap_socket(raw, server_hostname=HOST)
        self.f = self.s.makefile("rb")
        self.notices = []
        p = struct.pack(">I", 196608) + b"user\0tester\0database\0speedydb\0\0"
        self.s.sendall(struct.pack(">I", len(p) + 4) + p)
        assert self.msg()[0] == b"R"
        self.send(b"p", server.token.encode() + b"\0")
        self.until()


def test_http(server):
    assert server.sql("SELECT 1 + 1") == [[2]]
    # large both ways
    rows = "".join(f"{10**18 + i},h{i % 50},{i}.5\n" for i in range(200_000))
    assert server.ask("/t/m/ingest", rows.encode())["accepted"] == 200_000
    got = server.sql("SELECT v FROM m WHERE host < 'h3' ORDER BY v LIMIT 60000")
    assert len(got) == 60000 and got[0] == [0.5]
    with pytest.raises(urllib.error.HTTPError, match="401"):
        server.ask("/sql", b"SELECT 1", token=False)


def test_unencrypted_is_refused_from_other_computers_only(server):
    with pytest.raises(urllib.error.HTTPError, match="403") as e:
        server.ask("/sql", b"SELECT 1", url=f"http://{HOST}:{server.http}")
    assert b"https" in e.value.read()
    assert server.ask("/sql", b"SELECT 1", url=f"http://127.0.0.1:{server.http}")["rows"] == [[1]]
    with socket.create_connection((HOST, server.pg), timeout=10) as s:
        p = struct.pack(">I", 196608) + b"user\0tester\0\0"
        s.sendall(struct.pack(">I", len(p) + 4) + p)
        assert b"encrypted connections only" in s.recv(4096)
    with socket.create_connection((HOST, server.ilp), timeout=10) as s:
        s.sendall(b"auth " + server.token.encode() + b"\n")
        assert b"encrypted connections only" in s.recv(4096)


def test_postgres(server):
    c = SecurePg(server)
    assert c.q("SELECT 40 + 2") == [["42"]]
    r = c.q("SELECT * FROM generate_series(1, 300000)")
    assert len(r) == 300_000 and r[-1] == ["300000"]
    c.s.close()
    # bytes sent ahead of the encryption are not taken as if they came through it
    with pytest.raises((OSError, AssertionError, ConnectionError)):
        SecurePg(server, extra=b"Q\0\0\0\x0dSELECT 1\0")


def test_line_protocol(server):
    with server.tls().wrap_socket(socket.create_connection((HOST, server.ilp), timeout=30), server_hostname="db.example.org") as s:
        s.sendall(b"auth " + server.token.encode() + b"\n")
        s.sendall("".join(f"m,host=ilp v={i}.0 {10**18 + i}\n" for i in range(5000)).encode())
        for _ in range(100):
            if server.sql("SELECT COUNT(*) FROM m WHERE host = 'ilp'") == [[5000]]:
                break
            time.sleep(0.05)
        else:
            raise AssertionError("rows did not arrive")


def test_websocket(server):
    s = server.tls().wrap_socket(socket.create_connection((HOST, server.http), timeout=20), server_hostname=HOST)
    key = base64.b64encode(os.urandom(16)).decode()
    s.sendall(f"GET /t/m/ws?token={server.token} HTTP/1.1\r\nHost: {HOST}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n".encode())
    assert b"101" in s.recv(4096)
    for i in range(3):
        server.ask("/t/m/ingest", f"{10**18 + i},ws,1\n".encode())
        assert b"{" in s.recv(4096)
    s.close()


def test_many_at_once(server):
    wrong = []

    def work(k):
        try:
            c = SecurePg(server)
            for i in range(20):
                if c.q(f"SELECT {k} * 1000 + {i}") != [[str(k * 1000 + i)]] or server.sql(f"SELECT {i}") != [[i]]:
                    wrong.append((k, i))
        except Exception as e:
            wrong.append(repr(e))

    t = [threading.Thread(target=work, args=(k,)) for k in range(16)]
    [x.start() for x in t]
    [x.join() for x in t]
    assert not wrong


def test_silent_and_broken_clients_do_not_block(server):
    held = [socket.create_connection((HOST, p), timeout=10) for p in (server.http, server.pg, server.ilp) for _ in range(5)]
    for s in held[::2]:
        s.sendall(b"\x16\x03\x01\x00\x05hello, not a handshake")
    assert server.sql("SELECT 7") == [[7]] and SecurePg(server).q("SELECT 7") == [["7"]]
    [s.close() for s in held]


def test_certificate_is_kept_and_private(tmp_path):
    a = Server(tmp_path)
    first, key = a.cert.read_bytes(), a.d / "data" / "speedydb-key.pem"
    assert a.token not in a.log.read_text()
    if os.name == "posix":
        assert stat.S_IMODE(key.stat().st_mode) == 0o600
    a.stop()
    b = Server(tmp_path)
    assert b.cert.read_bytes() == first and b.sql("SELECT 1") == [[1]]
    b.stop()
    key.unlink()
    p = subprocess.run([BIN, "serve", "--data-dir", str(a.d / "data"), "--http", f"0.0.0.0:{a.http}", "--allow-remote"], capture_output=True, text=True, timeout=30)
    assert p.returncode and "speedydb-key.pem" in p.stderr


def test_not_beyond_this_computer_by_default(tmp_path):
    p = subprocess.run([BIN, "serve", "--data-dir", str(tmp_path / "x"), "--http", f"0.0.0.0:{ports(1)[0]}"], capture_output=True, text=True, timeout=30)
    assert p.returncode and "--allow-remote" in p.stderr
