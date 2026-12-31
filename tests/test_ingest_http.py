"""HTTP ingest formats on a general table: CSV and InfluxDB line protocol (`?format=ilp`) give
the same rows; line-protocol errors are answered with 400 and commit nothing."""
from __future__ import annotations

import shutil
import sys
import tempfile
import urllib.error
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from gtable_crash_test import Server, free_port  # noqa: E402
from spdb_testutil import find_binary, write_spdb  # noqa: E402

SCHEMA = "ts:ts_ns,sym:str,price:f64,size:i64,note:str"


def test_line_protocol_and_csv_ingest_agree():
    tmp = Path(tempfile.mkdtemp(prefix="speedydb_ingest_"))
    srv = None
    try:
        base = tmp / "base.spdb"
        ids = np.arange(100, dtype=np.uint32)
        write_spdb(base, 1000 + ids, ids, ids % 8, ids.astype(np.float32))
        srv = Server(find_binary(), base, tmp / "data", free_port())
        for t in ("a", "b"):
            srv.req("POST", f"/t/{t}/create", f"time=ts;value=price,size;group=sym;schema={SCHEMA}")
        n = 500
        csv = "".join(f"{10**18 + i * 1000},S{i % 7},{i * 0.25},{i},n{i % 3}\n" for i in range(n))
        ilp = "".join(f"trades,sym=S{i % 7} price={i * 0.25},size={i}i,note=\"n{i % 3}\" {10**18 + i * 1000}\n" for i in range(n))
        assert srv.req("POST", "/t/a/ingest", csv)["accepted"] == n
        assert srv.req("POST", "/t/b/ingest?format=ilp", ilp)["accepted"] == n
        # microsecond precision: same instants
        ilp_us = "".join(f"trades,sym=S{i % 7} price={i * 0.25},size={i}i,note=\"n{i % 3}\" {10**15 + i}\n" for i in range(n))
        assert srv.req("POST", "/t/b/ingest?format=ilp&precision=u", ilp_us)["accepted"] == n
        q = "SELECT sym, COUNT(*), SUM(price), SUM(size), MIN(ts), MAX(ts), MIN(note) FROM {} GROUP BY sym ORDER BY sym"
        a = srv.req("POST", "/sql", q.format("a"))
        b = srv.req("POST", "/sql", q.format("b"))
        rows = lambda r: r.get("rows", r)  # noqa: E731
        ra, rb = rows(a), rows(b)
        assert len(ra) == len(rb) == 7
        for x, y in zip(ra, rb):
            assert x[0] == y[0] and 2 * int(x[1]) == int(y[1]), (x, y)
            assert abs(2 * float(x[2]) - float(y[2])) < 1e-6 and 2 * int(x[3]) == int(y[3]), (x, y)
            assert x[4] == y[4] and x[5] == y[5] and x[6] == y[6], (x, y)
        # a bad line refuses the whole body
        before = srv.req("GET", "/t/b/info")["rows"]
        try:
            srv.req("POST", "/t/b/ingest?format=ilp", "trades,sym=S1 price=1 5\ntrades,colour=red price=2 6\n")
            raise AssertionError("unknown column accepted")
        except urllib.error.HTTPError as e:
            assert e.code == 400, e.code
        assert srv.req("GET", "/t/b/info")["rows"] == before
    finally:
        if srv is not None:
            srv.kill()
        shutil.rmtree(tmp, ignore_errors=True)


def test_line_protocol_over_tcp():
    import socket
    import time

    tmp = Path(tempfile.mkdtemp(prefix="speedydb_ilp_tcp_"))
    srv = None
    try:
        base = tmp / "base.spdb"
        ids = np.arange(100, dtype=np.uint32)
        write_spdb(base, 1000 + ids, ids, ids % 8, ids.astype(np.float32))
        ilp_port = free_port()
        srv = Server(find_binary(), base, tmp / "data", free_port(), ["--ilp-port", str(ilp_port)])
        for t in ("x", "y"):
            srv.req("POST", f"/t/{t}/create", f"time=ts;value=price,size;group=sym;schema={SCHEMA}")

        def send(payload: bytes, pause_at: int | None = None) -> bytes:
            with socket.create_connection(("127.0.0.1", ilp_port), timeout=10) as s:
                if pause_at is None:
                    s.sendall(payload)
                else:  # a pause in the middle of a line
                    s.sendall(payload[:pause_at])
                    time.sleep(0.3)
                    s.sendall(payload[pause_at:])
                s.shutdown(socket.SHUT_WR)
                out = b""
                while chunk := s.recv(4096):
                    out += chunk
                return out

        n = 3000
        lines = "".join(f"{'x' if i % 3 else 'y'},sym=S{i % 5} price={i}.5,size={i}i {10**18 + i}\n" for i in range(n))
        body = f"auth {srv.admin}\n{lines}".encode()
        assert send(body, pause_at=len(body) // 2 + 7) == b""
        deadline = time.time() + 10
        while time.time() < deadline:
            rx = srv.req("GET", "/t/x/info")["rows"]
            ry = srv.req("GET", "/t/y/info")["rows"]
            if rx + ry == n:
                break
            time.sleep(0.1)
        assert (rx, ry) == (n - n // 3, n // 3), (rx, ry)
        s = srv.req("POST", "/sql", "SELECT SUM(size) FROM x")["rows"][0][0]
        assert int(s) == sum(i for i in range(n) if i % 3)
        # errors: a bad token, an unknown table
        assert send(b"auth nope\nx price=1 1\n").startswith(b"error: invalid token")
        assert send(f"auth {srv.admin}\nnosuch price=1 1\n".encode()).startswith(b"error: no table nosuch")
        assert srv.req("GET", "/t/x/info")["rows"] == n - n // 3
    finally:
        if srv is not None:
            srv.kill()
        shutil.rmtree(tmp, ignore_errors=True)
