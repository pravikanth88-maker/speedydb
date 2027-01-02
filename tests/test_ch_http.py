"""End-to-end tests for the ClickHouse HTTP protocol endpoint (src/ch_http.rs)."""

import base64
import json
import os
import pathlib
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

import pytest

from spdb_testutil import find_binary

BIN = find_binary()
pytestmark = pytest.mark.skipif(BIN is None, reason="speedydb binary not built")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture()
def ch_server():
    d = pathlib.Path(tempfile.mkdtemp(prefix="sdb_ch_http_"))
    port = free_port()
    tok = d / "tokens"
    p = subprocess.Popen(
        [BIN, "serve", "--http", f"127.0.0.1:{port}", "--data-dir", str(d / "data"), "--token-file", str(tok)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        env={**os.environ, "SPEEDYDB_SETTINGS": "off"},
    )
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(100):
            try:
                urllib.request.urlopen(f"{url}/ping", timeout=1).read()
                break
            except OSError:
                time.sleep(0.05)
        tokens = dict(l.split()[:2] for l in tok.read_text().splitlines() if l.strip())
        yield url, tokens
    finally:
        p.kill()
        p.wait()


def req(url, body="", params=None, headers=None, method="POST"):
    full = f"{url}?{urllib.parse.urlencode(params)}" if params else url
    r = urllib.request.Request(
        full,
        data=body.encode("utf-8") if method == "POST" else None,
        headers=headers or {},
        method=method,
    )
    with urllib.request.urlopen(r, timeout=15) as resp:
        return resp.status, dict(resp.headers), resp.read().decode("utf-8")


def test_ping_and_auth(ch_server):
    url, tokens = ch_server
    st, _, body = req(f"{url}/ping", method="GET")
    assert st == 200 and body == "Ok.\n"

    # Unauthenticated query must be rejected (401).
    with pytest.raises(urllib.error.HTTPError) as exc:
        req(f"{url}/", params={"query": "SELECT 1"}, method="GET")
    assert exc.value.code == 401

    admin = tokens["admin"]
    # 1. X-ClickHouse-Key
    st, hdrs, body = req(f"{url}/", "SELECT 42 AS n FORMAT JSONCompact", headers={"X-ClickHouse-Key": admin})
    assert st == 200 and hdrs.get("X-ClickHouse-Format") == "JSONCompact"
    assert json.loads(body)["data"] == [[42]]

    # 2. HTTP Basic auth
    b64 = base64.b64encode(f"default:{admin}".encode()).decode()
    st, _, body = req(f"{url}/ch", "SELECT 7 AS n FORMAT TSV", headers={"Authorization": f"Basic {b64}"})
    assert st == 200 and body == "7\n"

    # 3. ?password= param
    st, _, body = req(f"{url}/", params={"query": "SELECT 9 AS n FORMAT JSONEachRow", "password": admin}, method="GET")
    assert st == 200 and json.loads(body) == {"n": 9}


def test_formats_and_ch_functions_and_insert(ch_server):
    url, tokens = ch_server
    hdr = {"X-ClickHouse-Key": tokens["admin"]}

    # Output formats
    _, _, body = req(f"{url}/", "SELECT 1 AS a, 'hello' AS b FORMAT TabSeparatedWithNames", headers=hdr)
    assert body == "a\tb\n1\thello\n"

    _, _, body = req(f"{url}/", "SELECT 1 AS a, 'hello' AS b FORMAT CSVWithNames", headers=hdr)
    assert body == "a,b\n1,hello\n"

    _, _, body = req(f"{url}/", "SELECT 1 AS a, 'hello' AS b FORMAT JSON", headers=hdr)
    obj = json.loads(body)
    assert obj["rows"] == 1 and obj["data"] == [{"a": 1, "b": "hello"}]

    # ClickHouse SQL functions over ClickHouse HTTP protocol
    _, _, body = req(
        f"{url}/",
        "SELECT sumIf(x, x > 10), countIf(x > 10), argMax(s, x) "
        "FROM (SELECT 5 AS x, 'a' AS s UNION ALL SELECT 20, 'b') t FORMAT JSONCompact",
        headers=hdr,
    )
    assert json.loads(body)["data"] == [[20, 1, "b"]]

    # Create table + INSERT FORMAT JSONEachRow + query back
    req(f"{url}/", "CREATE TABLE ev (ts BIGINT NOT NULL, v DOUBLE PRECISION, k TEXT) WITH (time = 'ts', value = 'v', group = 'k')", headers=hdr)
    st, _, _ = req(
        f"{url}/",
        '{"ts": 1000, "v": 1.5, "k": "a"}\n{"ts": 2000, "v": 2.5, "k": "b"}\n',
        params={"query": "INSERT INTO ev (ts, v, k) FORMAT JSONEachRow"},
        headers=hdr,
    )
    assert st == 200
    _, _, body = req(f"{url}/", "SELECT COUNT(*), SUM(v) FROM ev FORMAT JSONCompact", headers=hdr)
    assert json.loads(body)["data"] == [[2, 4.0]]

    # Reader role cannot INSERT
    with pytest.raises(urllib.error.HTTPError) as exc:
        req(f"{url}/", '{"ts": 3000, "v": 3.0, "k": "c"}\n',
            params={"query": "INSERT INTO ev (ts, v, k) FORMAT JSONEachRow"},
            headers={"X-ClickHouse-Key": tokens["reader"]})
    assert exc.value.code == 403


def _read_varint(buf, pos):
    val = shift = 0
    while True:
        b = buf[pos]
        pos += 1
        val |= (b & 0x7F) << shift
        if not (b & 0x80):
            return val, pos
        shift += 7


def _read_str(buf, pos):
    n, pos = _read_varint(buf, pos)
    return buf[pos:pos + n].decode("utf-8"), pos + n


def test_params_rowbinary_and_gzip(ch_server):
    import gzip
    import struct
    url, tokens = ch_server
    hdr = {"X-ClickHouse-Key": tokens["admin"]}

    # Parameterized query ({name:Type} + param_<name>) + session_id/database/max_execution_time tolerance
    st, _, body = req(
        f"{url}/",
        params={
            "query": "SELECT {n:Int64} AS n, {s:String} AS s FORMAT JSONCompact",
            "param_n": "123",
            "param_s": "o'brien",
            "session_id": "sess-1",
            "database": "default",
            "max_execution_time": "120",
        },
        headers=hdr,
        method="GET",
    )
    assert st == 200 and json.loads(body)["data"] == [[123, "o'brien"]]

    # SQL injection attempt via numeric parameter must be rejected (400)
    with pytest.raises(urllib.error.HTTPError) as exc:
        req(
            f"{url}/",
            params={"query": "SELECT {n:Int64}", "param_n": "1; DROP TABLE ev"},
            headers=hdr,
            method="GET",
        )
    assert exc.value.code == 400

    # RowBinaryWithNamesAndTypes decoding round-trip
    q = "SELECT CAST(42 AS BIGINT) AS a, CAST(3.5 AS DOUBLE) AS b, 'ok' AS c FORMAT RowBinaryWithNamesAndTypes"
    r = urllib.request.Request(f"{url}/", data=q.encode("utf-8"), headers=hdr, method="POST")
    with urllib.request.urlopen(r, timeout=15) as resp:
        assert resp.headers.get("Content-Type") == "application/octet-stream"
        raw = resp.read()
    pos = 0
    ncols, pos = _read_varint(raw, pos)
    assert ncols == 3
    names = []
    for _ in range(ncols):
        nm, pos = _read_str(raw, pos)
        names.append(nm)
    types = []
    for _ in range(ncols):
        ty, pos = _read_str(raw, pos)
        types.append(ty)
    assert names == ["a", "b", "c"]
    # Decode row respecting Nullable flags if present
    vals = []
    for ty in types:
        is_null_t = ty.startswith("Nullable(")
        if is_null_t:
            flag = raw[pos]; pos += 1
            if flag == 1:
                vals.append(None); continue
            ty = ty[len("Nullable("):-1]
        if ty == "Int64":
            vals.append(struct.unpack_from("<q", raw, pos)[0]); pos += 8
        elif ty == "Float64":
            vals.append(struct.unpack_from("<d", raw, pos)[0]); pos += 8
        elif ty == "String":
            s, pos = _read_str(raw, pos); vals.append(s)
    assert vals == [42, 3.5, "ok"] and pos == len(raw)

    # Gzip compression on >= 1 KiB CH HTTP response
    big_q = "SELECT repeat('x', 2048) AS pad FORMAT JSONCompact"
    r_gz = urllib.request.Request(
        f"{url}/", data=big_q.encode("utf-8"),
        headers={**hdr, "Accept-Encoding": "gzip"}, method="POST",
    )
    with urllib.request.urlopen(r_gz, timeout=15) as resp:
        assert resp.headers.get("Content-Encoding") == "gzip"
        obj = json.loads(gzip.decompress(resp.read()).decode("utf-8"))
    assert obj["rows"] == 1 and len(obj["data"][0][0]) == 2048
