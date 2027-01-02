"""End-to-end tests for latest-version tables (ReplacingMergeTree + FINAL, step 4)."""

import json
import os
import pathlib
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

import pytest

from spdb_testutil import find_binary

BIN = find_binary()
pytestmark = pytest.mark.skipif(BIN is None, reason="speedydb binary not built")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_srv(data_dir, tok):
    port = free_port()
    p = subprocess.Popen(
        [BIN, "serve", "--http", f"127.0.0.1:{port}", "--data-dir", str(data_dir), "--token-file", str(tok)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        env={**os.environ, "SPEEDYDB_SETTINGS": "off"},
    )
    url = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            urllib.request.urlopen(f"{url}/ping", timeout=1).read()
            break
        except OSError:
            time.sleep(0.05)
    tokens = dict(l.split()[:2] for l in tok.read_text().splitlines() if l.strip())
    return p, url, tokens["admin"]


def sql(url, token, query):
    r = urllib.request.Request(
        f"{url}/sql",
        data=query.encode("utf-8"),
        headers={"Authorization": f"Bearer {token}"},
        method="POST",
    )
    with urllib.request.urlopen(r, timeout=15) as resp:
        return json.loads(resp.read().decode("utf-8"))


def test_replacing_version_where_final_and_restart():
    d = pathlib.Path(tempfile.mkdtemp(prefix="sdb_repl_"))
    data_dir = d / "data"
    tok = d / "tokens"
    p, url, adm = start_srv(data_dir, tok)
    try:
        # 1. Replacing table with composite key and version column
        sql(url, adm, "CREATE TABLE r (ts BIGINT NOT NULL, sym TEXT, region TEXT, ver BIGINT, v DOUBLE PRECISION) WITH (time = 'ts', value = 'v', group = 'sym', replace_key = 'sym,region', version = 'ver')")
        sql(url, adm, "INSERT INTO r VALUES (1, 'A', 'US', 10, 100.0), (2, 'B', 'EU', 5, 50.0), (3, 'C', 'US', 1, 10.0)")
        # Second batch: A gets older version (must lose), B ties (later commit wins), C gets newer version that fails WHERE v > 5 (must hide old C=10!)
        sql(url, adm, "INSERT INTO r VALUES (4, 'A', 'US', 9, 999.0), (5, 'B', 'EU', 5, 75.0), (6, 'C', 'US', 2, 0.0)")

        res = sql(url, adm, "SELECT sym, region, ver, v FROM r FINAL ORDER BY sym")
        assert res["rows"] == [["A", "US", 10, 100.0], ["B", "EU", 5, 75.0], ["C", "US", 2, 0.0]]

        # Critical invariant: WHERE filter MUST run AFTER dedup (C's old v=10 must NOT leak through!)
        res_w = sql(url, adm, "SELECT sym, v FROM r WHERE v > 5 ORDER BY sym")
        assert res_w["rows"] == [["A", "US"][0:1] + [100.0], ["B", 75.0]]

        # Aggregates must reflect deduplicated rows (index fast path bypassed)
        res_a = sql(url, adm, "SELECT COUNT(*), SUM(v) FROM r FINAL")
        assert res_a["rows"] == [[3, 175.0]]

        # ClickHouse functions over replacing table via CH HTTP endpoint
        req = urllib.request.Request(
            f"{url}/",
            data=b"SELECT sumIf(v, v > 0), countIf(v > 0), argMax(sym, v) FROM r FINAL FORMAT JSONCompact",
            headers={"X-ClickHouse-Key": adm},
            method="POST",
        )
        ch_out = json.loads(urllib.request.urlopen(req, timeout=15).read().decode())
        assert ch_out["data"] == [[175.0, 2, "A"]]

        # FINAL on a non-replacing table MUST fail clearly (never silently ignored)
        sql(url, adm, "CREATE TABLE plain (ts BIGINT NOT NULL, v DOUBLE PRECISION) WITH (time = 'ts', value = 'v')")
        with pytest.raises(urllib.error.HTTPError) as exc:
            sql(url, adm, "SELECT COUNT(*) FROM plain FINAL")
        assert exc.value.code == 400
        assert b"replace_key" in exc.value.read()

        # Restart: WAL recovery + table.spec and latest-version semantics must survive!
    finally:
        p.kill()
        p.wait()

    # Reopen from disk and check again
    p2, url2, adm2 = start_srv(data_dir, tok)
    try:
        sql(url2, adm2, "INSERT INTO r VALUES (7, 'A', 'US', 11, 200.0)")
        res2 = sql(url2, adm2, "SELECT sym, ver, v FROM r ORDER BY sym")
        assert res2["rows"] == [["A", 11, 200.0], ["B", 5, 75.0], ["C", 2, 0.0]]
        res3 = sql(url2, adm2, "SELECT COUNT(*), SUM(v) FROM r WHERE v > 5")
        assert res3["rows"] == [[2, 275.0]]
    finally:
        p2.kill()
        p2.wait()
