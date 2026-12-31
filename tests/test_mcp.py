"""The Model Context Protocol (`speedydb mcp`, `POST /mcp`): both generations of the protocol, its
three tools, reading only, and the ways a request can be wrong."""

import json
import socket
import subprocess
import time
import urllib.error
import urllib.request

import pytest

from spdb_testutil import find_binary

BIN = find_binary()
pytestmark = pytest.mark.skipif(BIN is None, reason="speedydb binary not built (cargo build --release)")
V = "2026-07-28"
META = {"io.modelcontextprotocol/protocolVersion": V, "io.modelcontextprotocol/clientCapabilities": {}}


def msg(method, params=None, id=1, modern=True):
    p = dict(params or {})
    if modern:
        p["_meta"] = META
    return {"jsonrpc": "2.0", "id": id, "method": method, "params": p}


def tool(name, modern=True, **args):
    return msg("tools/call", {"name": name, "arguments": args}, modern=modern)


class Stdio:
    def __init__(self, *args):
        self.p = subprocess.Popen([BIN, "mcp", *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, encoding="utf8")

    def raw(self, line):
        self.p.stdin.write(line + "\n")
        self.p.stdin.flush()

    def ask(self, m):
        self.raw(json.dumps(m))
        return json.loads(self.p.stdout.readline())

    def close(self):
        self.p.stdin.close()
        assert self.p.wait(20) == 0 and self.p.stdout.read() == ""


@pytest.fixture(scope="module")
def table(tmp_path_factory):
    d = tmp_path_factory.mktemp("mcp")
    rows = "".join(f"{i},c{i % 4},{i}.25\n" for i in range(9000))
    (d / "s.csv").write_text("id,city,amount\n" + rows)
    subprocess.run([BIN, "import", str(d / "s.csv"), str(d / "s")], check=True, capture_output=True)
    return f"sales={d / 's'}"


@pytest.fixture(scope="module")
def http(tmp_path_factory, table):
    d = tmp_path_factory.mktemp("mcphttp")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    p = subprocess.Popen([BIN, "serve", "--data-dir", str(d / "data"), "--http", f"127.0.0.1:{port}", "--table", table], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(200):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            break
        except OSError:
            assert p.poll() is None
            time.sleep(0.05)
    f = d / "data" / "speedydb.tokens"
    yield port, f, dict(x.split() for x in f.read_text().splitlines() if x[:1] not in ("", "#"))
    p.terminate()
    p.wait(20)


def post(http, m, path="/mcp", token="admin", method="POST", **headers):
    h = {"Authorization": "Bearer " + http[2].get(token, "x" * 32), "Accept": "application/json, text/event-stream"}
    if m and "_meta" in m.get("params", {}):
        h |= {"MCP-Protocol-Version": V, "Mcp-Method": m["method"]}
        if m["method"] == "tools/call":
            h["Mcp-Name"] = m["params"]["name"]
    h |= {k.replace("_", "-"): v for k, v in headers.items()}
    r = urllib.request.Request(f"http://127.0.0.1:{http[0]}{path}", json.dumps(m).encode() if m else None, h, method=method)
    try:
        with urllib.request.urlopen(r, timeout=60) as a:
            return a.status, json.loads(a.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def text(a):
    r = a["result"]
    return r["isError"], r["content"][0]["text"]


def check_tools(ask):
    failed, t = text(ask(tool("list_tables")))
    assert not failed and {"table": "sales", "rows": 9000} in json.loads(t)["tables"]
    d = json.loads(text(ask(tool("describe_table", table="sales")))[1])
    assert [c["name"] for c in d["columns"]] == ["id", "city", "amount"] and len(d["sample"]["rows"]) == 3
    q = json.loads(text(ask(tool("query", sql="SELECT city, COUNT(*) AS n FROM sales GROUP BY city ORDER BY city;")))[1])
    assert q["rows"] == [[f"c{i}", 2250] for i in range(4)] and q["columns"] == ["city", "n"] and not q["more_rows"]
    # cut to the rows asked for, 100 unless told, and it says so
    q = json.loads(text(ask(tool("query", sql="SELECT id FROM sales ORDER BY id")))[1])
    assert [r[0] for r in q["rows"]] == list(range(100)) and q["more_rows"] and q["row_count"] == 100
    q = json.loads(text(ask(tool("query", sql="SELECT id FROM sales ORDER BY id LIMIT 7", max_rows=7)))[1])
    assert len(q["rows"]) == 7 and not q["more_rows"]
    # all digits, texts that look like something else, no value
    failed, t = text(ask(tool("query", sql="SELECT CAST(12345678901234567890.123456789 AS DECIMAL(38,9)) AS d, 'true' AS a, '\"\n\u20b9' AS b, NULL AS c, 1 = 1 AS e")))
    assert "12345678901234567890.123456789" in t and json.loads(t)["rows"][0][1:] == ["true", '"\n\u20b9', None, True]
    assert len(text(ask(tool("query", sql="SELECT REPEAT('x', 50000) AS t FROM sales", max_rows=50)))[1]) < 210_000
    # reading only, whatever the token
    for sql in ("CREATE TABLE x (a INT)", "INSERT INTO sales VALUES (1, 'a', 1)", "DROP TABLE sales", "SELECT 1; DROP TABLE sales"):
        assert text(ask(tool("query", sql=sql)))[0], sql
    # mistakes the assistant can correct
    for t, args, says in [("query", {"sql": "SELECT nix FROM sales"}, "nix"), ("query", {}, "sql"), ("query", {"sql": "SELECT 1", "max_rows": 0}, "max_rows"), ("describe_table", {"table": "it's"}, "list_tables")]:
        failed, m = text(ask(tool(t, **args)))
        assert failed and says in m
    assert ask(tool("erase"))["error"]["code"] == -32602


def test_stdio(table):
    s = Stdio("--table", table)
    d = s.ask(msg("server/discover"))["result"]
    assert d["supportedVersions"] == [V] and d["resultType"] == "complete" and d["cacheScope"] == "public" and "tools" in d["capabilities"]
    t = s.ask(msg("tools/list", id="a"))
    assert t["id"] == "a" and [x["name"] for x in t["result"]["tools"]] == ["list_tables", "describe_table", "query"]
    assert all(x["annotations"]["readOnlyHint"] and x["inputSchema"]["type"] == "object" for x in t["result"]["tools"])
    check_tools(s.ask)
    s.raw("not json")
    assert json.loads(s.p.stdout.readline())["error"]["code"] == -32700
    s.raw("[]")
    assert json.loads(s.p.stdout.readline())["error"]["code"] == -32600
    e = msg("tools/list")
    e["params"]["_meta"] = {**META, "io.modelcontextprotocol/protocolVersion": "1999-01-01"}
    e = s.ask(e)["error"]
    assert e["code"] == -32022 and V in e["data"]["supported"] and e["data"]["requested"] == "1999-01-01"
    assert s.ask(msg("resources/list"))["error"]["code"] == -32601
    s.close()


def test_stdio_earlier_versions(table):
    s = Stdio("--table", table)
    for asked, given in [("2025-11-25", "2025-11-25"), ("2024-11-05", "2024-11-05"), ("2030-01-01", "2025-11-25")]:
        r = s.ask(msg("initialize", {"protocolVersion": asked, "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}, modern=False))["result"]
        assert r["protocolVersion"] == given and r["serverInfo"]["name"] == "speedydb"
    s.raw(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}))  # no answer
    assert s.ask(msg("ping", id=5, modern=False)) == {"jsonrpc": "2.0", "id": 5, "result": {}}
    check_tools(lambda m: s.ask({**m, "params": {k: v for k, v in m["params"].items() if k != "_meta"}}))
    s.close()


def test_http(http):
    check_tools(lambda m: post(http, m)[1])
    assert post(http, msg("tools/list"), token="reader")[0] == 200
    assert post(http, msg("tools/list"), token="nobody")[0] == 401
    assert post(http, None, method="GET")[0] == 405
    assert post(http, {"jsonrpc": "2.0", "method": "notifications/initialized"}) == (202, None)
    assert post(http, msg("tools/list"), Origin="https://evil.example")[0] == 403
    assert post(http, msg("nix"))[0] == 404
    for h in ({"MCP_Protocol_Version": "2025-06-18"}, {"Mcp_Method": "tools/call"}):
        s, a = post(http, msg("tools/list"), **h)
        assert s == 400 and a["error"]["code"] == -32020
    # earlier versions name theirs in the header after `initialize`
    assert post(http, msg("tools/list", modern=False), MCP_Protocol_Version="2025-06-18")[0] == 200
    assert post(http, msg("tools/list", modern=False), MCP_Protocol_Version="1.0")[0] == 400


def test_stdio_for_a_running_server(http):
    s = Stdio("--url", f"http://127.0.0.1:{http[0]}", "--token-file", str(http[1]))
    check_tools(s.ask)
    s.raw(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}))
    assert s.ask(msg("server/discover"))["result"]["supportedVersions"] == [V]
    s.close()
    s = Stdio("--url", "http://127.0.0.1:1", "--token-file", str(http[1]))
    assert "running" in s.ask(msg("tools/list"))["error"]["message"]
    s.close()
    p = subprocess.run([BIN, "mcp", "--url", "http://example.org", "--token-file", str(http[1])], capture_output=True, text=True, timeout=20)
    assert p.returncode and "https" in p.stderr


def test_a_request_too_large_is_refused_not_cut(http):
    s, a = post(http, tool("query", sql="SELECT 1 --" + "x" * (5 << 20)))
    assert s == 413 and "limit" in a["error"]
