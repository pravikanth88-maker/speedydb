"""The Postgres protocol as clients use it: prepared statements, parameters as text and binary,
row limits, results in pieces, errors, transactions, cancelling, and DBeaver's own questions
about the system."""

import base64
import hashlib
import hmac
import os
import re
import socket
import struct
import subprocess
import threading
import time

import pytest

from spdb_testutil import find_binary

BIN = find_binary()
pytestmark = pytest.mark.skipif(BIN is None, reason="speedydb binary not built (cargo build --release)")


def quoted(s):
    return "'" + s.replace("'", "''") + "'"


def prove(c, password, nonce="abcdefghijkl"):
    """The client's side of SASL SCRAM-SHA-256 (RFC 7677)."""
    mac = lambda k, m: hmac.digest(k, m, "sha256")
    assert c.msg() == (b"R", struct.pack(">I", 10) + b"SCRAM-SHA-256\0\0")
    hello = f"n=,r={nonce}"
    c.send(b"p", b"SCRAM-SHA-256\0" + struct.pack(">I", len(hello) + 3) + b"n,," + hello.encode())
    k, m = c.msg()
    assert (k, m[:4]) == (b"R", struct.pack(">I", 11))
    said = m[4:].decode()
    r, s, i = (x.split("=", 1)[1] for x in said.split(","))
    assert r.startswith(nonce) and len(r) > len(nonce)
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), base64.b64decode(s), int(i))
    key = mac(salted, b"Client Key")
    message = f"{hello},{said},c=biws,r={r}".encode()
    proof = bytes(a ^ b for a, b in zip(key, mac(hashlib.sha256(key).digest(), message)))
    c.send(b"p", f"c=biws,r={r},p={base64.b64encode(proof).decode()}".encode())
    k, m = c.msg()
    if k == b"E":
        raise PgError(m)
    assert m == struct.pack(">I", 12) + b"v=" + base64.b64encode(mac(mac(salted, b"Server Key"), message))


class PgError(Exception):
    def __init__(self, body):
        f = {x[:1].decode(): x[1:].decode() for x in body.split(b"\0") if x}
        self.code = f.get("C")
        super().__init__(f"{f.get('C')}: {f.get('M')}")


class Pg:
    def __init__(self, port, token):
        self.port = port
        self.s = socket.create_connection(("127.0.0.1", port), timeout=60)
        self.f = self.s.makefile("rb")
        # as JDBC does: ask for encryption first, go on without
        self.s.sendall(struct.pack(">II", 8, 80877103))
        assert self.f.read(1) == b"N"
        p = struct.pack(">I", 196608) + b"user\0tester\0database\0speedydb\0application_name\0test\0\0"
        self.s.sendall(struct.pack(">I", len(p) + 4) + p)
        prove(self, token)
        self.params, self.key, self.notices = {}, None, []
        for t, b in self.until():
            if t == b"S":
                k, v = b.split(b"\0")[:2]
                self.params[k.decode()] = v.decode()
            if t == b"K":
                self.key = b

    def send(self, tag, body=b""):
        self.s.sendall(tag + struct.pack(">I", len(body) + 4) + body)

    def msg(self):
        h = self.f.read(5)
        if len(h) < 5:
            raise ConnectionError("closed")
        return h[:1], self.f.read(struct.unpack(">I", h[1:])[0] - 4)

    def until(self):
        """Messages up to ReadyForQuery; the first error is raised after it."""
        out = []
        while True:
            t, b = self.msg()
            if t == b"N":
                self.notices.append(b)
            elif t == b"E" and b.startswith(b"SFATAL"):
                raise PgError(b)
            elif t == b"Z":
                self.state = b
                err = next((b for t, b in out if t == b"E"), None)
                if err:
                    raise PgError(err)
                return out
            else:
                out.append((t, b))

    @staticmethod
    def table(msgs):
        cols, rows, tag = [], [], None
        for t, b in msgs:
            if t == b"T":
                at, cols = 2, []
                for _ in range(struct.unpack(">h", b[:2])[0]):
                    end = b.index(b"\0", at)
                    _, _, oid, _, mod, fmt = struct.unpack(">ihihih", b[end + 1 : end + 19])
                    cols.append((b[at:end].decode(), oid, mod, fmt))
                    at = end + 19
            elif t == b"D":
                at, row = 2, []
                for _ in range(struct.unpack(">h", b[:2])[0]):
                    n = struct.unpack(">i", b[at : at + 4])[0]
                    at += 4
                    row.append(None if n < 0 else b[at : at + n])
                    at += max(n, 0)
                rows.append(row)
            elif t in (b"C", b"s"):
                tag = b[:-1].decode() if t == b"C" else "more"
        return cols, rows, tag

    def q(self, sql):
        self.send(b"Q", sql.encode() + b"\0")
        c, r, _ = self.table(self.until())
        return [[None if x is None else x.decode() for x in row] for row in r]

    def x(self, sql, params=(), types=(), most=0, binary_in=False, binary_out=False, portal="", sync=True, name=""):
        """Parse, Bind, Describe, Execute, Sync, as JDBC sends them."""
        z = lambda s: s.encode() + b"\0"
        self.send(b"P", z(name) + z(sql) + struct.pack(f">h{len(types)}i", len(types), *types))
        b = z(portal) + z(name) + struct.pack(">hh", 1, int(binary_in)) + struct.pack(">h", len(params))
        for p in params:
            b += struct.pack(">i", -1) if p is None else struct.pack(">i", len(p)) + p
        self.send(b"B", b + struct.pack(">hh", 1, int(binary_out)))
        self.send(b"D", b"P" + z(portal))
        self.send(b"E", z(portal) + struct.pack(">i", most))
        self.send(b"S")
        return self.table(self.until())


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    d = tmp_path_factory.mktemp("pg")
    with socket.socket() as a, socket.socket() as b:
        a.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        http, pg = a.getsockname()[1], b.getsockname()[1]
    log = open(d / "log.txt", "w")
    p = subprocess.Popen([BIN, "serve", "--data-dir", str(d / "data"), "--http", f"127.0.0.1:{http}", "--pg-port", str(pg)], stdout=log, stderr=log)
    tokens = d / "data" / "speedydb.tokens"
    for _ in range(200):
        try:
            socket.create_connection(("127.0.0.1", pg), timeout=1).close()
            break
        except OSError:
            assert p.poll() is None, open(d / "log.txt").read()
            time.sleep(0.05)
    by_role = dict(x.split() for x in tokens.read_text().splitlines() if x.strip() and not x.startswith("#"))
    c = Pg(pg, by_role["admin"])
    c.q("CREATE TABLE trades (ts TIMESTAMP NOT NULL, id BIGINT, small SMALLINT, price DECIMAL(18,2), ratio DOUBLE, ok BOOLEAN, day DATE, name TEXT) WITH (time='ts')")
    def row(i):
        name = "NULL" if i % 10 == 0 else quoted(f"it's {i}")
        return f"(TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '{i} minutes', {i}, {i % 100}, {i}.25, {i}.5, {str(i % 2 == 0).lower()}, DATE '2024-01-{1 + i % 28:02d}', {name})"

    vals = ",".join(row(i) for i in range(3000))
    c.q("INSERT INTO trades VALUES " + vals)
    yield pg, by_role
    p.terminate()
    p.wait(20)


@pytest.fixture()
def pg(server):
    c = Pg(server[0], server[1]["admin"])
    yield c
    c.s.close()


def test_connect_and_simple(pg, server):
    assert pg.params["server_version"].startswith("16") and pg.params["client_encoding"] == "UTF8" and len(pg.key) == 8
    assert pg.q("SELECT ok, ts, day, price, name FROM trades WHERE id IN (10, 11) ORDER BY id") == [["t", "2024-01-01 00:10:00", "2024-01-11", "10.25", None], ["f", "2024-01-01 00:11:00", "2024-01-12", "11.25", "it's 11"]]
    assert pg.q("SELECT 1; SELECT 2") == [["1"], ["2"]]
    assert pg.q("") == [] and pg.q("SHOW TRANSACTION ISOLATION LEVEL") == [["read committed"]]
    assert pg.q("SET extra_float_digits = 3; SET application_name = 'x'; SET search_path TO public") == []
    with pytest.raises(PgError, match="42704"):
        pg.q("SET no_such_thing = 1")
    with pytest.raises(PgError, match="28P01"):
        Pg(server[0], "wrong")


def test_parameters_text_and_binary(pg):
    sql = "SELECT id, small, price, ratio, ok, day, ts, name FROM trades WHERE id = $1 AND name = $2 -- $3 is no parameter\n AND '$4' <> $2"
    cols, rows, tag = pg.x(sql, (b"11", b"it's 11"), (20, 1043))
    assert [c[1] for c in cols] == [20, 21, 1700, 701, 16, 1082, 1114, 25] and tag == "SELECT 1"
    assert cols[2][2] == (18 << 16 | 2) + 4
    assert rows == [[b"11", b"11", b"11.25", b"11.5", b"f", b"2024-01-12", b"2024-01-01 00:11:00", b"it's 11"]]
    cols, rows, _ = pg.x("SELECT id, small, price, ratio, ok, day, ts, name, -price * 10000, price - price FROM trades WHERE id = $1", (struct.pack(">q", 11),), (20,), binary_in=True, binary_out=True)
    r = rows[0]
    assert all(c[3] == 1 for c in cols)
    assert struct.unpack(">qh", r[0] + r[1]) == (11, 11) and struct.unpack(">d", r[3])[0] == 11.5 and r[4] == b"\0"
    assert struct.unpack(">hhHhhh", r[2]) == (2, 0, 0, 2, 11, 2500)
    assert struct.unpack(">i", r[5])[0] == 8777 and struct.unpack(">q", r[6])[0] == (8766 * 86400 + 660) * 1_000_000 and r[7] == b"it's 11"
    assert struct.unpack(">hhH", r[8][:6]) == (2, 1, 0x4000) and struct.unpack(">hh", r[8][8:]) == (11, 2500) and struct.unpack(">hhH", r[9][:6]) == (0, 0, 0)
    # numbers, times and NULL as parameters
    one = lambda e, v, t, b=False: pg.x(f"SELECT {e}", (v,), (t,), binary_in=b)[1][0][0]
    assert one("$1", b"-5", 23) == b"-5" and one("$1 + 1", b"1.50", 1700) == b"2.50" and one("$1 IS NULL", None, 25) == b"t"
    assert one("$1", struct.pack(">hhHhhh", 2, 0, 0x4000, 2, 11, 2500), 1700, True) == b"-11.25"
    assert one("CAST($1 AS DATE)", struct.pack(">i", 8777), 1082, True) == b"2024-01-12"
    assert one("$1", b"a'b\\c; DROP TABLE trades", 25) == b"a'b\\c; DROP TABLE trades"
    for v, t in ((b"1); DROP TABLE trades --", 23), (b"1 OR 1=1", 1700), (b"x", 701), (b"maybe", 16)):
        with pytest.raises(PgError, match="22P02"):
            one("$1", v, t)
    with pytest.raises(PgError, match="42P02"):
        pg.x("SELECT $1, $2", (b"1",), (23,))


def test_a_quiet_connection_stays(pg):
    """The time limit for logging in (10 s) must not end a connection that waits."""
    assert pg.q("SELECT 1") == [["1"]]
    time.sleep(11)
    assert pg.q("SELECT 1") == [["1"]]


def test_row_limit_and_pieces(pg):
    cols, rows, tag = pg.x("SELECT t.* FROM public.trades t", most=200)
    assert len(rows) == 200 and tag == "more"
    assert pg.x("SELECT id FROM trades ORDER BY id DESC LIMIT 5", most=200)[1:] == ([[str(i).encode()] for i in range(2999, 2994, -1)], "SELECT 5")
    assert pg.x("SELECT id FROM trades ORDER BY id LIMIT 500", most=3)[1:] == ([[b"0"], [b"1"], [b"2"]], "more")
    assert pg.x("SELECT COUNT(*) FROM trades", most=1)[1:] == ([[b"3000"]], "SELECT 1")
    # a named portal in a transaction gives every row, in pieces
    pg.q("BEGIN")
    assert pg.state == b"T"
    _, rows, tag = pg.x("SELECT id FROM trades", most=700, portal="C_1")
    n = 1
    while tag == "more":
        pg.send(b"E", b"C_1\0" + struct.pack(">i", 700))
        pg.send(b"S")
        _, more, tag = pg.table(pg.until())
        rows += more
        n += 1
    assert sorted(int(r[0]) for r in rows) == list(range(3000)) and n == 5
    pg.q("COMMIT")
    assert pg.state == b"I"


def test_statement_described_before_values(pg):
    pg.send(b"P", b"s1\0SELECT id, name FROM trades WHERE id = $1 LIMIT 3\0" + struct.pack(">hi", 1, 20))
    pg.send(b"D", b"Ss1\0")
    pg.send(b"S")
    m = pg.until()
    assert [t for t, _ in m] == [b"1", b"t", b"T"] and m[1][1] == struct.pack(">hi", 1, 20)
    assert [c[:2] for c in pg.table(m)[0]] == [("id", 20), ("name", 25)]
    pg.send(b"P", b"s2\0DELETE FROM trades WHERE id = $1\0" + struct.pack(">h", 0))
    pg.send(b"D", b"Ss2\0")
    pg.send(b"S")
    assert [t for t, _ in pg.until()] == [b"1", b"t", b"n"]


def test_errors_and_transactions(pg):
    with pytest.raises(PgError, match="42P01"):
        pg.x("SELECT * FROM nowhere")
    with pytest.raises(PgError, match="42601"):
        pg.q("SELEC 1")
    assert pg.x("SELECT 1")[1] == [[b"1"]]  # what followed the error was skipped, and now it goes on
    pg.q("CREATE TABLE tx (ts TIMESTAMP NOT NULL, v BIGINT) WITH (time='ts')")
    pg.q("BEGIN")
    pg.x("INSERT INTO public.tx VALUES ($1, $2)", (b"2024-01-01 00:00:00", b"1"), (0, 20))
    with pytest.raises(PgError):
        pg.x("SELECT nothing FROM tx")
    assert pg.state == b"E"
    pg.q("ROLLBACK")
    assert pg.q("SELECT COUNT(*) FROM tx") == [["0"]]
    # an edit in a grid: changed, added and removed rows, in the schema's name
    assert pg.x('INSERT INTO public.tx (ts, v) VALUES ($1, $2)', (b"2024-01-01 00:00:00", b"1"), (0, 20))[2] == "INSERT 0 1"
    assert pg.x('UPDATE public.tx SET v = $1 WHERE ts = $2 AND v = $3', (b"7", b"2024-01-01 00:00:00", b"1"), (20, 1114, 20))[2] == "UPDATE 1"
    assert pg.q("SELECT v FROM tx") == [["7"]]
    assert pg.x('DELETE FROM public.tx WHERE v = $1', (b"7",), (20,))[2] == "DELETE 1"
    assert pg.q("SELECT COUNT(*) FROM public.tx") == [["0"]]
    pg.q("DROP TABLE public.tx")


def test_roles(server):
    c = Pg(server[0], server[1]["reader"])
    assert c.q("SELECT COUNT(*) FROM trades") == [["3000"]]
    for f in (c.q, c.x):
        with pytest.raises(PgError, match="42501"):
            f("DELETE FROM trades WHERE id = 1")
    c = Pg(server[0], server[1]["admin"])
    c.q("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
    for f in (c.q, c.x):
        with pytest.raises(PgError, match="42501"):
            f("DELETE FROM trades WHERE id = 1")
    c.q("SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE")
    assert c.q("DELETE FROM trades WHERE id = -1") == []


def test_cancel(server, pg):
    slow = "SELECT COUNT(*) FROM trades a, trades b, trades c WHERE a.id + b.id * c.id % 7 = 3"
    k = pg.key

    def stop():
        time.sleep(1)
        with socket.create_connection(("127.0.0.1", server[0])) as s:
            s.sendall(struct.pack(">II", 16, 80877102) + k)

    t = threading.Thread(target=stop)
    t.start()
    at = time.time()
    with pytest.raises(PgError, match="57014"):
        pg.x(slow)
    t.join()
    assert time.time() - at < 10 and pg.q("SELECT 1") == [["1"]]


# DBeaver 26.3's questions on connecting, opening a schema, a table, its columns and its properties
DBEAVER = [
    ("SELECT current_database()", ()),
    ("SELECT version()", ()),
    ("SELECT current_schema(),session_user", ()),
    ("SELECT db.oid,db.* FROM pg_catalog.pg_database db WHERE datname=?", ("speedydb",)),
    ("SELECT db.oid,db.* FROM pg_catalog.pg_database db WHERE 1 = 1", ()),
    ("SELECT 1 FROM pg_catalog.pg_enum WHERE 1<>1 LIMIT 1", ()),
    ("SELECT reltype FROM pg_catalog.pg_class WHERE 1<>1 LIMIT 1", ()),
    ("SELECT n.oid,n.*,d.description FROM pg_catalog.pg_namespace n\nLEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=n.oid AND d.objsubid=0 AND d.classoid='pg_namespace'::regclass\nORDER BY nspname", ()),
    ("SELECT t.oid,t.*,c.relkind,format_type(nullif(t.typbasetype, 0), t.typtypmod) as base_type_name, d.description\nFROM pg_catalog.pg_type t\nLEFT OUTER JOIN pg_catalog.pg_type et ON et.oid=t.typelem \nLEFT OUTER JOIN pg_catalog.pg_class c ON c.oid=t.typrelid\nLEFT OUTER JOIN pg_catalog.pg_description d ON t.oid=d.objoid\nWHERE t.typname IS NOT NULL\nAND (c.relkind IS NULL OR c.relkind = 'c') AND (et.typcategory IS NULL OR et.typcategory <> 'C')", ()),
    ("select * from pg_catalog.pg_settings where name=?", ("standard_conforming_strings",)),
    ("SELECT c.oid,c.*,d.description,pg_catalog.pg_get_expr(c.relpartbound, c.oid) as partition_expr,  pg_catalog.pg_get_partkeydef(c.oid) as partition_key \nFROM pg_catalog.pg_class c\nLEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=c.oid AND d.objsubid=0 AND d.classoid='pg_class'::regclass\nWHERE c.relnamespace=? AND c.relkind not in ('i','I','c')", ("PUBLIC",)),
    ("SELECT c.relname,a.*,pg_catalog.pg_get_expr(ad.adbin, ad.adrelid, true) as def_value,dsc.description\nFROM pg_catalog.pg_attribute a\nINNER JOIN pg_catalog.pg_class c ON (a.attrelid=c.oid)\nLEFT OUTER JOIN pg_catalog.pg_attrdef ad ON (a.attrelid=ad.adrelid AND a.attnum = ad.adnum)\nLEFT OUTER JOIN pg_catalog.pg_description dsc ON (c.oid=dsc.objoid AND a.attnum = dsc.objsubid)\nWHERE NOT a.attisdropped AND c.relkind not in ('i','I','c') AND c.oid=?\nORDER BY a.attnum", ("TRADES",)),
    ("SELECT c.oid,c.*,t.relname as tabrelname,rt.relnamespace as refnamespace,d.description, case when c.contype='c' then \"substring\"(pg_get_constraintdef(c.oid), 7) else null end consrc_copy\nFROM pg_catalog.pg_constraint c\nINNER JOIN pg_catalog.pg_class t ON t.oid=c.conrelid\nLEFT OUTER JOIN pg_catalog.pg_class rt ON rt.oid=c.confrelid\nLEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=c.oid AND d.objsubid=0 AND d.classoid='pg_constraint'::regclass\nWHERE c.conrelid=?\nORDER BY c.oid", ("TRADES",)),
    ("SELECT i.*,i.indkey as keys,c.relname,c.relnamespace,c.relam,c.reltablespace,tc.relname as tabrelname,dsc.description,pg_catalog.pg_get_expr(i.indpred, i.indrelid) as pred_expr,pg_catalog.pg_get_expr(i.indexprs, i.indrelid, true) as expr,pg_catalog.pg_relation_size(i.indexrelid) as index_rel_size,pg_catalog.pg_stat_get_numscans(i.indexrelid) as index_num_scans FROM pg_catalog.pg_index i\nINNER JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid\nINNER JOIN pg_catalog.pg_class tc ON tc.oid=i.indrelid\nLEFT OUTER JOIN pg_catalog.pg_description dsc ON i.indexrelid=dsc.objoid\nWHERE i.indrelid=? ORDER BY tc.relname, c.relname", ("TRADES",)),
    ("SELECT i.inhrelid relid, pc.relnamespace parent_ns, pc.oid parent_oid, i.inhseqno\nFROM pg_catalog.pg_inherits i, pg_class rc, pg_class pc\nWHERE rc.oid=i.inhrelid AND rc.relnamespace=? AND pc.oid=i.inhparent", ("PUBLIC",)),
    ("SELECT oid,relkind,reltype FROM pg_catalog.pg_class WHERE relnamespace=? AND relname=?\nUNION ALL\nSELECT oid,'c',oid FROM pg_catalog.pg_type WHERE typnamespace=? AND typname=?", ("PUBLIC", "trades", "PUBLIC", "trades")),
    ("SELECT p.oid as poid,p.*,pg_catalog.pg_get_expr(p.proargdefaults, 0) as arg_defaults,d.description\nFROM pg_catalog.pg_proc p\nLEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=p.oid and d.classoid='pg_proc'::regclass \nWHERE p.pronamespace=?\nORDER BY p.proname", ("PUBLIC",)),
    ("SELECT a.oid,a.*,pd.description FROM pg_catalog.pg_roles a \nleft join pg_catalog.pg_shdescription pd on a.oid = pd.objoid\nORDER BY a.rolname", ()),
    ("SELECT t.oid,t.*,pg_tablespace_location(t.oid) loc\nFROM pg_catalog.pg_tablespace t \nORDER BY t.oid", ()),
    ("SELECT am.oid,am.* FROM pg_catalog.pg_am am \nORDER BY am.oid", ()),
    ("SELECT c.contoencoding as encid,pg_catalog.pg_encoding_to_char(c.contoencoding) as encname\nFROM pg_catalog.pg_conversion c\nGROUP BY c.contoencoding\nORDER BY 2\n", ()),
    ("SELECT l.oid,l.* FROM pg_catalog.pg_language l \nORDER BY l.oid", ()),
    ("SELECT db.datname,pg_database_size(db.oid) FROM pg_catalog.pg_database db ", ()),
    ("select c.oid,pg_catalog.pg_total_relation_size(c.oid) as total_rel_size,pg_catalog.pg_relation_size(c.oid) as rel_size\nFROM pg_class c\nWHERE c.relnamespace=?", ("PUBLIC",)),
    ("SELECT x.oid,x.* FROM pg_catalog.pg_trigger x WHERE tgrelid=?", ("TRADES",)),
    ("SELECT * FROM pg_catalog.pg_enum", ()),
    ("SHOW search_path", ()),
    ("select string_agg(word, ',') from pg_catalog.pg_get_keywords() where word <> ALL ('{a,abs,select,zone}'::text[])", ()),
    ("select string_agg(word, ',') from pg_catalog.pg_get_keywords() where word <> ALL ('{a,abs,select,zone}')", ()),
    # JDBC: getTables, getColumns (shortened), the type of a number it does not know
    ("SELECT NULL AS TABLE_CAT, n.nspname AS TABLE_SCHEM, c.relname AS TABLE_NAME, CASE n.nspname ~ '^pg_' OR n.nspname = 'information_schema' WHEN true THEN 'SYSTEM TABLE' ELSE CASE c.relkind WHEN 'r' THEN 'TABLE' WHEN 'v' THEN 'VIEW' ELSE NULL END END AS TABLE_TYPE, d.description AS REMARKS FROM pg_catalog.pg_namespace n, pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_description d ON (c.oid = d.objoid AND d.objsubid = 0 and d.classoid = 'pg_class'::regclass) WHERE c.relnamespace = n.oid AND n.nspname LIKE 'public' ORDER BY TABLE_TYPE,TABLE_SCHEM,TABLE_NAME", ()),
    ("SELECT n.nspname = ANY(current_schemas(true)), n.nspname, t.typname FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON t.typnamespace = n.oid WHERE t.oid = ?", ("I1016",)),
]


def test_dbeaver_questions(pg):
    known = {"PUBLIC": pg.q("SELECT oid FROM pg_namespace WHERE nspname = 'public'")[0][0], "TRADES": pg.q("SELECT oid FROM pg_class WHERE relname = 'trades'")[0][0], "I1016": "1016"}
    failed, got = [], {}
    for sql, params in DBEAVER:
        n = iter(range(1, 9))
        asked = re.sub(r"\?", lambda _: f"${next(n)}", sql)
        vals = [known.get(p, p).encode() for p in params]
        try:
            got[sql] = pg.x(asked, vals, [20 if p in known else 1043 for p in params], most=0)
        except PgError as e:
            failed.append(f"{e}\n    {sql}")
    assert not failed, "\n".join(failed)

    def rows(start):
        cols, r, _ = next(v for k, v in got.items() if k.startswith(start))
        return [{c[0]: None if x is None else x.decode() for c, x in reversed(list(zip(cols, row)))} for row in r]

    t = [r for r in rows("SELECT c.oid,c.*,d.description,pg_catalog") if r["relname"] == "trades"]
    assert len(t) == 1 and t[0]["oid"] == known["TRADES"] and t[0]["relkind"] == "r" and float(t[0]["reltuples"]) == 3000
    a = rows("SELECT c.relname,a.*")
    assert [r["attname"] for r in a] == ["ts", "id", "small", "price", "ratio", "ok", "day", "name"]
    assert a[0]["attnotnull"] == "t" and a[1]["attnotnull"] == "f" and a[3]["atttypid"] == "1700"
    assert rows("SELECT db.datname,pg_d")[0]["datname"] == "speedydb"
    words = rows("select string_agg(word, ',') from pg_catalog.pg_get_keywords() where word <> ALL ('{a,abs,select,zone}')")[0]
    words = next(iter(words.values())).split(",")
    assert "qualify" in words and "select" not in words and "zone" not in words


def test_decimals_stay_exact_in_pieces(pg):
    sql = "SELECT CAST(12345678901234567.89 AS DECIMAL(20,2)) AS x, NULL AS y FROM generate_series(1, 3)"
    whole = pg.x(sql)[1]
    assert whole[0] == [b"12345678901234567.89", None] and pg.x(sql, most=2, portal="C_9")[1] == whole[:2]


def test_dbeaver_grid_edits(pg):
    """Changing, adding and deleting a row in DBeaver's grid: every old value is compared, NULLs with IS NULL."""
    pg.q("CREATE TABLE grid (time TIMESTAMP NOT NULL, sensor TEXT, value DOUBLE, ok BOOLEAN, price DECIMAL(10,2)) WITH (time = 'time')")
    add = "INSERT INTO public.grid (\"time\", sensor, value, ok, price) VALUES($1, $2, $3, $4, $5)"
    types = (0, 1043, 701, 16, 1700)
    assert pg.x(add, (b"2026-01-01 10:00:00+05:30"[:19], b"a", b"21.5", b"t", b"1.50"), types)[2] == "INSERT 0 1"
    assert pg.x(add, (b"2026-01-01 10:02:00", b"c", None, b"t", None), types)[2] == "INSERT 0 1"
    old = "WHERE \"time\"=$2 AND sensor=$3 AND value{} AND ok=$4 AND price{}"
    _, _, tag = pg.x("UPDATE public.grid\n\tSET value=$1\n\t" + old.format(" IS NULL", " IS NULL"),
                     (b"20.5", b"2026-01-01 10:02:00", b"c", b"t"), (701, 0, 1043, 16))
    assert tag == "UPDATE 1"
    _, _, tag = pg.x("UPDATE public.grid\n\tSET price=$1\n\t" + old.format("=$5", "=$6"),
                     (b"9.99", b"2026-01-01 10:00:00", b"a", b"t", b"21.5", b"1.50"), (1700, 0, 1043, 16, 701, 1700))
    assert tag == "UPDATE 1"
    assert pg.q("SELECT sensor, value, price FROM grid ORDER BY time") == [["a", "21.5", "9.99"], ["c", "20.5", None]]
    _, _, tag = pg.x("DELETE FROM public.grid\n\tWHERE \"time\"=$1 AND sensor=$2 AND value=$3 AND ok=$4 AND price IS NULL",
                     (b"2026-01-01 10:02:00", b"c", b"20.5", b"t"), (0, 1043, 701, 16))
    assert tag == "DELETE 1" and pg.q("SELECT sensor FROM grid") == [["a"]]
    # its sort, filter and row count
    assert pg.q("SELECT * FROM public.trades t WHERE name LIKE '%99%' ORDER BY t.price DESC LIMIT 1")[0][1] == "2999"
    assert pg.q("select count(*) from ( SELECT * FROM trades ) dbvrcnt") == [["3000"]]


def test_nothing_accepted_and_ignored(pg):
    """A rule or row lock is kept or refused, never accepted and forgotten."""
    pg.q("CREATE TABLE ruled (id BIGINT PRIMARY KEY, code TEXT UNIQUE, n BIGINT DEFAULT 5 CHECK (n > 0), at TIMESTAMP)")
    pg.q("INSERT INTO ruled (id, code) VALUES (1, 'a')")
    for sql, state in (("INSERT INTO ruled (id) VALUES (1)", "23505"), ("INSERT INTO ruled (id, code) VALUES (2, 'a')", "23505"),
                       ("INSERT INTO ruled (code) VALUES ('b')", "23502"), ("INSERT INTO ruled (id, n) VALUES (2, 0)", "23514")):
        with pytest.raises(PgError, match=state):
            pg.q(sql)
    assert pg.q("SELECT id, code, n FROM ruled") == [["1", "a", "5"]]
    pg.q("DROP TABLE ruled")
    # a column table (WITH ..) and a temporary one keep no such rules
    for sql in ("CREATE TABLE ruled (at TIMESTAMP NOT NULL, id BIGINT PRIMARY KEY) WITH (time = 'at')", "CREATE TEMPORARY TABLE ruled (id BIGINT PRIMARY KEY)",
                "CREATE TABLE ruled (id BIGINT PRIMARY KEY, t BIGINT REFERENCES trades(id))"):
        with pytest.raises(PgError, match="keeps no|not enforced yet|not supported yet|no application table"):
            pg.q(sql)
    with pytest.raises(PgError):
        pg.q("SELECT * FROM ruled")
    for lock in ("FOR UPDATE", "FOR SHARE"):
        with pytest.raises(PgError, match="row locks"):
            pg.q(f"SELECT * FROM trades WHERE id = 1 {lock}")
    pg.q("CREATE TABLE plain_rules (at TIMESTAMP NOT NULL, id BIGINT NULL)")
