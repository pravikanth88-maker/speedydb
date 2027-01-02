"""Users and rights, backup and restore, and the standby server, on real servers (A5, A6)."""

import json
import os
import random
import re
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request

import pytest

from spdb_testutil import find_binary
from test_pgwire import Pg

psycopg = pytest.importorskip("psycopg")
BIN = find_binary()
pytestmark = pytest.mark.skipif(BIN is None, reason="speedydb binary not built (cargo build --release)")


class Server:
    def __init__(self, data, *args, tokens=None, **env):
        with socket.socket() as a, socket.socket() as b:
            a.bind(("127.0.0.1", 0))
            b.bind(("127.0.0.1", 0))
            self.http, self.pg = a.getsockname()[1], b.getsockname()[1]
        self.data, self.log = data, str(data) + ".log"
        self.tokens = tokens or data / "speedydb.tokens"
        cmd = [BIN, "serve", "--data-dir", str(data), "--http", f"127.0.0.1:{self.http}", "--pg-port", str(self.pg), "--token-file", str(self.tokens), *args]
        with open(self.log, "a") as f:
            self.p = subprocess.Popen(cmd, stdout=f, stderr=f, env={**os.environ, **env})
        for _ in range(300):
            try:
                socket.create_connection(("127.0.0.1", self.pg), timeout=1).close()
                break
            except OSError:
                assert self.p.poll() is None, open(self.log).read()
                time.sleep(0.05)
        self.admin = dict(x.split()[:2] for x in open(self.tokens) if x.strip() and not x.startswith("#"))["admin"]

    def connect(self, user="boss", password=None, **kw):
        return psycopg.connect(host="127.0.0.1", port=self.pg, user=user, password=password or self.admin, dbname="speedydb", autocommit=True, **kw)

    def call(self, path, method="POST", body=b""):
        r = urllib.request.Request(f"http://127.0.0.1:{self.http}{path}", data=body if method == "POST" else None, method=method, headers={"Authorization": f"Bearer {self.admin}"})
        return urllib.request.urlopen(r, timeout=60).read()

    def kill(self):
        self.p.kill()
        self.p.wait(20)


@pytest.fixture()
def start(tmp_path):
    all_ = []

    def go(name, *args, **env):
        all_.append(Server(tmp_path / name, *args, **env))
        return all_[-1]

    yield go
    for s in all_:
        s.p.kill()
        s.p.wait(20)


def run(*args, **env):
    return subprocess.run([BIN, *map(str, args)], capture_output=True, text=True, env={**os.environ, **env}, timeout=60)


def test_rights_hold_on_every_way_in(start):
    s = start("a", SPEEDYDB_AUDIT="all")
    a = s.connect()
    a.execute("CREATE TABLE secret (id INT PRIMARY KEY, x TEXT)")
    a.execute("INSERT INTO secret VALUES (1, 'hidden')")
    a.execute("CREATE TABLE shown (id INT PRIMARY KEY, x TEXT)")
    a.execute("INSERT INTO shown VALUES (1, 'a'), (2, 'b')")
    a.execute("CREATE TABLE ticks (ts TIMESTAMP NOT NULL, v DOUBLE) WITH (time = 'ts')")
    a.execute("CREATE USER ann WITH PASSWORD 'pw-of-ann'")
    a.execute("GRANT SELECT ON shown TO ann")
    with pytest.raises(psycopg.OperationalError):
        s.connect("ann", "wrong")
    ann = s.connect("ann", "pw-of-ann")
    assert ann.execute("WITH c AS (SELECT * FROM shown) SELECT count(*) FROM c").fetchone() == (2,)
    refused = psycopg.errors.InsufficientPrivilege
    for q in (
        "SELECT * FROM secret",
        "SELECT * FROM public.secret",
        'SELECT * FROM "secret"',
        "SELECT (SELECT max(x) FROM secret) FROM shown",
        "WITH secret AS (SELECT * FROM secret) SELECT * FROM secret",
        "WITH c AS (SELECT * FROM secret) SELECT * FROM c",
        "EXPLAIN SELECT * FROM secret",
        "EXPLAIN ANALYZE SELECT * FROM secret",
        "SELECT * FROM rowids.secret",
        "SELECT id FROM shown UNION ALL SELECT id FROM secret",
        "SELECT * FROM shown FOR UPDATE",
        "INSERT INTO shown SELECT * FROM secret",
        "INSERT INTO shown VALUES (3, 'c')",
        "UPDATE shown SET x = 'z'",
        "DELETE FROM shown",
        "SELECT avg(v) FROM ticks SAMPLE BY 1h",
        "SELECT * FROM ticks",
        "CREATE TABLE mine (id INT PRIMARY KEY)",
        "DROP TABLE shown",
        "TRUNCATE shown",
        "GRANT ALL ON secret TO ann",
        "CREATE USER eve PASSWORD 'x'",
    ):
        with pytest.raises(refused):
            ann.execute(q)
    # read in pieces, the way drivers do with a fetch size
    for name in ("", "p"):
        pg = ann.pgconn
        pg.send_query_params(b"SELECT * FROM secret", [])
        while r := pg.get_result():
            assert r.status != psycopg.pq.ExecStatus.TUPLES_OK, name
    # through a role, taken back, and gone with the table
    a.execute("CREATE ROLE staff")
    a.execute("GRANT SELECT, INSERT ON secret TO staff")
    a.execute("GRANT staff TO ann")
    assert ann.execute("SELECT x FROM secret").fetchone() == ("hidden",)
    a.execute("ALTER TABLE secret RENAME TO moved")
    assert ann.execute("SELECT x FROM moved").fetchone() == ("hidden",)
    a.execute("DROP TABLE moved")
    a.execute("CREATE TABLE moved (id INT PRIMARY KEY)")
    with pytest.raises(refused):
        ann.execute("SELECT * FROM moved")
    a.execute("REVOKE staff FROM ann")
    with pytest.raises(psycopg.errors.Error, match="not inside a transaction"), a.transaction():
        a.execute("GRANT SELECT ON moved TO ann")
    # nothing accepted and ignored: a block that would have to run SQL
    for q in ("DO $$ BEGIN INSERT INTO not_there VALUES (9, 'q'); END $$", "CREATE FUNCTION f() RETURNS SETOF INT LANGUAGE sql AS 'SELECT 1'"):
        with pytest.raises(psycopg.errors.Error):
            a.execute(q)
    audit = "".join(open(p, encoding="utf-8").read() for p in (s.data / "audit").iterdir())
    assert "denied" in audit and "login_failed" in audit and "pw-of-ann" not in audit and "hidden" not in audit
    s.kill()
    s = start("a")
    assert s.connect("ann", "pw-of-ann").execute("SELECT count(*) FROM shown").fetchone() == (2,)


def test_owners_and_what_others_see(start):
    s = start("a")
    a = s.connect()
    refused = psycopg.errors.InsufficientPrivilege
    for u in ("ann", "bob"):
        a.execute(f"CREATE USER {u} PASSWORD 'pw-of-{u}'")
    a.execute("CREATE TABLE secret (id INT PRIMARY KEY, x TEXT)")
    a.execute("INSERT INTO secret VALUES (1, 'hidden')")
    a.execute("CREATE INDEX secret_x ON secret (x)")
    a.execute("CREATE TABLE shown (id INT PRIMARY KEY, x TEXT)")
    a.execute("CREATE TABLE ticks (ts TIMESTAMP NOT NULL, v DOUBLE) WITH (time = 'ts')")
    a.execute("GRANT SELECT, UPDATE ON shown TO ann")
    a.execute("GRANT SELECT ON secret TO bob")
    ann, bob = s.connect("ann", "pw-of-ann"), s.connect("bob", "pw-of-bob")

    def no(c, *qs):
        for q in qs:
            with pytest.raises(refused):
                c.execute(q)

    # an alias, a quoted name and a table read twice do not get around the rights
    no(bob, "UPDATE secret AS s SET x = 'z'", "UPDATE secret s SET x = 'z'", "DELETE FROM secret AS s", "TABLE ticks", "LOCK TABLE secret", "CREATE TABLE secret2 AS SELECT * FROM secret")
    no(ann, 'SELECT * FROM public."secret" x', "SHOW COLUMNS FROM secret")
    no(ann, "CREATE TABLE mine (id INT PRIMARY KEY)", "CREATE TEMP TABLE t (id INT)", "DROP INDEX secret_x", "ALTER INDEX secret_x RENAME TO y", "ALTER TABLE shown ADD COLUMN y INT", "ALTER TABLE shown OWNER TO ann")
    # rights on nothing, or on one of several, are not given in silence
    for q in ("GRANT SELECT ON not_there TO ann", "GRANT SELECT ON shown, not_there TO bob", "GRANT SELECT ON shown TO nobody", "REVOKE USAGE ON SCHEMA public FROM ann"):
        with pytest.raises(psycopg.errors.Error):
            a.execute(q)
    a.execute("GRANT SELECT ON shown, ticks TO bob")
    assert bob.execute("SELECT count(*) FROM ticks").fetchone() == (0,)
    assert bob.execute("SELECT count(*) FROM shown").fetchone() == (0,)
    # a user sees the tables they have a right on, and no more
    names = lambda c: [r[0] for r in c.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1")]
    assert names(ann) == ["shown"] and names(bob) == ["secret", "shown", "ticks"] and names(a) == ["secret", "shown", "ticks"]
    assert ann.execute("SELECT count(*) FROM pg_class WHERE relname LIKE 'secret%'").fetchone() == (0,)
    assert "secret" not in str(ann.execute("SHOW TABLES").fetchall())
    for q in ("SELECT t.table_name FROM information_schema.tables t, shown", "EXPLAIN SELECT * FROM information_schema.tables t, shown"):
        with pytest.raises(psycopg.errors.Error):
            ann.execute(q)
    for t, p, want in (("secret", "SELECT", False), ("shown", "UPDATE", True), ("shown", "DELETE", False)):
        assert ann.execute("SELECT has_table_privilege(%s, %s)", (t, p)).fetchone() == (want,)
    # tables of their own
    a.execute("GRANT USAGE, CREATE ON SCHEMA public TO ann")
    ann.execute("CREATE TABLE mine (id SERIAL PRIMARY KEY, x TEXT)")
    with ann.transaction():
        ann.execute("CREATE TABLE also (id INT PRIMARY KEY, m INT REFERENCES mine (id))")
        ann.execute("ALTER TABLE also RENAME TO also2")
        ann.execute("INSERT INTO mine (x) VALUES ('a')")
        ann.execute("INSERT INTO also2 VALUES (1, 1)")
    ann.execute("CREATE TABLE times (ts TIMESTAMP NOT NULL, v DOUBLE) WITH (time = 'ts')")
    ann.execute("INSERT INTO times VALUES ('2026-05-01 00:00:00', 1)")
    ann.execute("CREATE INDEX mine_x ON mine (x); ALTER TABLE mine ADD COLUMN y INT; ALTER INDEX mine_x RENAME TO mine_z")
    ann.execute("DROP INDEX mine_z")
    no(ann, "CREATE TABLE peek (id INT PRIMARY KEY, s INT REFERENCES secret (id))", "ALTER TABLE mine ADD FOREIGN KEY (y) REFERENCES secret (id)", "GRANT SELECT ON secret TO ann", "GRANT CREATE ON SCHEMA public TO bob", "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql AS 'BEGIN RETURN 1; END'", "ALTER USER bob PASSWORD 'x'", "ALTER USER ann SUPERUSER", "ALTER TABLE mine OWNER TO bob")
    no(bob, "SELECT * FROM mine", "DROP TABLE mine", "SELECT * FROM times", "DROP TABLE times", "TRUNCATE mine", "GRANT SELECT ON mine TO bob")
    # (names in capitals are other names)
    with pytest.raises(psycopg.errors.Error):
        ann.execute('CREATE TABLE "Secret" (id INT PRIMARY KEY)')
        ann.execute("SELECT * FROM secret")
    ann.execute("GRANT SELECT ON mine TO bob")
    assert bob.execute("SELECT x FROM mine").fetchone() == ("a",)
    assert bob.execute("SELECT tableowner FROM pg_tables WHERE tablename = 'mine'").fetchone() == ("ann",)
    with pytest.raises(psycopg.errors.Error, match="depend on it"):
        a.execute("DROP USER ann")
    a.execute("ALTER TABLE mine OWNER TO bob")
    a.execute("ALTER TABLE ticks OWNER TO bob")
    no(ann, "SELECT * FROM mine")
    ann.execute("TRUNCATE also2")
    bob.execute("ALTER TABLE mine DROP COLUMN x")
    bob.execute("DROP TABLE ticks")
    a.execute("CREATE TABLE ticks (ts TIMESTAMP NOT NULL, v DOUBLE) WITH (time = 'ts')")
    no(bob, "SELECT * FROM ticks")
    ann.execute("ALTER USER ann PASSWORD 'another'")
    s.kill()
    s = start("a")
    ann = s.connect("ann", "another")
    ann.execute("DROP TABLE also2")
    ann.execute("DROP TABLE times")
    no(ann, "DROP TABLE mine")


def test_login_does_not_tell_who_exists(start):
    s = start("a")
    a = s.connect()
    a.execute("CREATE USER ann PASSWORD 'pw-of-ann'")
    a.execute("CREATE USER closed PASSWORD 'pw' NOLOGIN")

    def asked(user):
        """What the server says to a name before it knows more: kind, salt, rounds, and to a wrong proof."""
        with socket.create_connection(("127.0.0.1", s.pg), timeout=10) as c:
            f = c.makefile("rb")

            def msg():
                k, n = f.read(1), int.from_bytes(f.read(4), "big")
                return k, f.read(n - 4)

            body = (196608).to_bytes(4, "big") + b"user\0" + user.encode() + b"\0\0"
            c.sendall((len(body) + 4).to_bytes(4, "big") + body)
            first = msg()
            send = lambda b: c.sendall(b"p" + (len(b) + 4).to_bytes(4, "big") + b)
            hello = b"n,,n=,r=abcdefgh"
            send(b"SCRAM-SHA-256\0" + len(hello).to_bytes(4, "big") + hello)
            k, m = msg()
            parts = dict(p.split("=", 1) for p in m[4:].decode().split(","))
            send(f"c=biws,r={parts['r']},p={'A' * 43}=".encode())
            return first, k, len(parts["s"]), parts["s"], parts["i"], msg()

    real, unknown, again, closed = asked("ann"), asked("nobody"), asked("nobody"), asked("closed")
    for x in (unknown, closed):
        assert (x[:3], x[4:]) == (real[:3], real[4:])
    assert unknown[3] == again[3] != real[3]
    with pytest.raises(psycopg.OperationalError, match="not permitted to log in"):
        s.connect("closed", "pw")
    s.connect("ann", "pw-of-ann")
    with pytest.raises(psycopg.OperationalError):
        s.connect("ann", s.admin)


def test_backup_while_writing_and_a_moment(start, tmp_path):
    s = start("a")
    a = s.connect()
    a.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)")
    a.execute("INSERT INTO t VALUES (1, 100), (2, 100)")
    stop = threading.Event()

    def moves():
        with s.connect() as c:
            while not stop.is_set():
                with c.transaction():
                    c.execute("UPDATE t SET n = n - 1 WHERE id = 1")
                    c.execute("UPDATE t SET n = n + 1 WHERE id = 2")

    w = threading.Thread(target=moves)
    w.start()
    try:
        for i in range(5):
            s.call(f"/backup?to={(tmp_path / f'b{i}').as_posix()}")
    finally:
        stop.set()
        w.join()
    for i in range(5):
        assert run("backup-check", tmp_path / f"b{i}").returncode == 0
        assert run("restore", tmp_path / f"b{i}", tmp_path / f"r{i}").returncode == 0
    r = start("r4")
    assert r.connect().execute("SELECT count(*), sum(n) FROM t").fetchone() == (2, 200)
    # a moment between two changes
    a.execute("INSERT INTO t VALUES (3, 0)")
    time.sleep(1.2)
    at = time.strftime("%Y-%m-%d %H:%M:%SZ", time.gmtime())
    time.sleep(1.2)
    a.execute("DELETE FROM t")
    s.call(f"/backup?to={(tmp_path / 'm').as_posix()}")
    x = run("restore", tmp_path / "m", tmp_path / "rm", "--to", at)
    assert x.returncode == 0, x.stderr
    assert start("rm").connect().execute("SELECT count(*) FROM t").fetchone() == (3,)
    # what it cannot do is said: column tables do not go back to a moment
    a.execute("CREATE TABLE ticks (ts TIMESTAMP NOT NULL, v DOUBLE) WITH (time = 'ts')")
    s.call(f"/backup?to={(tmp_path / 'c').as_posix()}")
    x = run("restore", tmp_path / "c", tmp_path / "rc", "--to", at)
    assert x.returncode != 0 and "column tables" in x.stderr
    # damage and half a backup are found
    f = next(p for p in (tmp_path / "m" / "rows" / "wal").iterdir() if p.stat().st_size)
    f.write_bytes(f.read_bytes()[:-1])
    assert run("backup-check", tmp_path / "m").returncode != 0


def test_killed_during_a_backup(start, tmp_path):
    """A backup that was cut off never passes the check, one that passes is whole: both kinds of
    table as of one moment. SPEEDYDB_BACKUP_KILLS rounds (default 5)."""
    s = start("a")
    a = s.connect()
    a.execute("CREATE TABLE app (id INT PRIMARY KEY, x TEXT)")
    a.execute("CREATE TABLE ticks (ts TIMESTAMP NOT NULL, id INT) WITH (time = 'ts')")
    a.execute("INSERT INTO ticks SELECT TIMESTAMP '2020-01-01 00:00:00' + i * INTERVAL '1 second', -1 FROM generate_series(1, 200000) AS g(i)")
    t0 = time.time()
    s.call(f"/backup?to={(tmp_path / 'first').as_posix()}")
    takes, whole, cut, n = time.time() - t0, 0, 0, 0
    for i in range(int(os.environ.get("SPEEDYDB_BACKUP_KILLS", 5))):
        stop, dest = threading.Event(), tmp_path / f"k{i}"

        def writes(n=n):
            try:
                with s.connect() as c:
                    while not stop.is_set():
                        n += 1
                        with c.transaction():
                            c.execute("INSERT INTO app VALUES (%s, 'x')", (n,))
                            c.execute("INSERT INTO ticks VALUES ('2026-01-01 00:00:00', %s)", (n,))
            except psycopg.Error:
                pass

        def backs_up():
            try:
                s.call(f"/backup?to={dest.as_posix()}")
            except OSError:
                pass

        w, b = threading.Thread(target=writes), threading.Thread(target=backs_up)
        w.start()
        time.sleep(0.2)
        b.start()
        time.sleep(random.random() * takes * 1.5 + 0.02)
        s.kill()
        stop.set()
        w.join()
        b.join()
        for left in tmp_path.glob(f"k{i}.unfinished-*"):
            # (killed between the last byte of the manifest and the new name it may be whole)
            cut += run("backup-check", left).returncode != 0
        if dest.exists():
            whole += 1
            assert run("backup-check", dest).returncode == 0
            assert run("restore", dest, tmp_path / f"kr{i}").returncode == 0
            r = start(f"kr{i}")
            got = r.connect()
            in_app = got.execute("SELECT count(*), max(id) FROM app").fetchone()
            assert in_app == got.execute("SELECT count(*), max(id) FROM ticks WHERE id > 0").fetchone()
            assert got.execute("SELECT count(*) FROM ticks WHERE id < 0").fetchone() == (200000,)
            r.kill()
        s = start("a")
        n = s.connect().execute("SELECT coalesce(max(id), 0) FROM app").fetchone()[0]
        assert s.connect().execute("SELECT count(*) FROM ticks WHERE id > 0").fetchone() == (n,)
    print(f"{whole} backups whole, {cut} cut off")
    assert whole + cut


def test_audit_of_reading_in_pieces_and_mcp(start):
    s = start("a", SPEEDYDB_AUDIT="all")
    a = s.connect()
    a.execute("CREATE TABLE t (id INT PRIMARY KEY)")
    a.execute("INSERT INTO t VALUES (1), (2), (3)")
    a.execute("CREATE USER ann PASSWORD 'pw-of-ann'")
    ann = s.connect("ann", "pw-of-ann")
    lines = lambda: [json.loads(x) for p in (s.data / "audit").iterdir() for x in open(p, encoding="utf-8")]
    n = len(lines())
    c = Pg(s.pg, s.admin)
    c.x("SELECT id FROM t", most=2)
    assert [(x["kind"], x["tables"], x["result"]) for x in lines()[n:]] == [("read", ["t"], "ok")]
    n = len(lines())
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "query", "arguments": {"sql": "SELECT count(*) FROM t"}}}).encode()
    r = urllib.request.Request(f"http://127.0.0.1:{s.http}/mcp", data=body, headers={"Authorization": f"Bearer {s.admin}", "Content-Type": "application/json", "Accept": "application/json, text/event-stream"})
    assert b"3" in urllib.request.urlopen(r, timeout=30).read()
    assert [(x["addr"], x["tables"]) for x in lines()[n:]] == [("mcp", ["t"])]
    n = len(lines())
    a.execute("/* x */ BEGIN; INSERT INTO t VALUES (4); CREATE TABLE u (id INT PRIMARY KEY); COMMIT")
    assert [x["kind"] for x in lines()[n:] if x["kind"] != "read"] == ["write", "ddl"]
    n = len(lines())
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        ann.execute("SELECT * FROM t WHERE id = %s", (1,))
    assert [(x["user"], x["kind"]) for x in lines()[n:]] == [("ann", "denied")]


def test_standby_takes_over(start, tmp_path):
    main = start("main", SPEEDYDB_SYNC_STANDBY="on")
    c = main.connect()
    c.execute("SET application_name = 'x'")
    # nobody confirms yet: said, not hidden
    with pytest.raises(psycopg.errors.Error, match="not confirmed by the standby"):
        c.execute("CREATE TABLE t (id INT PRIMARY KEY)")
    main.call(f"/backup?to={(tmp_path / 'b').as_posix()}")
    assert run("restore", tmp_path / "b", tmp_path / "second").returncode == 0
    second = start("second", "--standby-of", f"127.0.0.1:{main.http}", tokens=main.tokens)
    sure = []

    def write(k):
        try:
            with main.connect() as w:
                for i in range(10_000):
                    w.execute(f"INSERT INTO t VALUES ({k * 100_000 + i})")
                    sure.append(k * 100_000 + i)
        except psycopg.Error:
            pass

    ts = [threading.Thread(target=write, args=(k,)) for k in range(3)]
    [t.start() for t in ts]
    time.sleep(3)
    r = second.connect()
    for q in ("INSERT INTO t VALUES (-1)", "BEGIN; INSERT INTO t VALUES (-1); COMMIT", "/* x */ DELETE FROM t", "CREATE TABLE u (id INT PRIMARY KEY)", "WITH a AS (SELECT 1) INSERT INTO t SELECT -1"):
        with pytest.raises(psycopg.errors.Error):
            r.execute(q)
        r = second.connect()
    main.kill()
    [t.join() for t in ts]
    second.kill()
    assert len(sure) > 20
    assert run("promote", tmp_path / "second").returncode == 0
    new = start("second", tokens=main.tokens)
    n = new.connect()
    there = {x[0] for x in n.execute("SELECT id FROM t").fetchall()}
    assert set(sure) <= there, "a confirmed row is lost"
    n.execute("INSERT INTO t VALUES (-7)")
    # the old main server comes back: once it hears of the new one, it takes no more writes
    old = start("main", SPEEDYDB_SYNC_STANDBY="off")
    with pytest.raises(urllib.error.HTTPError, match="409"):
        old.call("/repl/wal?from_lsn=0&epoch=2", "GET")
    with pytest.raises(psycopg.errors.Error, match="standby"):
        old.connect().execute("INSERT INTO t VALUES (-8)")


def test_standby_does_not_skip(start):
    """An empty standby of a server whose older log is gone must stop, not go on with a hole."""
    main = start("main", SPEEDYDB_ROWS_CHECKPOINT_MB="0")
    c = main.connect()
    c.execute("CREATE TABLE t (id INT PRIMARY KEY)")
    for i in range(20):
        c.execute(f"INSERT INTO t VALUES ({i})")
    time.sleep(2)
    second = start("second", "--standby-of", f"127.0.0.1:{main.http}", tokens=main.tokens)
    c.execute("INSERT INTO t VALUES (100)")
    time.sleep(2)
    log = open(second.log).read()
    try:
        n = second.connect().execute("SELECT count(*) FROM t").fetchone()[0]
    except psycopg.Error:
        n = None
    assert n in (None, 21) and (n == 21 or "new backup" in log), (n, re.sub(r"\S{20,}", "..", log)[-600:])
