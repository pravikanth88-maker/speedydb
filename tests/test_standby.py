"""The standby with column tables, over TLS, from an empty directory; taking over and back (A6)."""

import time

import pytest

psycopg = pytest.importorskip("psycopg")

from test_rights_standby import Server, pytestmark, run, start  # noqa: F401


def until(f, want, secs=20):
    end = time.time() + secs
    while True:
        try:
            got = f()
        except psycopg.Error as e:
            got = e
        if got == want:
            return
        assert time.time() < end, f"still {got!r}, not {want!r}"
        time.sleep(0.05)


def ask(s, sql):
    with s.connect() as c:
        return c.execute(sql).fetchall()


def follow(start, main, name, *more, **env):
    cert = main.tokens.parent / "speedydb-cert.pem"
    tls = ("--standby-cert", str(cert)) if cert.exists() else ()
    return start(name, "--standby-of", f"127.0.0.1:{main.http}", *tls, *more, tokens=main.tokens, **env)


def test_everything_follows(start, tmp_path):
    main = start("main", "--allow-remote", SPEEDYDB_SYNC_STANDBY="on")
    m = main.connect()

    # nobody follows yet: changes are made, and it is said that they are not confirmed
    def alone(sql):
        with pytest.raises(psycopg.Error, match="not confirmed by the standby"):
            m.execute(sql)

    alone("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    # the certificate must be this one
    other = start("other", "--allow-remote")
    with pytest.raises(AssertionError, match="certificate"):
        start("bad", "--standby-of", f"127.0.0.1:{main.http}", "--standby-cert", str(other.tokens.parent / "speedydb-cert.pem"), tokens=main.tokens)
    s = follow(start, main, "second")
    m.execute("CREATE TABLE ticks (ts TIMESTAMP NOT NULL, v DOUBLE, k TEXT) WITH (time = 'ts')")
    m.execute("INSERT INTO ticks VALUES ('2026-01-01 00:00:00', 1, 'a'), ('2026-01-02 00:00:00', 2, 'b')")
    m.execute("CREATE MATERIALIZED VIEW per AS SELECT k, sum(v) AS s FROM ticks GROUP BY k")
    m.execute("INSERT INTO ticks VALUES ('2026-01-03 00:00:00', 5, 'a')")
    m.execute("CREATE FUNCTION f(a INT) RETURNS INT LANGUAGE sql AS 'SELECT a + 1'")
    with m.transaction():
        m.execute("INSERT INTO t VALUES (1, 10)")
        m.execute("INSERT INTO ticks VALUES ('2026-01-04 00:00:00', 10, 'c')")
    until(lambda: ask(s, "SELECT count(*), sum(v) FROM ticks"), [(4, 18.0)])
    until(lambda: ask(s, "SELECT k, s FROM per ORDER BY k"), [("a", 6.0), ("b", 2.0), ("c", 10.0)])
    assert ask(s, "SELECT v, f(v) FROM t") == [(10, 11)]
    m.execute("DELETE FROM ticks WHERE k = 'b'")
    m.execute("UPDATE ticks SET v = 7 WHERE k = 'c'")
    until(lambda: ask(s, "SELECT count(*), sum(v) FROM ticks"), [(3, 13.0)])
    m.execute("CREATE TABLE more (ts TIMESTAMP NOT NULL, v DOUBLE) WITH (time = 'ts')")
    m.execute("INSERT INTO more VALUES ('2026-01-01 00:00:00', 1)")
    m.execute("ALTER TABLE more ADD COLUMN w INT")
    until(lambda: ask(s, "SELECT v, w FROM more"), [(1.0, None)])
    m.execute("DROP TABLE more")
    m.execute("CREATE TABLE more (ts TIMESTAMP NOT NULL, v DOUBLE) WITH (time = 'ts')")
    until(lambda: ask(s, "SELECT count(*) FROM more"), [(0,)])
    for q in ("INSERT INTO ticks VALUES ('2026-01-01 00:00:00', 1, 'z')", "DELETE FROM ticks", "DROP TABLE ticks", "INSERT INTO t VALUES (5, 5)"):
        with pytest.raises(psycopg.Error), s.connect() as r:
            r.execute(q)
    # the standby stops and comes back to a main server that went on; the main server restarts too
    s.kill()
    s = follow(start, main, "second")
    m.execute("INSERT INTO ticks VALUES ('2026-01-05 00:00:00', 100, 'd')")
    until(lambda: ask(s, "SELECT sum(v) FROM ticks"), [(113.0,)])
    until(lambda: ask(s, "SELECT s FROM per WHERE k = 'd'"), [(100.0,)])
    s.kill()
    main.kill()
    # taking over
    assert run("promote", tmp_path / "second").returncode == 0
    new = start("second", "--allow-remote", tokens=main.tokens)
    n = new.connect()
    assert n.execute("SELECT count(*), sum(v) FROM ticks").fetchall() == [(4, 113.0)]
    assert n.execute("SELECT s FROM per WHERE k = 'd'").fetchall() == [(100.0,)]
    with n.transaction():
        n.execute("INSERT INTO t VALUES (2, 20)")
        n.execute("INSERT INTO ticks VALUES ('2026-01-06 00:00:00', 1000, 'd')")
    # the old main server becomes the standby of the new one, though it has data
    (tmp_path / "main" / "REPLACED").write_bytes(b"")
    back = follow(start, new, "main")
    until(lambda: ask(back, "SELECT sum(v) FROM ticks"), [(1113.0,)])
    assert ask(back, "SELECT id FROM t ORDER BY id") == [(1,), (2,)]
    # and over again: numbers of transactions are never used twice
    new.kill()
    back.kill()
    assert run("promote", tmp_path / "main").returncode == 0
    third = start("main", "--allow-remote", tokens=main.tokens)
    k = third.connect()
    with k.transaction():
        k.execute("INSERT INTO t VALUES (3, 30)")
        k.execute("INSERT INTO ticks VALUES ('2026-01-07 00:00:00', 1, 'e')")
    third.kill()
    third = start("main", "--allow-remote", tokens=main.tokens)
    assert ask(third, "SELECT count(*), sum(v) FROM ticks") == [(6, 1114.0)]
    assert ask(third, "SELECT count(*) FROM t") == [(3,)]


def test_old_main_server_is_told(start, tmp_path):
    main = start("main", SPEEDYDB_SYNC_STANDBY="on")
    s = follow(start, main, "second")
    c = main.connect()
    c.execute("CREATE TABLE t (id INT PRIMARY KEY)")
    s.kill()
    assert run("promote", tmp_path / "second").returncode == 0
    # nobody asked the old one yet: nothing it takes is confirmed
    with pytest.raises(psycopg.Error, match="standby"):
        c.execute("INSERT INTO t VALUES (1)")
    start("second", tokens=main.tokens)
    until(lambda: (tmp_path / "main" / "REPLACED").exists(), True)
    with pytest.raises(psycopg.Error):
        main.connect().execute("INSERT INTO t VALUES (2)")
    main.kill()
    main = start("main")
    with pytest.raises(psycopg.Error):
        main.connect().execute("INSERT INTO t VALUES (3)")


def test_refused(start, tmp_path):
    main = start("main")
    own = start("own")
    own.connect().execute("CREATE TABLE mine (id INT PRIMARY KEY)")
    own.kill()
    with pytest.raises(AssertionError, match="a database of its own"):
        follow(start, main, "own")
    with pytest.raises(AssertionError, match="another computer"):
        start("far", "--standby-of", "192.0.2.1:9", tokens=main.tokens)
