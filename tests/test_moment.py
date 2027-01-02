"""REPEATABLE READ reads one moment of both kinds of table (A2)."""

from decimal import Decimal

import pytest

psycopg = pytest.importorskip("psycopg")

from test_rights_standby import start  # noqa: F401


def test_one_moment(start):  # noqa: F811
    s = start("a")
    a, w = s.connect(), s.connect()
    w.execute("CREATE TABLE r (id INT PRIMARY KEY)")
    w.execute("CREATE TABLE c (ts TIMESTAMP NOT NULL, id BIGINT) WITH (time = 'ts', value = 'id')")

    def both(i):
        with w.transaction():
            w.execute(f"INSERT INTO r VALUES ({i})")
            w.execute(f"INSERT INTO c VALUES ('2026-01-01 00:00:00', {i})")

    def look():
        n = a.execute("SELECT (SELECT count(*) FROM r), (SELECT count(*) FROM c)").fetchone()
        assert n == (a.execute("SELECT count(*) FROM r").fetchone()[0], a.execute("SELECT count(*) FROM c").fetchone()[0])
        return (*n, a.execute("SELECT sum(id) FROM c").fetchone()[0])

    both(1)
    for level in ("BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN; SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"):
        n = w.execute("SELECT max(id) FROM r").fetchone()[0]
        for q in level.split("; "):
            a.execute(q)
        both(n + 1)  # (before its first query: seen, as in PostgreSQL)
        was = look()
        assert was == (n + 1, n + 1, (n + 1) * (n + 2) // 2)
        both(n + 2)
        w.execute(f"DELETE FROM c WHERE id = {n}")
        w.execute(f"DELETE FROM r WHERE id = {n}")
        assert look() == was
        w.execute(f"INSERT INTO c VALUES ('2026-01-01 00:00:00', {n})")
        w.execute(f"INSERT INTO r VALUES ({n})")
        a.execute("COMMIT")
        assert look()[:2] == (n + 2, n + 2)
    # read committed sees each statement's moment
    n = w.execute("SELECT max(id) FROM r").fetchone()[0]
    a.execute("BEGIN")
    assert look()[:2] == (n, n)
    both(n + 1)
    assert look()[:2] == (n + 1, n + 1)
    a.execute("COMMIT")
    a.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
    with pytest.raises(psycopg.Error, match="SERIALIZABLE"):
        a.execute("SELECT count(*) FROM c")


def test_reader_and_alter(start):  # noqa: F811
    """Who reads an earlier moment sees the table in the form it had then."""
    s = start("a")
    a, w = s.connect(), s.connect()
    w.execute("CREATE TABLE r (id INT PRIMARY KEY, x INT)")
    w.execute("CREATE TABLE other (id INT PRIMARY KEY)")
    w.execute("INSERT INTO r VALUES (1, 10), (2, 20)")
    a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    assert a.execute("SELECT count(*) FROM other").fetchone() == (0,)
    w.execute("ALTER TABLE r ADD COLUMN y INT DEFAULT 5")
    w.execute("ALTER TABLE r DROP COLUMN x")
    w.execute("INSERT INTO r VALUES (3, 6)")
    assert a.execute("SELECT * FROM r ORDER BY id").fetchall() == [(1, 10), (2, 20)]
    with pytest.raises(psycopg.errors.SerializationFailure):
        a.execute("UPDATE r SET x = 11 WHERE id = 1")
    a.execute("ROLLBACK")
    assert a.execute("SELECT * FROM r ORDER BY id").fetchall() == [(1, 5), (2, 5), (3, 6)]
    a.execute("UPDATE r SET y = 7 WHERE id = 1")
    # an UPDATE that waits for an ALTER goes on with the new form
    w.execute("BEGIN")
    w.execute("ALTER TABLE r ADD COLUMN z INT DEFAULT 1")
    import threading

    t = threading.Thread(target=lambda: a.execute("UPDATE r SET y = y + 1"))
    t.start()
    t.join(0.5)
    w.execute("COMMIT")
    t.join(20)
    assert a.execute("SELECT * FROM r ORDER BY id").fetchall() == [(1, 8, 1), (2, 6, 1), (3, 7, 1)]


def test_decimals_with_constants(start):  # noqa: F811
    """A constant beside a decimal is taken as written, in every kind of statement."""
    with start("a").connect() as c:
        c.execute("CREATE TABLE money (id INT PRIMARY KEY, n NUMERIC(12,2) CHECK (n >= 8.3))")
        c.execute("INSERT INTO money VALUES (1, 8.3), (2, 100)")
        c.execute("UPDATE money SET n = n + 1.5 WHERE id = 2")
        c.execute("UPDATE money SET n = n + %s WHERE id = 2", (1.25,))
        assert c.execute("UPDATE money SET n = n * 2.0 - %s WHERE id = 2 RETURNING n, n + 0.1, n > 8.3", (0.5,)).fetchone()[0] == Decimal("205.00")
        assert c.execute("SELECT id FROM money WHERE n = 8.3").fetchall() == [(1,)]
        assert c.execute("INSERT INTO money VALUES (3, 9) RETURNING n + 1.5").fetchone() == (Decimal("10.50"),)
        with pytest.raises(psycopg.errors.CheckViolation):
            c.execute("UPDATE money SET n = n - 0.01 WHERE id = 1")


def test_row_locks_with_parameters(start):  # noqa: F811
    s = start("a")
    a, b = s.connect(), s.connect()
    a.execute("CREATE TABLE q (id INT PRIMARY KEY, n INT)")
    a.execute("INSERT INTO q VALUES (1, 1), (2, 1), (3, 2)")
    with a.transaction(), b.transaction():
        assert a.execute("SELECT id FROM q WHERE n = %s ORDER BY id LIMIT 1 FOR UPDATE", (1,)).fetchall() == [(1,)]
        assert b.execute("SELECT id FROM q WHERE n = %s ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED", (1, 1)).fetchall() == [(2,)]
        with pytest.raises(psycopg.errors.LockNotAvailable), b.transaction():
            b.execute("SELECT id FROM q WHERE id = %s FOR UPDATE NOWAIT", (1,))
