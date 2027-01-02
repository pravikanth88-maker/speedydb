"""Prepared statements keep their plan: other values, types, tables and rights must still count."""

from decimal import Decimal as D

import pytest

psycopg = pytest.importorskip("psycopg")
from test_rights_standby import Server


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    s = Server(tmp_path_factory.mktemp("prepared") / "a")
    yield s
    s.kill()


@pytest.fixture
def c(server):
    with server.connect(prepare_threshold=0) as c:
        c.execute("DROP TABLE IF EXISTS child")
        c.execute("DROP TABLE IF EXISTS t")
        c.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT, b NUMERIC(10,2), x DOUBLE PRECISION, s TEXT)")
        c.cursor().executemany("INSERT INTO t VALUES (%s, %s, %s, %s, %s)", [(i, i * 10, D(i) / 4, i / 2, f"s{i}") for i in range(20)])
        yield c


def test_other_values_and_types(c):
    q = "SELECT id, n + %s, s FROM t WHERE id = %s"
    for binary in (False, True):
        for i in range(20):
            assert c.execute(q, (i, i), binary=binary).fetchall() == [(i, i * 11, f"s{i}")]
        assert c.execute(q, (None, 3), binary=binary).fetchall() == [(3, None, "s3")]
        assert c.execute(q, (1, None), binary=binary).fetchall() == []
        assert c.execute(q, (D("0.5"), 3), binary=binary).fetchall() == [(3, D("30.5"), "s3")]
        assert c.execute(q, (1, D("3.5")), binary=binary).fetchall() == []
        assert c.execute(q, (1, D("3.0")), binary=binary).fetchall() == [(3, 31, "s3")]
        # a double is a double, whole or not
        r = c.execute("SELECT b - %s, %s / 2 FROM t WHERE id = %s", (2.0, 5.0, 5), binary=binary)
        assert ([d.type_code for d in r.description], r.fetchall()) == ([701, 701], [(-0.75, 2.5)])
        assert c.execute("SELECT id FROM t WHERE id = 5 AND b = %s", (1.25,), binary=binary).fetchall() == [(5,)]


def test_the_table_changes_in_between(c):
    q, up = "SELECT * FROM t WHERE id = %s", "UPDATE t SET n = n + %s WHERE id = %s RETURNING n"
    assert c.execute(q, (1,)).fetchall() == [(1, 10, D("0.25"), 0.5, "s1")]
    assert c.execute(up, (1, 1)).fetchall() == [(11,)]
    c.execute("ALTER TABLE t ADD COLUMN more INT DEFAULT 3")
    assert c.execute(q, (1,)).fetchall() == [(1, 11, D("0.25"), 0.5, "s1", 3)]
    c.execute("ALTER TABLE t DROP COLUMN x")
    assert c.execute(q, (1,)).fetchall() == [(1, 11, D("0.25"), "s1", 3)]
    c.execute("ALTER TABLE t ADD CHECK (n < 400)")
    with pytest.raises(psycopg.errors.CheckViolation):
        c.execute(up, (500, 1))
    c.execute("CREATE TABLE child (t_id INT REFERENCES t (id))")
    c.execute("INSERT INTO child VALUES (%s)", (1,))
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        c.execute("DELETE FROM t WHERE id = %s", (1,))
    c.execute("DROP TABLE child")
    c.execute("DROP TABLE t")
    with pytest.raises(psycopg.errors.UndefinedTable):
        c.execute(q, (1,))
    c.execute("CREATE TABLE t (id TEXT PRIMARY KEY)")
    c.execute("INSERT INTO t VALUES ('1')")
    assert c.execute(q, ("1",)).fetchall() == [("1",)]


def test_a_trigger_made_later_runs(c):
    up = "UPDATE t SET n = %s WHERE id = %s"
    c.execute(up, (5, 1))
    c.execute("CREATE FUNCTION twice() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.n := NEW.n * 2; RETURN NEW; END $$")
    c.execute("CREATE TRIGGER tw BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION twice()")
    c.execute(up, (5, 1))
    assert c.execute("SELECT n FROM t WHERE id = %s", (1,)).fetchone() == (10,)
    c.execute("DROP TRIGGER tw ON t")
    c.execute("DROP FUNCTION twice()")


def test_transactions(server, c):
    q = "SELECT n FROM t WHERE id = %s"
    with server.connect(prepare_threshold=0) as other:
        c.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        assert c.execute(q, (1,)).fetchone() == (10,)
        other.execute("UPDATE t SET n = %s WHERE id = %s", (77, 1))
        assert other.execute(q, (1,)).fetchone() == (77,)
        assert c.execute(q, (1,)).fetchone() == (10,)
        c.execute("ROLLBACK")
        assert c.execute(q, (1,)).fetchone() == (77,)
        # its own changes, and what is left of them after an error
        c.execute("BEGIN")
        c.execute("UPDATE t SET n = %s WHERE id = %s", (1, 1))
        assert c.execute(q, (1,)).fetchone() == (1,)
        with pytest.raises(psycopg.errors.UniqueViolation):
            c.execute("INSERT INTO t (id) VALUES (%s)", (1,))
        with pytest.raises(psycopg.errors.InFailedSqlTransaction):
            c.execute(q, (1,))
        c.execute("ROLLBACK")
        assert c.execute(q, (1,)).fetchone() == (77,)
        c.execute("BEGIN READ ONLY")
        with pytest.raises(psycopg.Error):
            c.execute("UPDATE t SET n = %s WHERE id = %s", (1, 1))
        c.execute("ROLLBACK")


def test_rights_are_asked_each_time(server, c):
    c.execute("DROP ROLE IF EXISTS prep")
    c.execute("CREATE ROLE prep LOGIN PASSWORD 'prep-only-for-this-test'")
    c.execute("GRANT SELECT, UPDATE ON t TO prep")
    with server.connect("prep", "prep-only-for-this-test", prepare_threshold=0) as p:
        q, up = "SELECT n FROM t WHERE id = %s", "UPDATE t SET n = n + %s WHERE id = %s"
        for _ in range(3):
            assert p.execute(q, (2,)).fetchone() == (20,)
        p.execute(up, (0, 2))
        c.execute("REVOKE UPDATE ON t FROM prep")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            p.execute(up, (1, 2))
        c.execute("REVOKE SELECT ON t FROM prep")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            p.execute(q, (2,))
    c.execute("DROP ROLE prep")


def test_row_locks_and_limits(c):
    c.execute("BEGIN")
    for n in (1, 3, 2):
        for wait in ("", " SKIP LOCKED", " NOWAIT"):
            r = c.execute(f"SELECT id, s FROM t WHERE n >= %s ORDER BY id LIMIT %s FOR UPDATE{wait}", (50, n)).fetchall()
            assert r == [(i, f"s{i}") for i in range(5, 5 + n)]
        r = c.execute("SELECT id, n FROM t WHERE id = %s FOR UPDATE", (n,))
        assert ([d.name for d in r.description], r.fetchall()) == (["id", "n"], [(n, n * 10)])
    c.execute("COMMIT")
    assert [c.execute("SELECT id FROM t WHERE id > %s ORDER BY id LIMIT %s OFFSET %s", (4, n, 1)).fetchall() for n in (1, 2)] == [[(6,)], [(6,), (7,)]]
