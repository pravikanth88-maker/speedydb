"""What object-relational mappers (SQLAlchemy, Django) ask of a PostgreSQL server. The programs
themselves are run by scripts/apptables/programs; this needs none of them."""

import datetime as dt
import threading
import time

import pytest

psycopg = pytest.importorskip("psycopg")
from psycopg import errors
from test_rights_standby import Server


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    s = Server(tmp_path_factory.mktemp("programs") / "a")
    yield s
    s.kill()


@pytest.fixture
def c(server):
    with server.connect() as c:
        for t in ("book", "author"):
            c.execute(f"DROP TABLE IF EXISTS {t}")
        c.execute("CREATE TABLE author (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL UNIQUE, key UUID, index INT, made TIMESTAMP WITH TIME ZONE, plain TIMESTAMP)")
        c.execute("CREATE TABLE book (id INT PRIMARY KEY, author INT, title TEXT, pages INT, CONSTRAINT written FOREIGN KEY (author) REFERENCES author (id) DEFERRABLE INITIALLY DEFERRED, CONSTRAINT two UNIQUE (author, title))")
        c.execute("INSERT INTO author (id, name) VALUES (1, 'x'), (2, 'y')")
        c.execute("INSERT INTO book VALUES (1, 1, 'a', 5), (2, 1, 'b', 9), (3, 1, NULL, NULL)")
        yield c


def test_deferred_keys(c):
    with c.transaction():
        c.execute("INSERT INTO book VALUES (4, 7, 'c', 1)")
        c.execute("INSERT INTO author (id, name) VALUES (7, 'later')")
    with pytest.raises(errors.ForeignKeyViolation), c.transaction():
        c.execute("DELETE FROM author WHERE id = 7")
    assert c.execute("SELECT count(*) FROM author").fetchone() == (3,)
    with c.transaction():
        c.execute("DELETE FROM author WHERE id = 7")
        c.execute("DELETE FROM book WHERE author = 7")
    # at once when asked for, and at once outside a transaction
    with pytest.raises(errors.ForeignKeyViolation), c.transaction():
        assert c.execute("SET CONSTRAINTS written IMMEDIATE").statusmessage == "SET CONSTRAINTS"
        c.execute("INSERT INTO book VALUES (4, 7, 'c', 1)")
    with pytest.raises(errors.ForeignKeyViolation), c.transaction():
        c.execute("INSERT INTO book VALUES (4, 7, 'c', 1)")
        c.execute("SET CONSTRAINTS ALL IMMEDIATE")
    with pytest.raises(errors.ForeignKeyViolation):
        c.execute("INSERT INTO book VALUES (4, 7, 'c', 1)")
    # a savepoint takes back what was put off after it
    with c.transaction():
        with pytest.raises(ValueError), c.transaction():
            c.execute("INSERT INTO book VALUES (4, 7, 'c', 1)")
            raise ValueError
    assert c.execute("SELECT count(*) FROM book").fetchone() == (3,)
    with pytest.raises(errors.UndefinedObject), c.transaction():
        c.execute("SET CONSTRAINTS nothing DEFERRED")
    with pytest.raises(errors.SyntaxError):
        c.execute("CREATE TABLE bad (id INT REFERENCES author (id) NOT DEFERRABLE INITIALLY DEFERRED)")


def test_errors_name_what_is_in_the_way(c):
    with pytest.raises(errors.UniqueViolation) as e:
        c.execute("INSERT INTO author (id, name) VALUES (3, 'x')")
    d = e.value.diag
    assert (d.table_name, d.constraint_name, d.message_detail, d.schema_name) == ("author", "author_name_key", "Key (name)=(x) already exists.", "public")
    with pytest.raises(errors.NotNullViolation) as e:
        c.execute("INSERT INTO author (id) VALUES (3)")
    assert (e.value.diag.table_name, e.value.diag.column_name) == ("author", "name")
    with pytest.raises(errors.ForeignKeyViolation) as e:
        c.execute("INSERT INTO book VALUES (4, 7, 'c', 1)")
    assert (e.value.diag.table_name, e.value.diag.constraint_name) == ("book", "written")


def test_times_keep_their_zone(c):
    t = dt.datetime(2026, 5, 1, 12, tzinfo=dt.timezone(dt.timedelta(hours=2)))
    c.execute("UPDATE author SET made = %s, plain = %s WHERE id = 1", (t, t.replace(tzinfo=None)))
    for binary in (False, True):
        made, plain = c.execute("SELECT made, plain FROM author WHERE id = 1", binary=binary).fetchone()
        assert made == t and made.tzinfo is not None and plain == t.replace(tzinfo=None)


def test_lists_as_text(c):
    q = "SELECT * FROM unnest(('{\"Can add\",\"x, y\",NULL,\"a\\\"b\"}')::varchar(255)[], ('{1,2,3,4}')::integer[])"
    assert c.execute(q).fetchall() == [("Can add", 1), ("x, y", 2), (None, 3), ('a"b', 4)]
    with pytest.raises(errors.InvalidTextRepresentation):
        c.execute("SELECT '{1,2'::int[]")


def test_group_by_the_key_stands_for_the_row(c):
    q = "SELECT a.id, a.name, count(b.id) FROM author a LEFT JOIN book b ON b.author = a.id GROUP BY a.id ORDER BY a.id"
    assert c.execute(q).fetchall() == [(1, "x", 3), (2, "y", 0)]
    with pytest.raises(psycopg.Error):
        c.execute("SELECT title, count(*) FROM book GROUP BY author")


def test_the_first_of_each(c):
    for order, want in (("pages DESC", None), ("pages", "a"), ("pages DESC NULLS LAST", "b")):
        q = f"SELECT a.id, (SELECT b.title FROM book b WHERE b.author = a.id ORDER BY b.{order} LIMIT 1) FROM author a ORDER BY a.id"
        assert c.execute(q).fetchall() == [(1, want), (2, None)], order


def test_length_of_a_varchar(c):
    d = c.execute("SELECT name, id FROM author").description
    assert (d[0].type_code, d[0].display_size) == (1043, 20)
    q = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'author'::regclass AND attname = 'name'"
    assert c.execute(q).fetchone() == ("character varying(20)",)


def test_pattern_index(c):
    c.execute("CREATE INDEX author_like ON author (name varchar_pattern_ops)")
    assert c.execute("SELECT id FROM author WHERE name LIKE 'x%'").fetchall() == [(1,)]


def test_columns_of_keys_and_indexes(c):
    q = """SELECT c.conname, array(SELECT attname FROM unnest(c.conkey) WITH ORDINALITY cols(colid, arridx)
             JOIN pg_attribute AS ca ON cols.colid = ca.attnum WHERE ca.attrelid = c.conrelid ORDER BY cols.arridx),
             (SELECT fkc.relname || '.' || fka.attname FROM pg_attribute AS fka JOIN pg_class AS fkc ON fka.attrelid = fkc.oid
              WHERE fka.attrelid = c.confrelid AND fka.attnum = c.confkey[1])
           FROM pg_constraint c JOIN pg_class cl ON c.conrelid = cl.oid WHERE cl.relname = 'book' ORDER BY 1"""
    assert c.execute(q).fetchall() == [("book_pkey", ["id"], None), ("two", ["author", "title"], None), ("written", ["author"], "author.id")]
    q = """SELECT c2.relname, array_agg(attr.attname ORDER BY idx.arridx) FROM
             (SELECT * FROM pg_index i, unnest(i.indkey, i.indoption) WITH ORDINALITY koi(key, option, arridx)) idx
             JOIN pg_class c ON idx.indrelid = c.oid JOIN pg_class c2 ON idx.indexrelid = c2.oid
             JOIN pg_attribute attr ON attr.attrelid = c.oid AND attr.attnum = idx.key WHERE c.relname = 'book' GROUP BY 1 ORDER BY 1"""
    assert c.execute(q).fetchall() == [("book_pkey", ["id"]), ("two", ["author", "title"])]


LISTS = "n INT[], t TEXT[], b BIGINT[], f DOUBLE PRECISION[], m NUMERIC(10,2)[], u UUID[], d DATE[], at TIMESTAMPTZ[], o BOOL[], y BYTEA[], v VARCHAR(5)[]"


def test_array_columns(c):
    """Written as text and binary, read as both, copied in each form: always the same lists."""
    import datetime as dt
    import decimal
    import uuid
    c.execute(f"CREATE TABLE li (id INT PRIMARY KEY, {LISTS})")
    row = ([1, 2, None], ["a,b", '"q"\\', None, "", "NULL"], [2**40], [1.5, -2.0], [decimal.Decimal("1.50")], [uuid.UUID("0e37df36-f698-11e6-8dd4-cb9ced3df976")],
           [dt.date(2026, 1, 2)], [dt.datetime(2026, 1, 2, 3, 4, 5, 600, dt.timezone.utc)], [True, False, None], [b"\0\xff", b""], ["x"])
    for i, mark in enumerate(("%s", "%b", "%t")):
        for k in range(3):
            c.execute(f"INSERT INTO li VALUES ({i * 3 + k}, {', '.join([mark] * 11)})", row, prepare=k > 0)
    for binary in (False, True):
        with c.cursor(binary=binary) as q:
            assert q.execute("SELECT * FROM li").fetchall() == [(i, *row) for i in range(9)]
    c.execute(f"CREATE TABLE li2 (id INT PRIMARY KEY, {LISTS})")
    for form in ("text", "csv", "binary"):
        c.execute("TRUNCATE li2")
        copy_in(c, f"COPY li2 FROM STDIN (FORMAT {form})", copy_out(c, f"COPY li TO STDOUT (FORMAT {form})"))
        assert c.execute("SELECT * FROM li2 ORDER BY id").fetchall() == [(i, *row) for i in range(9)]
    c.execute("TRUNCATE li2")
    with c.cursor() as q:
        q.executemany("INSERT INTO li2 (id, n, t) VALUES (%s::INTEGER, %s::INTEGER[], %s::TEXT[])", [(1, [1, 2], []), (2, [], ["{}"]), (3, None, None)])
    for prepare in (False, True):
        c.execute("INSERT INTO li2 (id, n) VALUES (%s::INTEGER, %s::INTEGER[])", (4 + prepare, []), prepare=prepare)
    assert c.execute("SELECT id, n, t FROM li2 ORDER BY id").fetchall() == [(1, [1, 2], []), (2, [], ["{}"]), (3, None, None), (4, [], None), (5, [], None)]
    c.execute("DROP TABLE li")
    c.execute("DROP TABLE li2")


def test_array_tests(c):
    c.execute("CREATE TABLE li (id INT PRIMARY KEY, n INT[], t TEXT[] NOT NULL DEFAULT '{}', v VARCHAR(3)[])")
    c.execute("INSERT INTO li VALUES (1, '{1,2,3}', '{a,\"b c\",NULL}'), (2, ARRAY[3,4], DEFAULT), (3, NULL, ARRAY['a']), (4, '{}', '{x}'), (5, '{5,NULL}', '{x,y}')")
    def ids(where, *a):
        return [r[0] for r in c.execute(f"SELECT id FROM li WHERE {where} ORDER BY id", a)]
    # with NULLs as PostgreSQL has them
    for where, want in (("3 = ANY(n)", [1, 2]), ("NOT 3 = ANY(n)", [4]), ("3 <> ALL(n)", [4]), ("2 < ANY(n)", [1, 2, 5]), ("n = '{1,2,3}'", [1]), ("n <> ARRAY[3,4]", [1, 4, 5]),
                        ("n @> '{1,3}'", [1]), ("n @> '{}'", [1, 2, 4, 5]), ("n @> ARRAY[NULL]::int[]", []), ("n <@ ARRAY[1,2,3,4,5]", [1, 2, 4]), ("t && '{x,a}'", [1, 3, 4, 5]),
                        ("id = ANY('{1,9,NULL}')", [1]), ("id <> ALL('{1,2}')", [3, 4, 5]), ("cardinality(n) = 0 AND array_length(n, 1) IS NULL", [4]), ("n[1] = 3", [2]), ("t::text = '{x,y}'", [5])):
        assert ids(where) == want, where
    for _ in range(3):
        assert ids("%s = ANY(t)", "a") == [1, 3] and ids("n @> %s", [1, 2]) == [1] and ids("id = ANY(%s)", [2, 3]) == [2, 3] and ids("id = ANY(%s)", []) == []
    assert c.execute("SELECT id, unnest(n) AS e FROM li WHERE id < 3 ORDER BY 1, 2").fetchall() == [(1, 1), (1, 2), (1, 3), (2, 3), (2, 4)]
    c.execute("UPDATE li SET n = array_append(n, 9), t = t || 'z'::text WHERE id = 3")
    c.execute("UPDATE li SET t = t || '{p,q}' WHERE id = 4")
    assert c.execute("SELECT n, t FROM li WHERE id IN (3, 4) ORDER BY id").fetchall() == [([9], ["a", "z"]), ([], ["x", "p", "q"])]
    assert c.execute("SELECT x.id, e FROM li x, unnest(x.n) AS e ORDER BY 1, 2").fetchall() == [(1, 1), (1, 2), (1, 3), (2, 3), (2, 4), (3, 9), (5, 5), (5, None)]
    for sql, code in (("INSERT INTO li VALUES (9, '{1,x}')", "22P02"), ("INSERT INTO li VALUES (9, '1,2')", "22P02"), ("INSERT INTO li VALUES (9, '{{1}}')", "0A000"), ("INSERT INTO li (id, v) VALUES (9, '{long}')", "22001")):
        with pytest.raises(psycopg.Error) as e:
            c.execute(sql)
        assert e.value.sqlstate == code, sql
    assert c.execute("SELECT data_type, udt_name FROM information_schema.columns WHERE table_name = 'li' ORDER BY ordinal_position").fetchall() == [("integer", "int4"), ("ARRAY", "_int4"), ("ARRAY", "_text"), ("ARRAY", "_varchar")]
    c.execute("DROP TABLE li")
    c.execute("CREATE TABLE lk (k TEXT[] PRIMARY KEY, c INT)")
    c.execute("INSERT INTO lk VALUES ('{a}', 1), ('{a,b}', 2)")
    assert c.execute("INSERT INTO lk VALUES ('{a}', 3) ON CONFLICT (k) DO UPDATE SET c = lk.c + 10 RETURNING c").fetchone() == (11,)
    assert c.execute("SELECT c FROM lk WHERE k = '{a,b}'").fetchone() == (2,)
    c.execute("DROP TABLE lk")


@pytest.mark.parametrize("checkpoint", ["0", "1000"])
def test_arrays_are_kept(tmp_path, checkpoint):
    s = Server(tmp_path / "a", SPEEDYDB_ROWS_CHECKPOINT_MB=checkpoint)
    want = [(1, [1, None], ["a", ""]), (2, [], None), (3, None, [])]
    try:
        with s.connect() as c:
            c.execute("CREATE TABLE li (id INT PRIMARY KEY, n INT[], t TEXT[])")
            c.execute("INSERT INTO li VALUES (1, '{1,NULL}', '{a,\"\"}'), (2, '{}', NULL), (3, NULL, '{}')")
            end = time.time() + 20
            while checkpoint == "0" and not list((tmp_path / "a").rglob("checkpoint-*")) and time.time() < end:
                time.sleep(0.1)
        s.kill()
        s = Server(tmp_path / "a")
        with s.connect() as c:
            assert c.execute("SELECT * FROM li ORDER BY id").fetchall() == want
    finally:
        s.kill()


def test_many_keys_use_the_index(c):
    """`id IN (..)` and `id = ANY(..)`, which programs send to read related rows: not the whole table."""
    c.execute("CREATE TABLE mk (a INT, b INT, c TEXT, PRIMARY KEY (a, b))")
    c.execute("INSERT INTO mk SELECT v / 10, v % 10, 'c' || v FROM generate_series(0, 999) t(v)")
    for where, n in (("a IN (3, 4) AND b = 5", 2), ("a = 3 AND b IN (5, 5, 6)", 2), ("a IN (3, 4, 3)", 20), ("a = 3 OR a = 4", 20), ("a = ANY('{3,4}')", 20), ("a = 3 OR b = 4", 109), ("a IN (1, NULL)", 10), ("a NOT IN (1, 2)", 980), ("a IN (1.5, 2)", 10)):
        assert len(c.execute(f"SELECT * FROM mk WHERE {where}").fetchall()) == n, where
    # (the plan does not name the index: so by time, far from the limit)
    c.execute("INSERT INTO mk SELECT v, 0, 'more' FROM generate_series(100, 50000) t(v)")
    def best(q):
        times = []
        for _ in range(5):
            at = time.perf_counter()
            c.execute(q).fetchall()
            times.append(time.perf_counter() - at)
        return min(times)
    assert best("SELECT max(x.c) FROM mk x WHERE x.a IN (3, 4)") * 3 < best("SELECT max(x.c) FROM mk x WHERE x.a + 0 IN (3, 4)")
    c.execute("UPDATE mk SET c = 'x' WHERE a IN (7, 8) AND b IN (1, 2)")
    assert c.execute("SELECT count(*) FROM mk WHERE c = 'x'").fetchone() == (4,)
    c.execute("DROP TABLE mk")


def test_what_is_missing_says_so(c):
    for q in ("CREATE TABLE lists (id INT PRIMARY KEY, v INT[][])", "CREATE TABLE lists (id SERIAL[])", "CREATE INDEX some ON book (length(title))", "COMMENT ON INDEX two IS 'words'"):
        with pytest.raises(psycopg.Error):
            c.execute(q)


def test_binary_parameters(c):
    c.execute("CREATE TABLE IF NOT EXISTS files (id INT PRIMARY KEY, body BYTEA)")
    for i, body in enumerate((b"", b"\x00\x01\xff'\\x", bytes(range(256)))):
        c.execute("INSERT INTO files VALUES (%b, %b)", (i, body))
        assert c.execute("SELECT body FROM files WHERE id = %b AND body = %b", (i, body), binary=i % 2 == 0).fetchone() == (body,)


def test_limit_as_a_value(server, c):
    with server.connect(prepare_threshold=0) as p:
        q = "SELECT id FROM book WHERE id > 0 ORDER BY id LIMIT %s OFFSET %s"
        assert [[r[0] for r in p.execute(q, v).fetchall()] for v in ((2, 0), (1, 1), (None, 1), (0, 0), (9, None))] == [[1, 2], [2], [2, 3], [], [1, 2, 3]]
        with pytest.raises(psycopg.Error):
            p.execute(q, (-1, 0))


def test_row_locks_outside_a_transaction(server, c):
    with server.connect() as other:
        other.execute("SET lock_timeout = '300ms'")
        assert c.execute("SELECT id FROM author WHERE id = 1 FOR UPDATE").fetchall() == [(1,)]
        other.execute("UPDATE author SET index = 5 WHERE id = 1")  # nothing is held
        with c.transaction():
            c.execute("LOCK TABLE author IN ACCESS EXCLUSIVE MODE")
            with pytest.raises(psycopg.Error), other.transaction():
                other.execute("SELECT id FROM author WHERE id = 1 FOR UPDATE NOWAIT")
        other.execute("UPDATE author SET index = 6 WHERE id = 1")
    with pytest.raises(errors.NoActiveSqlTransaction):
        c.execute("LOCK TABLE author")


def test_timeouts_end_with_their_transaction_and_reset(server):
    with server.connect() as t:
        show = lambda n: t.execute(f"SHOW {n}").fetchone()[0]
        default = show("statement_timeout")  # the server's own (SPEEDYDB_QUERY_TIMEOUT_MS)
        t.execute("SET statement_timeout = '5s'")
        with t.transaction():
            t.execute("SET LOCAL statement_timeout = '50ms'")
            t.execute("SET LOCAL lock_timeout = '20ms'")
            assert (show("statement_timeout"), show("lock_timeout")) == ("50ms", "20ms")
        assert (show("statement_timeout"), show("lock_timeout")) == ("5000ms", "0")
        t.execute("SET lock_timeout = '300ms'")
        t.execute("RESET statement_timeout")
        assert (show("statement_timeout"), show("lock_timeout")) == (default, "300ms")
        t.execute("SET statement_timeout = '7s'")
        t.execute("DISCARD ALL")
        assert (show("statement_timeout"), show("lock_timeout")) == (default, "0")
        # outside a transaction SET LOCAL changes nothing, as in PostgreSQL
        t.execute("SET LOCAL statement_timeout = '1ms'")
        assert show("statement_timeout") == default
        # a write is never cut off half done by statement_timeout
        t.execute("CREATE TABLE IF NOT EXISTS slow_w (id INT PRIMARY KEY, v TEXT)")
        t.execute("SET statement_timeout = '1ms'")
        t.execute("INSERT INTO slow_w SELECT i, repeat('x', 100) FROM generate_series(1, 20000) g(i)")
        t.execute("RESET ALL")
        assert t.execute("SELECT count(*) FROM slow_w").fetchone() == (20000,)
        t.execute("DROP TABLE slow_w")


def test_a_pool_gives_back_a_clean_connection(c):
    for q in ("SET SESSION AUTHORIZATION DEFAULT", "RESET ALL", "CLOSE ALL", "UNLISTEN *", "SELECT pg_advisory_unlock_all()", "DISCARD SEQUENCES", "DISCARD TEMP"):
        c.execute(q)
    with pytest.raises(psycopg.Error):
        c.execute("SET SESSION AUTHORIZATION somebody")


def test_numbers_too_large(c):
    c.execute("CREATE TABLE IF NOT EXISTS small (id INT PRIMARY KEY, n NUMERIC(5,2))")
    with pytest.raises(errors.NumericValueOutOfRange):
        c.execute("INSERT INTO small VALUES (1, 123456)")


def test_lists_as_parameters(c):
    for binary in ("%b", "%t"):
        q = f"SELECT id FROM book WHERE id = ANY({binary}) ORDER BY id"
        assert c.execute(q, ([1, 3, 99],)).fetchall() == [(1,), (3,)]
        assert c.execute(q, ([1, None],)).fetchall() == [(1,)]
        assert c.execute(f"SELECT name FROM author WHERE name = ANY({binary}::text[])", (["x", 'a"b', "c,d"],)).fetchall() == [("x",)]


def test_times_an_interval(c):
    for q, want in (("date '2026-05-01' + 3 * interval '1 day'", "2026-05-04"), ("timestamp '2026-05-01 00:00:00' + interval '1 hour' * 1.5", "2026-05-01 01:30:00"),
                    ("timestamp '2026-05-31 00:00:00' + (-50) * interval '1 year'", "1976-05-31 00:00:00"), ("timestamp '2026-01-01 00:00:00' + interval '1 month' * 1.5", "2026-02-16 00:00:00")):
        assert c.execute(f"SELECT CAST({q} AS TEXT)").fetchone()[0].replace("T", " ") == want, q


def test_what_hibernate_writes(c):
    c.execute("INSERT INTO author (id, name) VALUES (3, 'a_b'), (4, 'a\\b')")
    assert c.execute("SELECT id FROM author WHERE name LIKE 'a\\%' ESCAPE ''").fetchall() == [(4,)]
    assert c.execute("SELECT id FROM author ORDER BY id OFFSET %s ROWS FETCH FIRST %s ROWS ONLY", (1, 2)).fetchall() == [(2,), (3,)]
    with c.transaction():
        for how in ("NO KEY UPDATE", "KEY SHARE", "NO KEY UPDATE OF a SKIP LOCKED", "UPDATE"):
            assert c.execute(f"SELECT a.id FROM author a WHERE a.name = 'x' FOR {how}").fetchall() == [(1,)], how
    c.execute("CREATE TABLE IF NOT EXISTS days (id INT PRIMARY KEY, d DATE)")
    c.execute("INSERT INTO days VALUES (1, '1980-01-02 +00'), (2, '1980-01-03 04:05:06')")
    assert c.execute("SELECT d FROM days ORDER BY id").fetchall() == [(dt.date(1980, 1, 2),), (dt.date(1980, 1, 3),)]
    q = """SELECT ci.relname, ic.n, trim(both '"' from pg_catalog.pg_get_indexdef(ci.oid, ic.n, false)),
             CASE i.indoption[ic.n - 1] & 1::smallint WHEN 1 THEN 'D' ELSE 'A' END
           FROM pg_catalog.pg_class ct JOIN pg_catalog.pg_index i ON (ct.oid = i.indrelid) JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid)
           JOIN information_schema._pg_expandarray(i.indkey) ic ON 1=1 WHERE ct.relname = 'book' ORDER BY 1, 2"""
    assert c.execute(q).fetchall() == [("book_pkey", 1, "id", "A"), ("two", 1, "author", "A"), ("two", 2, "title", "A")]


def test_comments(tmp_path):
    s = Server(tmp_path / "a")
    try:
        with s.connect() as c:
            c.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT)")
            c.execute("COMMENT ON TABLE t IS 'the ''table'''")
            c.execute("COMMENT ON COLUMN public.t.a IS 'an a'")
            c.execute("COMMENT ON COLUMN t.b IS 'a b'")
            c.execute("COMMENT ON COLUMN t.b IS NULL")
            for wrong in ("COLUMN t.zzz", "TABLE nothing"):
                with pytest.raises(errors.Error, match="does not exist"):
                    c.execute(f"COMMENT ON {wrong} IS 'x'")
            c.execute("CREATE USER joe PASSWORD 'joe-password-1'")
            c.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON t TO joe")
            with s.connect("joe", "joe-password-1") as joe, pytest.raises(errors.InsufficientPrivilege):
                joe.execute("COMMENT ON TABLE t IS 'mine'")
            c.execute("CREATE UNIQUE INDEX one ON t (a) WHERE b IS NULL")
            c.execute("INSERT INTO t VALUES (1, 1, NULL), (2, 1, 'x'), (3, 1, 'y')")
        def told():
            with s.connect() as c:
                got = c.execute("SELECT obj_description('t'::regclass, 'pg_class'), col_description('t'::regclass, 2), col_description('t'::regclass, 3)").fetchone()
                n = c.execute("SELECT objsubid, description FROM pg_description WHERE objoid = 't'::regclass ORDER BY 1").fetchall()
                ix = c.execute("SELECT indexdef FROM pg_indexes WHERE indexname = 'one'").fetchone()[0]
                with pytest.raises(errors.UniqueViolation):
                    c.execute("INSERT INTO t VALUES (4, 1, NULL)")
                return got, n, ix
        want = (("the 'table'", "an a", None), [(0, "the 'table'"), (2, "an a")], "CREATE UNIQUE INDEX one ON public.t USING btree (a) WHERE (b IS NULL)")
        assert told() == want
        # from the log, and from a checkpoint
        for checkpoint in (False, True):
            s.kill()
            s = Server(tmp_path / "a", tokens=s.tokens, SPEEDYDB_ROWS_CHECKPOINT_MB="0")
            assert told() == want
            with s.connect() as c:
                c.execute("UPDATE t SET b = b || 'z' WHERE id = 3")
            for _ in range(100):
                if checkpoint or list((tmp_path / "a").rglob("checkpoint-*")):
                    break
                time.sleep(0.1)
            else:
                pytest.fail("no checkpoint was made")
        with s.connect() as c:
            c.execute("ALTER TABLE t ADD COLUMN z INT")
            c.execute("ALTER TABLE t DROP COLUMN a")
            assert c.execute("SELECT objsubid FROM pg_description WHERE objoid = 't'::regclass").fetchall() == [(0,)]
            assert c.execute("SELECT count(*) FROM pg_indexes WHERE indexname = 'one'").fetchone() == (0,)
    finally:
        s.kill()


def test_index_for_some_rows(server, c):
    c.execute("DROP TABLE IF EXISTS part")
    c.execute("CREATE TABLE part (id INT PRIMARY KEY, mail TEXT, gone TIMESTAMP, state VARCHAR(9), n INT)")
    c.execute("CREATE UNIQUE INDEX part_mail ON part (mail) WHERE gone IS NULL")
    c.execute("CREATE INDEX part_open ON part (n) WHERE state IN ('new', 'open') AND n > 3")
    c.execute("INSERT INTO part SELECT g, 'm' || g, CASE WHEN g % 2 = 0 THEN TIMESTAMP '2026-01-01 00:00:00' END, CASE g % 3 WHEN 0 THEN 'new' WHEN 1 THEN 'open' ELSE 'shut' END, g % 10 FROM generate_series(1, 300) g")
    c.execute("INSERT INTO part VALUES (1000, 'm2', NULL, 'new', 1)")
    for sql in ("INSERT INTO part VALUES (1001, 'm1', NULL, 'new', 1)", "UPDATE part SET gone = NULL WHERE id = 2"):
        with pytest.raises(errors.UniqueViolation) as e:
            c.execute(sql)
        assert e.value.diag.constraint_name == "part_mail"
    # answers are the same whether the index may be used or not
    def same(cond):
        a = c.execute(f"SELECT id FROM part WHERE {cond} ORDER BY id").fetchall()
        assert a == c.execute(f"SELECT id FROM (SELECT *, random() AS r FROM part) AS x WHERE r >= 0 AND ({cond}) ORDER BY id").fetchall(), cond
        return len(a)
    assert same("mail = 'm2'") == 2 and same("mail = 'm2' AND gone IS NULL") == 1 and same("mail = 'm2' AND gone IS NOT NULL") == 1
    for cond in ("n = 4", "n = 4 AND state = 'new'", "n = 4 AND state IN ('new', 'open')", "n = 4 AND state IN ('new', 'shut')", "n = 2 AND state = 'open'", "state IN ('new', 'open') AND n > 3", "n = 4 OR state = 'new'", "n = 4 AND NOT state = 'shut'"):
        assert same(cond) > 0
    for p in ("m2", "m1", "nobody"):
        assert c.execute("SELECT id FROM part WHERE mail = %s AND gone IS NULL", (p,), prepare=True).fetchall() == c.execute("SELECT id FROM part WHERE mail || '' = %s AND gone IS NULL", (p,)).fetchall()
    for state in ("new", "shut", "open"):
        assert len(c.execute("SELECT id FROM part WHERE n = 4 AND state = %s", (state,), prepare=True).fetchall()) == 10
    # ON CONFLICT finds it only with its condition
    with pytest.raises(errors.InvalidColumnReference):
        c.execute("INSERT INTO part VALUES (1001, 'm1') ON CONFLICT (mail) DO NOTHING")
    with pytest.raises(errors.InvalidColumnReference):
        c.execute("INSERT INTO part VALUES (1001, 'm1') ON CONFLICT (mail) WHERE n = 1 DO NOTHING")
    q = "INSERT INTO part VALUES (%s, %s) ON CONFLICT (mail) WHERE gone IS NULL DO UPDATE SET n = 99 RETURNING id, n"
    assert c.execute(q, (1001, "m1")).fetchone() == (1, 99)
    assert c.execute(q, (1001, "m4")).fetchone() == (1001, None)
    # two at once: the second waits, and fails once the first is there
    with server.connect() as a, server.connect() as b:
        a.execute("BEGIN")
        a.execute("UPDATE part SET mail = 'both' WHERE id = 1")
        b.execute("INSERT INTO part VALUES (1003, 'both', now())")
        got = []
        def late():
            try:
                with server.connect() as d:
                    d.execute("INSERT INTO part VALUES (1002, 'both')")
            except errors.UniqueViolation as e:
                got.append(e)
        t = threading.Thread(target=late)
        t.start()
        time.sleep(0.5)
        assert t.is_alive() and not got
        a.execute("COMMIT")
        t.join(20)
        assert got
        with pytest.raises(errors.UniqueViolation):
            b.execute("UPDATE part SET gone = NULL WHERE id = 1003")
    with pytest.raises(errors.Error, match="only comparisons"):
        c.execute("CREATE INDEX bad ON part (n) WHERE length(mail) > 3")
    with pytest.raises(errors.InvalidObjectDefinition):
        c.execute("CREATE INDEX bad ON part (n) WHERE gone < now()")
    with pytest.raises(errors.UniqueViolation):
        c.execute("CREATE UNIQUE INDEX bad ON part (n) WHERE state = 'new'")
    with pytest.raises(errors.InvalidForeignKey):
        c.execute("CREATE TABLE points (m TEXT REFERENCES part (mail))")
    c.execute("DROP TABLE part")


def copy_in(c, sql, *data):
    with c.cursor() as k:
        with k.copy(sql) as p:
            for d in data:
                p.write(d)
        return k.statusmessage


def copy_out(c, sql):
    with c.cursor() as k, k.copy(sql) as p:
        return b"".join(bytes(x) for x in p)


def test_copy(server, c):
    c.execute("DROP TABLE IF EXISTS cp")
    c.execute("CREATE TABLE cp (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, x TEXT, n NUMERIC(10,2) CHECK (n < 100), at TIMESTAMPTZ, y BYTEA, d INT DEFAULT 7)")
    assert copy_in(c, "COPY cp (x, n, at, y) FROM STDIN", "a\\tb\t1.5\t2026-01-02 03:04:05.5+00\t\\\\x00ff\n", "\\N\t\\N\t\\N\t\\N") == "COPY 2"
    assert copy_in(c, "COPY public.cp (id, x) FROM STDIN (FORMAT csv, HEADER)", 'id,x\n10,"two\nlines"\n11,""\n12,\n') == "COPY 3"
    text = b'1\ta\\tb\t1.50\t2026-01-02 03:04:05.5+00\t\\\\x00ff\t7\n'
    assert copy_out(c, "COPY cp TO STDOUT").startswith(text)
    assert copy_out(c, "COPY (SELECT id, x FROM cp WHERE id > 9 ORDER BY id) TO STDOUT WITH CSV HEADER") == b'id,x\n10,"two\nlines"\n11,""\n12,\n'
    # every form read back gives the same rows
    c.execute("DROP TABLE IF EXISTS cp2")
    c.execute("CREATE TABLE cp2 (id BIGINT PRIMARY KEY, x TEXT, n NUMERIC(10,2), at TIMESTAMPTZ, y BYTEA, d INT)")
    for form in ("text", "csv", "binary"):
        c.execute("TRUNCATE cp2")
        copy_in(c, f"COPY cp2 FROM STDIN (FORMAT {form})", copy_out(c, f"COPY cp TO STDOUT (FORMAT {form})"))
        assert c.execute("SELECT * FROM cp2 ORDER BY id").fetchall() == c.execute("SELECT * FROM cp ORDER BY id").fetchall(), form
    # all rows or none; the error says where; the connection goes on
    n = c.execute("SELECT count(*) FROM cp2").fetchone()
    for error, where, data in ((errors.InvalidTextRepresentation, "line 3", "50\t1\n51\t2\n52\tx\n"), (errors.NumericValueOutOfRange, "line 1", "50\t99999999999\n"), (errors.BadCopyFileFormat, "line 2", "50\t1\n51\n"), (errors.UniqueViolation, "cp2_pkey", "50\t1\n1\t1\n")):
        with pytest.raises(error, match=where):
            copy_in(c, "COPY cp2 (id, d) FROM STDIN", data)
        assert c.execute("SELECT count(*) FROM cp2").fetchone() == n
    with pytest.raises(errors.CheckViolation):
        copy_in(c, "COPY cp (n) FROM STDIN", "500\n")
    with pytest.raises(ValueError), c.cursor() as k, k.copy("COPY cp2 (id) FROM STDIN") as p:
        p.write("77\n")
        raise ValueError("the program gives up")
    with pytest.raises(errors.FeatureNotSupported):
        c.execute("COPY cp2 TO '/tmp/x'")
    with pytest.raises(ValueError), c.transaction():
        copy_in(c, "COPY cp2 (id) FROM STDIN", "88\n")
        assert c.execute("SELECT count(*) FROM cp2 WHERE id = 88").fetchone() == (1,)
        raise ValueError
    assert c.execute("SELECT count(*) FROM cp2").fetchone() == n
    # triggers and keys that point within the same rows
    c.execute("DROP TABLE IF EXISTS tree")
    c.execute("CREATE TABLE tree (id INT PRIMARY KEY, up INT REFERENCES tree (id), x TEXT)")
    c.execute("CREATE OR REPLACE FUNCTION up_x() RETURNS trigger AS $$ BEGIN NEW.x := upper(NEW.x); RETURN NEW; END $$ LANGUAGE plpgsql")
    c.execute("CREATE TRIGGER t BEFORE INSERT ON tree FOR EACH ROW EXECUTE FUNCTION up_x()")
    copy_in(c, "COPY tree FROM STDIN CSV", "1,2,a\n2,,b\n")
    assert c.execute("SELECT x FROM tree ORDER BY id").fetchall() == [("A",), ("B",)]
    with pytest.raises(errors.ForeignKeyViolation):
        copy_in(c, "COPY tree FROM STDIN CSV", "3,9,a\n")
    c.execute("DROP TABLE tree")
    # several statements at once, and a column table, in many pieces
    c.execute("DROP TABLE IF EXISTS col")
    c.execute("CREATE TABLE col (ts TIMESTAMP NOT NULL, v DOUBLE PRECISION, s TEXT) WITH (time = 'ts')")
    c.execute("DELETE FROM cp WHERE id > 9")
    rows = 200_000
    data = "".join(f"2026-01-01 00:{i // 60 % 60:02}:{i % 60:02}\t{i}.5\ts{i % 9}\n" for i in range(rows))
    for t in ("col", "cp"):
        cols = "(ts, v, s)" if t == "col" else "(at, d, x)"
        t0 = time.time()
        assert copy_in(c, f"COPY {t} {cols} FROM STDIN", data if t == "col" else data.replace(".5\t", "\t")) == f"COPY {rows}"
        print(t, rows, "rows", round(time.time() - t0, 2), "s")
    assert c.execute("SELECT count(*), sum(v), count(DISTINCT s) FROM col").fetchone() == (rows, rows * rows / 2, 9)
    assert c.execute("SELECT count(*) FROM cp").fetchone() == (rows + 2,)
    with pytest.raises(errors.InvalidTextRepresentation, match="line 2"):
        copy_in(c, "COPY col (ts, v) FROM STDIN", "2026-01-01 00:00:00\t1\n2026-01-01 00:00:00\tx\n")
    assert copy_out(c, "COPY col TO STDOUT").count(b"\n") == rows
    # rights
    c.execute("CREATE USER copier PASSWORD 'copier-password-1'")
    c.execute("GRANT SELECT ON cp2 TO copier")
    with server.connect("copier", "copier-password-1") as u:
        assert copy_out(u, "COPY cp2 (id) TO STDOUT")
        for sql in ("COPY cp2 (id) FROM STDIN", "COPY cp TO STDOUT", "COPY (SELECT * FROM cp) TO STDOUT", "COPY col FROM STDIN"):
            with pytest.raises(errors.InsufficientPrivilege), u.cursor() as k, k.copy(sql) as p:
                p.write("99\n") if "STDIN" in sql else list(p)
        c.execute("GRANT INSERT ON cp2 TO copier")
        assert copy_in(u, "COPY cp2 (id) FROM STDIN", "99\n") == "COPY 1"
    for t in ("cp", "cp2", "col"):
        c.execute(f"DROP TABLE {t}")
