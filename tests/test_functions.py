"""Functions, procedures, DO blocks and triggers (A7), on a real server."""

import threading
import time

import pytest

psycopg = pytest.importorskip("psycopg")

from test_rights_standby import pytestmark, start  # noqa: F401


@pytest.fixture()
def db(start):
    s = start("f")
    c = s.connect()
    c.server = s
    return c


def one(c, sql, *a):
    r = c.execute(sql, a or None).fetchall()
    return r[0][0] if len(r) == 1 and len(r[0]) == 1 else r


def fails(c, code, sql, *a):
    with pytest.raises(psycopg.Error) as e:
        c.execute(sql, a or None)
    assert e.value.sqlstate == code, (e.value.sqlstate, str(e.value))
    return str(e.value)


def test_functions_in_queries(db):
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT, note TEXT)")
    db.execute("INSERT INTO t SELECT g, g * 10, 'n' || g FROM generate_series(1, 5) AS s(g)")
    db.execute("CREATE FUNCTION twice(a INT) RETURNS INT LANGUAGE sql AS $$ SELECT a * 2 $$")
    db.execute("""CREATE FUNCTION total(low INT, high INT DEFAULT 100) RETURNS BIGINT LANGUAGE plpgsql AS $$
        DECLARE s BIGINT;
        BEGIN SELECT sum(v) INTO s FROM t WHERE id BETWEEN low AND high; RETURN s; END $$""")
    assert one(db, "SELECT twice(21)") == 42
    assert one(db, "SELECT twice(NULL)") is None
    assert one(db, "SELECT total(2, 3)") == 50
    assert one(db, "SELECT total(4)") == 90
    assert one(db, "SELECT id, twice(v) AS d FROM t WHERE twice(id) > 6 ORDER BY id") == [(4, 80), (5, 100)]
    assert one(db, "SELECT twice(%s)", 4) == 8
    assert db.execute("SELECT twice(id) FROM t").description[0].name == "twice"
    assert db.execute("UPDATE t SET v = twice(v) WHERE total(id, id) = 50").rowcount == 1
    assert one(db, "SELECT v FROM t WHERE id = 5") == 100
    db.execute("INSERT INTO t VALUES (6, twice(7), 'x')")
    assert one(db, "SELECT v FROM t WHERE id = 6") == 14
    fails(db, "42723", "CREATE FUNCTION twice(a INT) RETURNS INT LANGUAGE sql AS 'SELECT 1'")
    db.execute("CREATE OR REPLACE FUNCTION twice(a INT) RETURNS INT LANGUAGE sql AS 'SELECT a + a + 1'")
    assert one(db, "SELECT twice(1)") == 3
    db.execute("DROP FUNCTION twice")
    with pytest.raises(psycopg.Error):
        db.execute("SELECT twice(1)")
    db.execute("DROP FUNCTION IF EXISTS twice")


def test_language(db):
    db.execute("""CREATE FUNCTION f(n INT) RETURNS TEXT LANGUAGE plpgsql AS $$
        DECLARE out TEXT := ''; k INT := 0; r RECORD; c CONSTANT INT := 3; a INT[] := ARRAY[1, 2, 3];
        BEGIN
            FOR i IN 1..n LOOP
                CONTINUE WHEN i % 2 = 0;
                EXIT WHEN i > 7;
                out := out || i;
            END LOOP;
            FOR i IN REVERSE 6..1 BY 2 LOOP out := out || '-' || i; END LOOP;
            WHILE k < c LOOP k := k + 1; END LOOP;
            <<outside>> LOOP LOOP EXIT outside; END LOOP; END LOOP;
            FOR r IN SELECT g, g * g AS q FROM generate_series(1, 3) AS s(g) ORDER BY g LOOP
                out := out || ' ' || r.g || ':' || r.q;
            END LOOP;
            FOREACH k IN ARRAY a LOOP out := out || '/' || k; END LOOP;
            IF n > 100 THEN out := out || ' big'; ELSIF n > 5 THEN out := out || ' mid'; ELSE out := out || ' small'; END IF;
            CASE n WHEN 1, 2 THEN out := out || ' one'; WHEN 9 THEN out := out || ' nine'; ELSE NULL; END CASE;
            RETURN out;
        END $$""")
    assert one(db, "SELECT f(9)") == "1357-6-4-2 1:1 2:4 3:9/1/2/3 mid nine"
    # rounding, dynamic SQL, quoting
    db.execute("""CREATE FUNCTION g(t TEXT) RETURNS TEXT LANGUAGE plpgsql AS $$
        DECLARE i INT; j INT; s TEXT; d NUMERIC(10, 2) := 1.005; b BOOLEAN;
        BEGIN
            i := 2.5 * 1.0; EXECUTE 'SELECT $1 + $2' INTO j USING 3, 4;
            EXECUTE format('SELECT %L::text || %s', t, 5) INTO s;
            SELECT count(*) INTO i FROM generate_series(1, 4) AS q(x) WHERE x > 1;
            PERFORM 1 WHERE false; b := FOUND;
            RETURN i || ',' || j || ',' || s || ',' || d || ',' || b;
        END $$""")
    assert one(db, "SELECT g('it''s')") == "3,7,it's5,1.01,false"
    # a mistake in the body is found at CREATE
    fails(db, "42601", "CREATE FUNCTION bad() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETRUN 1 +; END $$")
    fails(db, "0A000", "CREATE FUNCTION many() RETURNS SETOF INT LANGUAGE sql AS 'SELECT 1'")
    # a variable with a column's name is not guessed
    db.execute("CREATE TABLE amb (id INT PRIMARY KEY)")
    db.execute("CREATE FUNCTION h(id INT) RETURNS BIGINT LANGUAGE plpgsql AS $$ DECLARE n BIGINT; BEGIN SELECT count(*) INTO n FROM amb WHERE id = 1; RETURN n; END $$")
    fails(db, "42702", "SELECT h(1)")
    # endless calls stop
    db.execute("CREATE FUNCTION deep(n INT) RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN deep(n + 1); END $$")
    fails(db, "54001", "SELECT deep(1)")
    db.execute("CREATE FUNCTION fact(n INT) RETURNS BIGINT LANGUAGE plpgsql AS $$ BEGIN IF n <= 1 THEN RETURN 1; END IF; RETURN n * fact(n - 1); END $$")
    assert one(db, "SELECT fact(15)") == 1307674368000


def test_blocks_change_and_roll_back(db):
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    db.execute("DO $$ BEGIN FOR i IN 1..10 LOOP INSERT INTO t VALUES (i, i); END LOOP; UPDATE t SET v = v + 1 WHERE id > 5; DELETE FROM t WHERE id = 1; END $$")
    assert one(db, "SELECT count(*), sum(v) FROM t") == [(9, 59)]
    # the whole block goes when it fails
    fails(db, "23505", "DO $$ BEGIN INSERT INTO t VALUES (100, 1); INSERT INTO t VALUES (2, 1); END $$")
    assert one(db, "SELECT count(*) FROM t") == 9
    # inside a transaction
    db.execute("BEGIN")
    db.execute("DO $$ BEGIN DELETE FROM t; END $$")
    assert one(db, "SELECT count(*) FROM t") == 0
    db.execute("ROLLBACK")
    assert one(db, "SELECT count(*) FROM t") == 9
    # a handler keeps what came before its block and undoes the block
    db.execute("""DO $$ DECLARE m TEXT; BEGIN
        INSERT INTO t VALUES (200, 0);
        BEGIN INSERT INTO t VALUES (201, 0); INSERT INTO t VALUES (2, 0);
        EXCEPTION WHEN unique_violation THEN GET STACKED DIAGNOSTICS m = MESSAGE_TEXT; INSERT INTO t VALUES (202, length(m)); END;
    END $$""")
    assert [r[0] for r in db.execute("SELECT id FROM t WHERE id >= 200 ORDER BY id")] == [200, 202]
    # own codes, notices
    said = []
    db.add_notice_handler(lambda d: said.append((d.severity, d.message_primary)))
    db.execute("DO $$ BEGIN RAISE NOTICE 'row % of %%', 7; RAISE WARNING 'careful'; END $$")
    assert said == [("NOTICE", "row 7 of %"), ("WARNING", "careful")]
    assert "no stock" in fails(db, "S0001", "DO $$ BEGIN RAISE EXCEPTION 'no stock for %', 5 USING ERRCODE = 'S0001'; END $$")
    fails(db, "P0001", "DO $$ BEGIN RAISE EXCEPTION 'plain'; END $$")
    fails(db, "22012", "DO $$ DECLARE a INT := 0; BEGIN a := 1 / a; END $$")
    # procedures
    db.execute("CREATE PROCEDURE clear(low INT) LANGUAGE plpgsql AS $$ BEGIN DELETE FROM t WHERE id >= low; END $$")
    db.execute("CALL clear(200)")
    assert one(db, "SELECT count(*) FROM t") == 9
    db.execute("CALL clear(%s)", (10,))
    assert one(db, "SELECT count(*) FROM t") == 8


def test_triggers(db):
    db.execute("CREATE TABLE item (id INT PRIMARY KEY, price INT, changed INT DEFAULT 0)")
    db.execute("CREATE TABLE audit (n BIGSERIAL PRIMARY KEY, op TEXT, tab TEXT, old_row JSONB, new_row JSONB)")
    db.execute("""CREATE FUNCTION stamp() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NEW.price < 0 THEN RETURN NULL; END IF;
        IF TG_OP = 'UPDATE' THEN NEW.changed := OLD.changed + 1; END IF; RETURN NEW; END $$""")
    db.execute("""CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF TG_OP = 'DELETE' THEN INSERT INTO audit (op, tab, old_row) VALUES (TG_OP, TG_TABLE_NAME, to_jsonb(OLD));
        ELSIF TG_OP = 'INSERT' THEN INSERT INTO audit (op, tab, new_row) VALUES (TG_OP, TG_TABLE_NAME, to_jsonb(NEW));
        ELSE INSERT INTO audit (op, tab, old_row, new_row) VALUES (TG_OP, TG_TABLE_NAME, to_jsonb(OLD), to_jsonb(NEW)); END IF;
        RETURN NULL; END $$""")
    db.execute("CREATE TRIGGER a_stamp BEFORE INSERT OR UPDATE ON item FOR EACH ROW EXECUTE FUNCTION stamp()")
    db.execute("CREATE TRIGGER b_note AFTER INSERT OR UPDATE OR DELETE ON item FOR EACH ROW EXECUTE FUNCTION note()")
    assert db.execute("INSERT INTO item (id, price) VALUES (1, 10), (2, -5), (3, 30)").rowcount == 2
    assert one(db, "UPDATE item SET price = price + 1 WHERE id = 1 RETURNING changed") == 1
    db.execute("DELETE FROM item WHERE id = 3")
    assert [r[0] for r in db.execute("SELECT op FROM audit ORDER BY n")] == ["INSERT", "INSERT", "UPDATE", "DELETE"]
    assert one(db, "SELECT new_row ->> 'price' FROM audit WHERE op = 'UPDATE'") == "11"
    # WHEN, UPDATE OF, statement level
    db.execute("CREATE TABLE hits (id BIGSERIAL PRIMARY KEY, k TEXT)")
    db.execute("CREATE FUNCTION hit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO hits (k) VALUES (TG_NAME); RETURN NULL; END $$")
    db.execute("CREATE TRIGGER c_of AFTER UPDATE OF price ON item FOR EACH ROW WHEN (OLD.price IS DISTINCT FROM NEW.price) EXECUTE FUNCTION hit()")
    db.execute("CREATE TRIGGER d_all AFTER UPDATE ON item FOR EACH STATEMENT EXECUTE FUNCTION hit()")
    db.execute("UPDATE item SET changed = 5")
    db.execute("UPDATE item SET price = price")
    db.execute("UPDATE item SET price = 99")
    db.execute("UPDATE item SET price = 1 WHERE id = 77")
    assert [r[0] for r in db.execute("SELECT k FROM hits ORDER BY id")] == ["d_all", "d_all", "c_of", "d_all", "d_all"]
    fails(db, "2BP01", "DROP FUNCTION hit()")
    # an error in a trigger takes the statement back
    db.execute("CREATE FUNCTION never() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'locked' USING ERRCODE = '55006'; END $$")
    db.execute("CREATE TRIGGER e_never BEFORE DELETE ON item FOR EACH ROW EXECUTE FUNCTION never()")
    fails(db, "55006", "DELETE FROM item")
    assert one(db, "SELECT count(*) FROM item") == 1
    # kept over a restart, from the log and from a checkpoint
    db.close()


def test_kept_after_kill(start, tmp_path):
    s = start("k")
    c = s.connect()
    c.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    c.execute("CREATE FUNCTION up() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := NEW.v + 1; RETURN NEW; END $$")
    c.execute("CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION up()")
    c.execute("CREATE FUNCTION plus(a INT) RETURNS INT LANGUAGE sql AS 'SELECT a + 1'")
    c.execute("INSERT INTO t VALUES (1, 1)")
    s.kill()
    for n in (2, 3):  # (the second start reads a checkpoint, if the first made one)
        s = start("k")
        c = s.connect()
        c.execute("INSERT INTO t VALUES (%s, plus(%s))", (n, n))
        assert one(c, "SELECT v FROM t WHERE id = %s", n) == n + 2
        s.kill()
    s = start("k")
    c = s.connect()
    c.execute("DROP TABLE t")
    c.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    c.execute("INSERT INTO t VALUES (1, 1)")
    assert one(c, "SELECT v FROM t") == 1  # its triggers went with the old table


def test_cascades_fire(db):
    db.execute("CREATE TABLE a (id INT PRIMARY KEY)")
    db.execute("CREATE TABLE b (id INT PRIMARY KEY, a INT REFERENCES a (id) ON DELETE CASCADE)")
    db.execute("CREATE TABLE gone (id INT PRIMARY KEY)")
    db.execute("CREATE FUNCTION g() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO gone VALUES (OLD.id); RETURN OLD; END $$")
    db.execute("CREATE TRIGGER t AFTER DELETE ON b FOR EACH ROW EXECUTE FUNCTION g()")
    db.execute("INSERT INTO a VALUES (1), (2)")
    db.execute("INSERT INTO b VALUES (10, 1), (11, 1), (12, 2)")
    db.execute("DELETE FROM a WHERE id = 1")
    assert [r[0] for r in db.execute("SELECT id FROM gone ORDER BY id")] == [10, 11]


def test_rights_inside(db):
    db.execute("CREATE TABLE secret (id INT PRIMARY KEY, v INT)")
    db.execute("INSERT INTO secret VALUES (1, 42)")
    db.execute("CREATE FUNCTION peek() RETURNS INT LANGUAGE plpgsql AS $$ DECLARE r INT; BEGIN SELECT v INTO r FROM secret WHERE id = 1; RETURN r; END $$")
    db.execute("CREATE USER ann WITH PASSWORD 'ann-test-pw'")
    ann = db.server.connect("ann", "ann-test-pw")
    fails(ann, "42501", "SELECT peek()")
    fails(ann, "42501", "DO $$ BEGIN DELETE FROM secret; END $$")
    fails(ann, "42501", "DO $$ BEGIN EXECUTE 'DELETE FROM secret'; END $$")
    db.execute("GRANT SELECT ON secret TO ann")
    assert one(ann, "SELECT peek()") == 42
    fails(ann, "42501", "DO $$ BEGIN DELETE FROM secret; END $$")


def test_endless_loop_can_be_cancelled(db):
    db.execute("CREATE FUNCTION forever() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN LOOP NULL; END LOOP; END $$")
    for sql in ("DO $$ BEGIN LOOP NULL; END LOOP; END $$", "SELECT forever()"):
        threading.Timer(0.5, db.cancel).start()
        t = time.time()
        fails(db, "57014", sql)
        assert time.time() - t < 10
        assert one(db, "SELECT 1") == 1


def test_decimals_as_written(db):
    db.execute("CREATE TABLE d (id INT PRIMARY KEY, x NUMERIC(10, 2))")
    db.execute("INSERT INTO d VALUES (1, 1.005), (2, 2.675), (3, -1.005)")
    db.execute("UPDATE d SET x = 1.115 WHERE id = 2")
    assert [str(r[0]) for r in db.execute("SELECT x FROM d ORDER BY id")] == ["1.01", "1.12", "-1.01"]
    assert str(one(db, "SELECT CAST(1.005 AS NUMERIC(10, 2))")) == "1.01"


def test_many_at_once(db):
    db.execute("CREATE TABLE n (id INT PRIMARY KEY, v INT)")
    db.execute("INSERT INTO n VALUES (1, 0)")
    db.execute("CREATE FUNCTION add() RETURNS INT LANGUAGE plpgsql AS $$ DECLARE r INT; BEGIN UPDATE n SET v = v + 1 WHERE id = 1 RETURNING v INTO r; RETURN r; END $$")
    bad = []

    def work():
        try:
            c = db.server.connect()
            for _ in range(20):
                c.execute("SELECT add()")
        except Exception as e:  # noqa: BLE001
            bad.append(e)

    ts = [threading.Thread(target=work) for _ in range(6)]
    [t.start() for t in ts]
    [t.join(60) for t in ts]
    assert not bad
    assert one(db, "SELECT v FROM n") == 120
