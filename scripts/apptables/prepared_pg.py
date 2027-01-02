"""Prepared statements against PostgreSQL 16: each text is run again and again with other values and
types, in and outside transactions, with tables changed in between. Rows, column names and types,
the number of rows changed and the error codes must agree; so must the tables afterwards.

    SPEEDYDB_BIN=.. python scripts/apptables/prepared_pg.py [rounds] [seed]"""
import datetime as dt
import pathlib
import random
import shutil
import sys
import tempfile
from decimal import Decimal as D

import psycopg

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "tests"), str(pathlib.Path(__file__).parent)]
from pg16 import Pg  # noqa: E402
from test_rights_standby import Server  # noqa: E402

MAKE = """CREATE TABLE t (id INT PRIMARY KEY, a BIGINT, b NUMERIC(10,2), c DOUBLE PRECISION, s TEXT, d DATE, ts TIMESTAMP, f BOOLEAN, m SMALLINT);
CREATE INDEX t_a ON t (a, m);
CREATE INDEX t_s ON t (s);
CREATE INDEX t_b ON t (b);
CREATE INDEX t_c ON t (c);
CREATE INDEX t_d ON t (d);
CREATE TABLE u (id INT PRIMARY KEY, t_id INT REFERENCES t (id) ON DELETE CASCADE, n INT DEFAULT 7 CHECK (n < 1000), v VARCHAR(5), at TIMESTAMP DEFAULT now());
CREATE INDEX u_t ON u (t_id)"""
I, N, F, S, DAY, TS, B = "INdnx", "Ndnx", "Fdnx", "Snx", "Dx", "Tx", "Bx"
# a text, and for each value the kinds it may be of
TEXTS = [
    ("SELECT * FROM t WHERE id = %s", "I"), ("SELECT id, a + %s, a * 2 FROM t WHERE id = %s", "II"),
    ("SELECT id, b FROM t WHERE b = %s ORDER BY id", "N"), ("SELECT id, b * %s, b + %s FROM t WHERE id = %s", "NFI"),
    ("SELECT id, b - %s FROM t WHERE id = %s", "FI"), ("SELECT id, c, c / %s FROM t WHERE c = %s ORDER BY id", "FF"),
    ("SELECT id FROM t WHERE id = %s AND b > %s", "IF"), ("SELECT id FROM t WHERE id = %s AND c > %s", "IF"),
    ("SELECT id, s FROM t WHERE s = %s ORDER BY id", "S"), ("SELECT id, s || %s FROM t WHERE id = %s", "SI"),
    ("SELECT id, d FROM t WHERE d = %s ORDER BY id", "Y"), ("SELECT id, ts FROM t WHERE id = %s AND ts >= %s", "IT"),
    ("SELECT count(*), sum(b), max(c), min(s) FROM t WHERE a = %s", "I"), ("SELECT count(*) FROM t WHERE a = %s AND m = %s", "II"),
    ("SELECT id FROM t WHERE a = %s ORDER BY id DESC LIMIT 2", "I"), ("SELECT id FROM t WHERE a = %s AND f = %s ORDER BY id", "IB"),
    ("SELECT id FROM t WHERE a = %s AND id IN (%s, %s) ORDER BY id", "III"), ("SELECT id FROM t WHERE a = %s AND id BETWEEN %s AND %s ORDER BY id", "III"),
    ("SELECT CASE WHEN a > %s THEN 'more' ELSE s END FROM t WHERE id = %s", "II"),
    ("SELECT id, a / %s FROM t WHERE id = %s", "II"),
    ("SELECT t.id, u.id FROM t JOIN u ON u.t_id = t.id WHERE t.id = %s ORDER BY 2", "I"),
    ("UPDATE t SET a = a + %s WHERE id = %s", "II"), ("UPDATE t SET b = b + %s, c = %s WHERE id = %s RETURNING id, b, c", "FFI"),
    ("UPDATE t SET b = %s, s = %s WHERE a = %s", "NSI"), ("UPDATE t SET d = %s, ts = %s, f = %s WHERE id = %s RETURNING *", "YTBI"),
    ("UPDATE t SET a = CASE WHEN a >= %s THEN a - %s ELSE a - %s + 91 END WHERE id = %s", "IIII"),
    ("UPDATE t SET m = %s WHERE id = %s RETURNING m", "II"),
    ("INSERT INTO t VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)", "IINFSYTBI"), ("INSERT INTO t (id, b, c) VALUES (%s, %s, %s) RETURNING id, b, c", "IFN"),
    ("INSERT INTO t (id, a) VALUES (%s, %s), (%s, %s)", "IIII"), ("INSERT INTO t (id, s) VALUES (%s, %s) ON CONFLICT (id) DO UPDATE SET s = excluded.s RETURNING s", "IS"),
    ("INSERT INTO u (id, t_id, v) VALUES (%s, %s, %s) RETURNING id, t_id, n, v", "IIS"), ("INSERT INTO u (id, t_id, n) VALUES (%s, %s, %s)", "III"),
    ("DELETE FROM t WHERE id = %s", "I"), ("DELETE FROM u WHERE t_id = %s RETURNING id", "I"),
    ("SELECT id, a FROM t WHERE id = %s FOR UPDATE", "I"), ("SELECT id FROM t WHERE a = %s ORDER BY id LIMIT 1 FOR UPDATE", "I"),
]
CHANGES = ["ALTER TABLE t ADD COLUMN IF NOT EXISTS extra INT DEFAULT 5", "ALTER TABLE t DROP COLUMN IF EXISTS extra", "ALTER TABLE t ALTER COLUMN a TYPE NUMERIC(20,1)", "ALTER TABLE t ALTER COLUMN a TYPE BIGINT",
           "DROP INDEX t_s", "CREATE INDEX t_s ON t (s)", "ALTER TABLE t RENAME TO t9; ALTER TABLE t9 RENAME TO t"]


def value(r, k):
    if r.random() < 0.08:
        return None
    if k == "I":
        return r.choice([r.randint(0, 30), r.randint(0, 30), r.randint(0, 30), r.randint(-3, 3), 40000, 3_000_000_000])
    if k == "N":
        return D(r.choice(["1.50", "2", "0", "-3.25", "10.005", "99999999.99", "7.5", "0.10"]))
    if k == "F":
        return r.choice([1.5, 2.0, 0.1, -3.25, 0.30000000000000004, 1e15, 10.005, 5.0])
    if k == "S":
        return r.choice(["a", "b'c", "", "long text", "$1", "é", "abc"])
    if k == "Y":
        return dt.date(2026, 1, r.randint(1, 5))
    if k == "T":
        return dt.datetime(2026, 1, r.randint(1, 5), r.randint(0, 23), 0, 0, r.choice([0, 250000]))
    return r.random() < 0.5


def main():
    rounds, seed = int(sys.argv[1]) if len(sys.argv) > 1 else 3000, int(sys.argv[2]) if len(sys.argv) > 2 else 1
    r = random.Random(seed)
    top = pathlib.Path(tempfile.mkdtemp())
    server = Server(top / "a")
    bad, ran, failed, seen = 0, 0, 0, {}
    try:
        with Pg() as pg:
            cs = [psycopg.connect(pg.dsn, autocommit=True, prepare_threshold=0), server.connect()]
            cs[1].autocommit, cs[1].prepare_threshold = True, 0
            for c in cs:
                for s in MAKE.split(";"):
                    c.execute(s)
                for i in range(25):
                    c.execute("INSERT INTO t VALUES (%s, %s, %s, %s, %s, '2026-01-02', '2026-01-02 03:00', %s, %s)", (i, i % 4, D(i) / 4, i / 2, "abc"[i % 3], i % 2 == 0, i % 3))
                    c.execute("INSERT INTO u (id, t_id) VALUES (%s, %s)", (i, i // 2))
            inside = False

            def one(c, sql, args, binary):
                try:
                    q = c.execute(sql, args, binary=binary)
                    d = q.description and [(x.name, x.type_code) for x in q.description]
                    return ("ok", d, q.fetchall() if d else None, q.rowcount)
                except psycopg.Error as e:
                    return ("error", e.sqlstate)

            def both(sql, args=None, binary=False):
                nonlocal bad, ran, failed
                a, b = (one(c, sql, args, binary) for c in cs)
                ran += 1
                failed += a[0] == "error"
                if a != b:
                    kind = (sql, a[0], b[0], a[1] if a[0] == "error" else "", b[1] if b[0] == "error" else "")
                    seen.setdefault(kind, []).append((args, binary, a, b))
                    bad += 1
                return a[0] == b[0]

            for n in range(rounds):
                if not inside and r.random() < 0.004:
                    for s in r.choice(CHANGES).split("; "):
                        one(cs[0], s, None, False), one(cs[1], s, None, False)
                if not inside and r.random() < 0.1:
                    inside = both("BEGIN")
                elif inside and r.random() < 0.2:
                    both(r.choice(["COMMIT", "COMMIT", "ROLLBACK"]))
                    inside = False
                sql, kinds = r.choice(TEXTS if inside else [t for t in TEXTS if "FOR UPDATE" not in t[0]])
                args = [value(r, k) for k in kinds]
                sql = sql if r.random() < 0.7 else sql.replace("%s", "%b")
                same = both(sql, args, r.random() < 0.3)
                if not same or inside and cs[0].info.transaction_status.name == "INERROR":
                    [one(c, "ROLLBACK", None, False) for c in cs]
                    inside = False
                if n % 200 == 0 and not inside or not same:
                    # from equal tables again
                    x, y = (c.execute("SELECT id, a, b, c, s, d, ts, f, m FROM t ORDER BY id").fetchall() for c in cs)
                    if x != y:
                        if same:
                            print("tables differ", [p for p in zip(x, y) if p[0] != p[1]][:3])
                            bad += 1
                        for c in cs:
                            c.execute("DELETE FROM u"), c.execute("DELETE FROM t")
                            for row in x:
                                c.execute("INSERT INTO t (id, a, b, c, s, d, ts, f, m) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)", row)
            [c.close() for c in cs]
    finally:
        server.kill()
        shutil.rmtree(top, ignore_errors=True)
    for k, v in sorted(seen.items(), key=lambda x: -len(x[1])):
        args, binary, a, b = v[0]
        print(f"{len(v)} x {k[0]}\n    {args} binary={binary}\n    PostgreSQL {str(a)[:300]}\n    SpeedyDB   {str(b)[:300]}")
    print(f"{ran} statements ({failed} fail in PostgreSQL), {bad} differ")
    return bad > 0


if __name__ == "__main__":
    sys.exit(main())
