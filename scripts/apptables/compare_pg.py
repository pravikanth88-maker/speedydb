"""The same statements on SpeedyDB and PostgreSQL 16: rows, row counts and error codes must agree.

SPEEDYDB_BIN=.. python scripts/apptables/compare_pg.py [part of a script's name]

Each script runs in one connection with fresh tables. Rows are compared in order if the statement
has ORDER BY. `0A000` and other "not supported" errors of SpeedyDB are listed apart from wrong answers.
"""

import pathlib
import shutil
import sys
import tempfile

import psycopg

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "tests"))
from pg16 import Pg  # noqa: E402
from test_rights_standby import Server  # noqa: E402

SCRIPTS = pathlib.Path(__file__).with_name("compare_pg.sql")


def scripts():
    """`-- name` starts a script; statements end with `;;`."""
    out = []
    for part in SCRIPTS.read_text(encoding="utf8").split("\n--- ")[1:]:
        name, body = part.split("\n", 1)
        out.append((name.strip(), [s.strip() for s in body.split(";;") if s.strip()]))
    return out


def run(c, q):
    notes = []
    c.add_notice_handler(h := lambda d: notes.append(d.message_primary))
    try:
        r = c.execute(q)
        rows = r.fetchall() if r.description else None
        if rows is not None and "order by" not in q.lower():
            rows = sorted(rows, key=repr)
        names = [d.name for d in r.description] if r.description else None
        return ("ok", rows, names, r.statusmessage, notes)
    except psycopg.Error as e:
        return ("error", e.sqlstate, str(e).split("\n")[0], notes)
    finally:
        c.remove_notice_handler(h)


def main():
    only = sys.argv[1] if len(sys.argv) > 1 else ""
    top = pathlib.Path(tempfile.mkdtemp(prefix="cmp-"))
    servers = []
    n = same = 0
    try:
        with Pg() as p:
            for i, (name, body) in enumerate(scripts()):
                if only not in name:
                    continue
                servers.append(s := Server(top / f"s{i}"))
                with psycopg.connect(p.dsn, autocommit=True) as boss:
                    boss.execute(f"CREATE DATABASE s{i}")
                with psycopg.connect(p.dsn.replace("dbname=postgres", f"dbname=s{i}"), autocommit=True) as a, s.connect() as b:
                    for q in body:
                        n += 1
                        x, y = run(a, q), run(b, q)
                        key = lambda z: (z[0], z[1], *z[2:]) if z[0] == "ok" else (z[0], z[1], z[3])  # noqa: E731
                        if key(x) == key(y):
                            same += 1
                            continue
                        kind = "WRONG" if y[0] == "ok" else "REFUSED" if x[0] == "ok" else "CODE"
                        print(f"{kind} [{name}] {' '.join(q.split())[:170]}\n    PG {str(x[1:])[:190]}\n    SP {str(y[1:])[:190]}")
                        if b.closed:
                            print("    (SpeedyDB closed the connection)")
                            break
    finally:
        for s in servers:
            s.kill()
            print(*[x for x in open(s.log).read().split("\n") if "panicked" in x][:3], sep="", end="")
        shutil.rmtree(top, ignore_errors=True)
    print(f"{same} of {n} statements agree")
    raise SystemExit(same != n)


if __name__ == "__main__":
    main()
