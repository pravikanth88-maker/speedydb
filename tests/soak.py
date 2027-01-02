"""Everything at once, for a while, with kills (A8).

python tests/soak.py --seconds 60 --seed 1 [--writers 6] [--kill-every 12]

Several writers move money, place orders with their lines, and write application and column tables
in one transaction, while columns and indexes come and go, tables are made and dropped, long
readers check totals, and backups are taken, checked, restored and opened. The server is killed
every few seconds and started again. Checked all the time: totals, no half transaction, every
confirmed row there, no error that is not expected.
"""

import argparse
import collections
import pathlib
import random
import shutil
import tempfile
import threading
import time

import psycopg

from test_rights_standby import Server, run

ACCOUNTS = 20
TOTAL = ACCOUNTS * 1000
E = psycopg.errors
# two writers wanted the same rows (the program tries again)
AGAIN = (E.SerializationFailure, E.DeadlockDetected, E.LockNotAvailable)


class Soak:
    def __init__(self, o):
        self.o, self.top = o, pathlib.Path(tempfile.mkdtemp(prefix="soak-"))
        self.stop, self.bad = threading.Event(), []
        self.sure = collections.defaultdict(set)
        self.n, self.lock = collections.Counter(), threading.Lock()
        self.killing = threading.Event()
        self.ready = threading.Event()
        self.server, self.opened = None, []

    def start(self):
        self.server = Server(self.top / "db", SPEEDYDB_ROWS_CHECKPOINT_MB="1")
        self.opened.append(self.server)
        self.killing.clear()
        self.ready.set()

    def count(self, what):
        with self.lock:
            self.n[what] += 1

    def loop(self, name, step):
        """Runs `step(connection, random)` until the end; a lost connection counts only if there was no kill."""
        r = random.Random(f"{self.o.seed} {name}")
        while not self.stop.is_set():
            self.ready.wait(60)
            s = self.server
            try:
                with s.connect() as c:
                    while not self.stop.is_set():
                        try:
                            step(c, r)
                            self.count(name.split()[0])
                        except AGAIN:
                            self.count("again")
            except (psycopg.OperationalError, OSError) as e:
                if not (self.killing.is_set() or self.server is not s or s.p.poll() is not None):
                    time.sleep(0.5)
                    if not self.killing.is_set() and self.server is s:
                        self.bad.append(f"{name}: {type(e).__name__}: {e}")
                        return self.stop.set()
                time.sleep(0.05)
            except Exception as e:  # noqa: BLE001
                self.bad.append(f"{name}: {type(e).__name__}: {e}")
                return self.stop.set()

    def writer(self, k):
        ids = iter(range(k * 10_000_000, (k + 1) * 10_000_000))

        def step(c, r):
            kind, i = r.choice(["move", "order", "both", "cols", "change"]), next(ids)
            if kind == "move":
                a, b = r.sample(range(1, ACCOUNTS + 1), 2)
                try:
                    with c.transaction():
                        n = r.randint(1, 300)
                        c.execute("UPDATE acct SET bal = bal - %s WHERE id = %s", (n, a))
                        c.execute("UPDATE acct SET bal = bal + %s WHERE id = %s", (n, b))
                except E.CheckViolation:
                    self.count("refused")  # (not enough money)
            elif kind == "order":
                lines = r.randint(1, 5)
                try:
                    with c.transaction():
                        c.execute("INSERT INTO orders (id, acct, lines) VALUES (%s, %s, %s)", (i, r.randint(1, ACCOUNTS + 1), lines))
                        for n in range(lines):
                            c.execute("INSERT INTO line (ord, n) VALUES (%s, %s)", (i, n))
                    self.sure["orders"].add(i)
                except E.ForeignKeyViolation:
                    self.count("refused")  # (no such account)
            elif kind == "both":
                with c.transaction():
                    c.execute("INSERT INTO half VALUES (%s)", (i,))
                    c.execute(f"INSERT INTO other VALUES ('2026-01-01 00:00:00', {i})")
                self.sure["half"].add(i)
                self.sure["other"].add(i)
            elif kind == "cols":
                c.execute(f"INSERT INTO cols VALUES ('2026-01-01 00:00:00', {i})")
                self.sure["cols"].add(i)
            else:
                # an order goes with its lines
                got = c.execute("SELECT id FROM orders WHERE id >= %s ORDER BY id LIMIT 1", (r.randint(k * 10_000_000, i),)).fetchone()
                if got and got[0] // 10_000_000 == k:
                    self.sure["orders"].discard(got[0])
                    c.execute("DELETE FROM orders WHERE id = %s", got)

        return step

    def schema(self, c, r):
        self.tidy(c)
        t = r.choice(["orders", "acct", "half"])
        n = r.randint(1, 1000)
        c.execute(f"ALTER TABLE {t} ADD COLUMN extra{n} INT DEFAULT {n}")
        assert c.execute(f"SELECT count(*) FROM {t} WHERE extra{n} IS DISTINCT FROM {n}").fetchone() == (0,)
        c.execute(f"CREATE INDEX ix{n} ON {t} (extra{n})")
        c.execute(f"DROP INDEX ix{n}")
        c.execute(f"ALTER TABLE {t} DROP COLUMN extra{n}")
        c.execute(f"CREATE TABLE tmp{n} (id INT PRIMARY KEY)")
        c.execute(f"INSERT INTO tmp{n} SELECT id FROM acct")
        assert c.execute(f"SELECT count(*) FROM tmp{n}").fetchone() == (ACCOUNTS,)
        c.execute(f"DROP TABLE tmp{n}")
        time.sleep(r.uniform(0, 0.2))

    def tidy(self, c):
        """What a kill left of the last `schema`."""
        for t in ("orders", "acct", "half"):
            for d in c.execute(f"SELECT * FROM {t} LIMIT 0").description:
                if d.name.startswith("extra"):
                    c.execute(f"ALTER TABLE {t} DROP COLUMN {d.name}")
        for (t,) in c.execute("SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'tmp%'").fetchall():
            c.execute(f"DROP TABLE {t}")

    def whole(self, c):
        """Totals, and no half transaction, in one state of the database."""
        got = c.execute("SELECT sum(bal), count(*) FROM acct").fetchone()
        assert got == (TOTAL, ACCOUNTS), f"money was made or lost: {got}"
        a, b = c.execute("SELECT (SELECT sum(lines) FROM orders), (SELECT count(*) FROM line)").fetchone()
        assert (a or 0) == b, f"orders say {a} lines, there are {b}"
        a, b = c.execute("SELECT (SELECT count(*) FROM half), (SELECT count(*) FROM other)").fetchone()
        assert a == b, f"half a transaction over both kinds of table: {a} and {b}"

    def reader(self, c, r):
        with c.transaction():
            c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            self.whole(c)
            time.sleep(r.uniform(0, 0.3))
            self.whole(c)

    def confirmed(self, c, sure):
        for t, ids in sure.items():
            lost = ids - {x[0] for x in c.execute(f"SELECT id FROM {t}")}
            assert not lost, f"{len(lost)} confirmed rows of {t} are gone, such as {min(lost)}"

    def backup(self, _, r):
        to = self.top / f"bk{time.time_ns()}"
        s = self.server
        # (an order may be deleted meanwhile)
        sure = {t: set(self.sure[t]) for t in ("half", "other", "cols")}
        try:
            s.call(f"/backup?to={str(to).replace(chr(92), '/')}")
        except Exception:
            if self.killing.is_set() or s is not self.server or s.p.poll() is not None:
                raise OSError("killed") from None
            raise AssertionError("backup failed") from None
        for a in (("backup-check", to), ("restore", to, str(to) + "-db")):
            x = run(*a)
            assert x.returncode == 0, f"{a[0]}: {x.stderr}"
        b = Server(pathlib.Path(str(to) + "-db"))
        self.opened.append(b)
        with b.connect() as c:
            self.whole(c)
            self.confirmed(c, sure)
        b.kill()
        shutil.rmtree(to, ignore_errors=True)
        shutil.rmtree(str(to) + "-db", ignore_errors=True)
        time.sleep(1)

    def go(self):
        o, r = self.o, random.Random(self.o.seed)
        self.start()
        with self.server.connect() as c:
            c.execute("CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL CHECK (bal >= 0))")
            c.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, acct INT NOT NULL REFERENCES acct (id), lines INT NOT NULL)")
            c.execute("CREATE TABLE line (ord BIGINT REFERENCES orders (id) ON DELETE CASCADE, n INT, PRIMARY KEY (ord, n))")
            c.execute("CREATE TABLE half (id BIGINT PRIMARY KEY)")
            c.execute(f"INSERT INTO acct SELECT g, 1000 FROM generate_series(1, {ACCOUNTS}) AS s(g)")
            for t in ("cols", "other"):
                c.execute(f"CREATE TABLE {t} (ts TIMESTAMP NOT NULL, id BIGINT) WITH (time = 'ts', value = 'id')")
        jobs = [(f"write {k}", self.writer(k)) for k in range(1, o.writers + 1)]
        jobs += [("read 1", self.reader), ("read 2", self.reader), ("schema", self.schema), ("backup", self.backup)]
        ts = [threading.Thread(target=self.loop, args=j) for j in jobs]
        [t.start() for t in ts]
        end = time.time() + o.seconds
        try:
            while time.time() < end and not self.stop.is_set():
                self.stop.wait(min(r.uniform(0.5, 1.5) * o.kill_every, max(end - time.time(), 0.1)))
                if self.stop.is_set():
                    break
                self.ready.clear()
                self.killing.set()
                self.server.kill()
                self.count("kills")
                time.sleep(0.3)  # (writers note what was confirmed)
                sure = {t: set(v) for t, v in self.sure.items()}
                self.start()
                with self.server.connect() as c:
                    self.whole(c)
                    sure["orders"] = sure.get("orders", set()) & self.sure["orders"]
                    late = {t: v for t, v in sure.items() if t != "orders"}
                    self.confirmed(c, late)
        except Exception as e:  # noqa: BLE001
            self.bad.append(f"after a kill: {type(e).__name__}: {e}")
        self.stop.set()
        self.ready.set()
        [t.join(60) for t in ts]
        if not self.bad:
            with self.server.connect() as c:
                self.whole(c)
                self.confirmed(c, self.sure)
        for s in self.opened:
            if s.p.poll() is None:
                s.kill()
        log = open(str(self.top / "db") + ".log").read()
        if "panicked" in log:
            self.bad.append("the server panicked: " + log[log.index("panicked") :][:500])
        print("FAILED" if self.bad else "ok", dict(self.n))
        for b in self.bad[:5]:
            print(b[:1500])
        if self.bad:
            print(f"kept: {self.top}")
        else:
            shutil.rmtree(self.top, ignore_errors=True)
        return not self.bad


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--seconds", type=int, default=60)
    a.add_argument("--writers", type=int, default=6)
    a.add_argument("--kill-every", type=float, default=12)
    a.add_argument("--seed", type=int, default=1)
    raise SystemExit(not Soak(a.parse_args()).go())
