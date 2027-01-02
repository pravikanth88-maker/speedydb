#!/usr/bin/env python3
"""Kills the server while clients move money between accounts in application tables.

Every transfer is one transaction over two tables: two accounts updated, one line in the ledger.
The server is killed at a random moment, or stops itself at an exact step (src/fault.rs). After
each restart: every confirmed transfer is in the ledger, no client has more than its one
unanswered transfer beyond those, and every balance is its start plus its ledger lines. So
nothing confirmed is lost and no transaction is there in part. Every second client also writes a
line to a column table in the same transaction: that table must hold exactly those transfers, after
each restart and in every query while the clients run. Ledger lines point to their accounts
(foreign keys) and are numbered by a sequence, which must never repeat. Checkpoints run all the time.

    python tests/apptables_crash_test.py [--iters 20] [--seed 1] [--clients 6] [--accounts 20]
"""
import argparse
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from spdb_testutil import find_binary  # noqa: E402
from test_pgwire import Pg, PgError  # noqa: E402

START = 1000
POINTS = ["both_before_decision", "both_after_decision", "rows_after_sync", "rows_before_rename", "rows_before_prune"]


class Server:
    def __init__(self, data, crash=None):
        with socket.socket() as a, socket.socket() as b:
            a.bind(("127.0.0.1", 0))
            b.bind(("127.0.0.1", 0))
            http, self.pg = a.getsockname()[1], b.getsockname()[1]
        env = dict(os.environ, SPEEDYDB_ROWS_CHECKPOINT_MB="0", SPEEDYDB_SETTINGS="off")
        if crash:
            env["SPEEDYDB_CRASH_AT"] = crash
        self.log = open(data.parent / "log.txt", "a")
        self.p = subprocess.Popen([find_binary(), "serve", "--data-dir", str(data), "--http", f"127.0.0.1:{http}", "--pg-port", str(self.pg)], stdout=self.log, stderr=self.log, env=env)
        for _ in range(1200):
            try:
                socket.create_connection(("127.0.0.1", self.pg), timeout=1).close()
                break
            except OSError:
                if crash and self.p.poll() is not None:
                    break  # the step came while it was starting
                assert self.p.poll() is None, "server did not start: " + (data.parent / "log.txt").read_text()[-1500:]
                time.sleep(0.05)
        self.token = dict(x.split() for x in (data / "speedydb.tokens").read_text().splitlines() if x.strip() and x[0] != "#")["admin"]

    def client(self):
        return Pg(self.pg, self.token)

    def end(self):
        self.p.kill()
        self.p.wait()
        self.log.close()


def mover(srv, c, first, accounts, rnd, sent, done, conflicts, ms):
    """Transfers until the server is gone. `sent[c]`: the last one tried, `done[c]`: the last confirmed."""
    n = first
    try:
        pg = srv.client()
        while True:
            a, b = rnd.sample(range(accounts), 2)
            x = rnd.randint(1, 5)
            sent[c] = n
            t = time.perf_counter()
            try:
                pg.q("BEGIN")
                pg.q(f"UPDATE account SET balance = balance - {x} WHERE id = {a}")
                pg.q(f"UPDATE account SET balance = balance + {x} WHERE id = {b}")
                pg.q(f"INSERT INTO ledger (client, n, src, dst, amount) VALUES ({c}, {n}, {a}, {b}, {x})")
                if c % 2:
                    pg.q(f"INSERT INTO journal VALUES (TIMESTAMP '2026-01-01 00:00:00', {c}, {n}, {x})")
                pg.q("COMMIT")
            except PgError as e:
                if e.code not in ("40001", "40P01", "23514"):
                    raise
                conflicts[0] += e.code != "23514"
                pg.q("ROLLBACK")
                continue
            ms.append((time.perf_counter() - t) * 1e3)
            done[c] = n
            n += 1
    except (OSError, ConnectionError):
        pass


def watcher(srv, accounts, wrong, looks):
    """Looks at all tables in one query until the server is gone: never half a transfer."""
    try:
        pg = srv.client()
        while True:
            r = pg.q("SELECT (SELECT sum(balance) FROM account), (SELECT coalesce(sum(amount), 0) FROM ledger WHERE client % 2 = 1), (SELECT coalesce(sum(amount), 0) FROM journal)")[0]
            looks[0] += 1
            if int(r[0]) != accounts * START or int(r[1]) != int(r[2]):
                wrong.append(r)
    except (OSError, ConnectionError):
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--iters", type=int, default=20)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--clients", type=int, default=6)
    ap.add_argument("--accounts", type=int, default=20)
    a = ap.parse_args()
    rnd = random.Random(a.seed)
    root = Path(tempfile.mkdtemp(prefix="speedydb_apptables_"))
    data = root / "data"
    s = Server(data)
    q = s.client()
    q.q("CREATE TABLE account (id INT PRIMARY KEY, balance BIGINT NOT NULL CHECK (balance >= 0))")
    q.q("CREATE TABLE ledger (id BIGSERIAL UNIQUE, client INT, n INT, src INT REFERENCES account, dst INT REFERENCES account, amount BIGINT, PRIMARY KEY (client, n))")
    q.q("CREATE TABLE journal (at TIMESTAMP NOT NULL, client BIGINT, n BIGINT, amount BIGINT) WITH (time = 'at')")
    q.q("INSERT INTO account VALUES " + ",".join(f"({i}, {START})" for i in range(a.accounts)))
    s.end()
    wrong, looks = [], [0]
    next_n, total, conflicts, ms, at_points = [0] * a.clients, 0, [0], [], {}
    for it in range(a.iters):
        point = rnd.choice(POINTS) if rnd.random() < 0.4 else None
        s = Server(data, point and f"{point}:{rnd.randint(1, 40) if point in ('rows_after_sync', 'both_before_decision', 'both_after_decision') else rnd.randint(1, 4)}")
        sent, done = [n - 1 for n in next_n], [n - 1 for n in next_n]
        ts = [threading.Thread(target=mover, args=(s, c, next_n[c], a.accounts, random.Random(rnd.random()), sent, done, conflicts, ms)) for c in range(a.clients)]
        ts.append(threading.Thread(target=watcher, args=(s, a.accounts, wrong, looks)))
        for t in ts:
            t.start()
        try:
            s.p.wait(10 if point else rnd.uniform(0.2, 2.5))
            at_points[point] = at_points.get(point, 0) + 1
        except subprocess.TimeoutExpired:
            pass
        s.end()
        for t in ts:
            t.join(60)
            assert not t.is_alive(), "a client hangs"
        assert not wrong, f"kill {it}: a query saw half a transfer: {wrong[:3]}"
        s = Server(data)
        q = s.client()
        led = [tuple(map(int, r)) for r in q.q("SELECT client, n, src, dst, amount FROM ledger")]
        lines = sorted(tuple(map(int, r)) for r in q.q("SELECT client, n, amount FROM journal"))
        bal = {int(i): int(b) for i, b in q.q("SELECT id, balance FROM account")}
        s.end()
        want = {i: START for i in range(a.accounts)}
        for _, _, x, y, m in led:
            want[x] -= m
            want[y] += m
        assert bal == want, f"kill {it}: balances and ledger differ: {[(i, bal.get(i), want[i]) for i in want if bal.get(i) != want[i]]}"
        both = sorted((c, n, m) for c, n, _, _, m in led if c % 2)
        assert lines == both, f"kill {it}: the column table has {len(lines)} lines, the ledger {len(both)}: {set(lines) ^ set(both)}"
        for c in range(a.clients):
            got = sorted(n for k, n, *_ in led if k == c)
            assert got == list(range(len(got))), f"kill {it}: client {c}: a hole in its ledger"
            assert done[c] + 1 <= len(got) <= sent[c] + 1, f"kill {it}: client {c}: {done[c] + 1} confirmed, {sent[c] + 1} sent, {len(got)} there"
            next_n[c] = len(got)
        total = len(led)
    assert looks[0] > 0, "no query over both kinds of table ever finished"
    ms.sort()
    print(f"PASS: {a.iters} kills ({at_points or 'none'} at exact steps), {total} transfers, all confirmed ones present, every balance right, both kinds of table equal, also in {looks[0]} queries meanwhile; {conflicts[0]} conflicts tried again; a transfer took {ms[len(ms) // 2]:.1f} ms (median)")
    shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
