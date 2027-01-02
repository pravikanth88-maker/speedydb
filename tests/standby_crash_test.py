"""Kills the main server under writes, promotes the standby, and checks what is there (A6).

python tests/standby_crash_test.py --iters 100 --jobs 4 --seed 1

Writers add rows to an application table, to a column table, and to both in one transaction, and
move money between accounts. Nothing confirmed may be missing, no transaction may be there by half.
Some rounds kill the standby first (also in the middle of taking a state) and start it again.
"""

import argparse
import pathlib
import random
import shutil
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

if __name__ != "__main__":
    import pytest

    psycopg = pytest.importorskip("psycopg")
else:
    import psycopg

from test_rights_standby import Server, run


def once(seed):
    r = random.Random(seed)
    top = pathlib.Path(tempfile.mkdtemp(prefix="standby-"))
    all_ = []

    def server(*a, **k):
        all_.append(Server(*a, **k))
        return all_[-1]

    def standby(**env):
        return server(top / "b", "--standby-of", f"127.0.0.1:{main.http}", tokens=main.tokens, **env)

    try:
        main = server(top / "a", SPEEDYDB_SYNC_STANDBY="on", SPEEDYDB_ROWS_CHECKPOINT_MB=str(r.choice([0, 64])))
        second = standby()
        c = main.connect()
        c.execute("CREATE TABLE rows_ (id BIGINT PRIMARY KEY)")
        c.execute("CREATE TABLE half (id BIGINT PRIMARY KEY)")
        c.execute("CREATE TABLE acc (id INT PRIMARY KEY, n INT)")
        c.execute("INSERT INTO acc SELECT g, 100 FROM generate_series(1, 5) AS s(g)")
        for t in ("cols", "other"):
            c.execute(f"CREATE TABLE {t} (ts TIMESTAMP NOT NULL, id BIGINT) WITH (time = 'ts', value = 'id')")
        sure = {"rows_": [], "cols": [], "both": []}
        stop = threading.Event()

        def work(kind, k):
            rr = random.Random(seed * 100 + k)
            try:
                with main.connect() as w:
                    i = k * 10_000_000
                    while not stop.is_set():
                        i += 1
                        if kind == "rows_":
                            w.execute("INSERT INTO rows_ VALUES (%s)", (i,))
                        elif kind == "cols":
                            w.execute(f"INSERT INTO cols VALUES ('2026-01-01 00:00:00', {i})")
                        elif kind == "both":
                            with w.transaction():
                                w.execute(f"INSERT INTO half VALUES ({i})")
                                w.execute(f"INSERT INTO other VALUES ('2026-01-01 00:00:00', {i})")
                        else:
                            a, b = rr.sample(range(1, 6), 2)
                            with w.transaction():
                                w.execute(f"UPDATE acc SET n = n - 1 WHERE id = {a}")
                                w.execute(f"UPDATE acc SET n = n + 1 WHERE id = {b}")
                        if kind in sure:
                            sure[kind].append(i)
            except (psycopg.Error, OSError):
                pass

        kinds = ["rows_", "cols", "both", "both", "move"]
        ts = [threading.Thread(target=work, args=(k, n)) for n, k in enumerate(kinds)]
        [t.start() for t in ts]
        time.sleep(r.uniform(0.3, 1.5))
        if r.random() < 0.5:
            second.kill()
            point = r.choice([None, "standby_before_round", "standby_after_round"])
            if point:
                # (it may end before anyone can connect)
                try:
                    second = standby(SPEEDYDB_CRASH_AT=point)
                    second.p.wait(5)
                except Exception:  # noqa: BLE001
                    pass
                second.p.kill()
                all_[-1].p.kill()
                all_[-1].p.wait(10)
            second = standby()
            time.sleep(r.uniform(0.2, 1.0))
        # what readers of the standby see is whole at every moment
        try:
            with second.connect() as q:
                for _ in range(25):
                    got = q.execute("SELECT sum(n), count(*) FROM acc").fetchone()
                    assert got == (500, 5), f"a reader of the standby sees half a transfer: {got}"
                    both = q.execute("SELECT (SELECT count(*) FROM half), (SELECT count(*) FROM other)").fetchone()
                    assert both[0] == both[1], f"a reader of the standby sees half a transaction: {both}"
        except psycopg.Error:
            pass
        first, then = (main, second) if r.random() < 0.8 else (second, main)
        first.kill()
        time.sleep(r.uniform(0, 0.3))
        then.kill()
        stop.set()
        [t.join(30) for t in ts]
        for _ in range(r.choice([1, 2])):  # (a second time does no harm)
            x = run("promote", top / "b")
            assert x.returncode == 0, x.stderr
        n = server(top / "b", tokens=main.tokens).connect()
        ids = {t: {x[0] for x in n.execute(f"SELECT id FROM {t}")} for t in ("rows_", "cols", "half", "other")}
        for kind, t in (("rows_", "rows_"), ("cols", "cols"), ("both", "half"), ("both", "other")):
            lost = set(sure[kind]) - ids[t]
            assert not lost, f"{len(lost)} confirmed rows of {t} are lost, such as {min(lost)}"
        assert ids["half"] == ids["other"], f"half a transaction: {sorted(ids['half'] ^ ids['other'])[:5]}"
        got = n.execute("SELECT sum(n), count(*) FROM acc").fetchone()
        assert got == (500, 5), f"half a transfer: {got}"
        return {k: len(v) for k, v in sure.items()}
    except BaseException as e:
        logs = "\n".join(open(str(top / d) + ".log").read()[-1500:] for d in "ab" if pathlib.Path(str(top / d) + ".log").exists())
        raise RuntimeError(f"seed {seed}: {type(e).__name__} {e}\n{logs}") from e
    finally:
        for s in all_:
            if s.p.poll() is None:
                s.kill()
        shutil.rmtree(top, ignore_errors=True)


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--iters", type=int, default=10)
    a.add_argument("--jobs", type=int, default=4)
    a.add_argument("--seed", type=int, default=1)
    o = a.parse_args()
    total, bad = {}, []
    with ThreadPoolExecutor(o.jobs) as p:
        for f in [p.submit(once, o.seed * 1000 + i) for i in range(o.iters)]:
            try:
                for k, v in f.result().items():
                    total[k] = total.get(k, 0) + v
            except RuntimeError as e:
                bad.append(str(e))
    for b in bad[:3]:
        print(b[:3000])
    print(f"{o.iters - len(bad)} of {o.iters} passed; confirmed: {total}")
    raise SystemExit(bool(bad))
