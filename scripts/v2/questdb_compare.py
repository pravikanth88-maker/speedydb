"""SpeedyDB against QuestDB on one computer: the same random trades sent by the same clients, then the
same ten time-series queries, every answer compared. Runs natively on Windows and Linux.

    python scripts/v2/questdb_compare.py --bin <speedydb> --java <questdb>/bin/java --work <empty folder> --out x.json
        [--rows 20000000] [--clients 8] [--batch 10000] [--rounds 5]

Arms: `speedydb` acknowledges a batch when it is on the disk (fsync), as always; `questdb_sync` does the same
(commit mode sync); `questdb` runs with its own default, which acknowledges before the data is on the disk.
Each body is made before the clock starts. Every client keeps its connection where the server allows it (QuestDB; SpeedyDB closes it after each answer). QuestDB gets line protocol over HTTP, its own fast way in;
SpeedyDB gets CSV. One server runs at a time; queries run once the rows are in place (SpeedyDB: folded).
QuestDB listens on this computer only, with its usage reports off.
"""
import argparse
import http.client as http_client
import json
import math
import multiprocessing as mp
import os
import shutil
import socket
import statistics as st
import subprocess
import time
import urllib.parse
from pathlib import Path

T0 = 1_767_225_600_000_000  # 2026-01-01 in microseconds
STEP = 4_000  # microseconds between trades: 20M rows are about 22 hours


KEPT = {}


def http(url, data=None, headers=None):
    """One request on this process's connection to the server, opened again if the server closed it.
    No timeout: on Windows, connecting with one waits for a tick of the timer (about 15 ms) unless
    something has made the timer finer, which happened with QuestDB running and not with SpeedyDB."""
    host, path = url[7:].split("/", 1)
    c = KEPT.setdefault(host, http_client.HTTPConnection(host))
    try:
        c.request("GET" if data is None else "POST", "/" + path, data, headers or {})
        r = c.getresponse()
        body = r.read()
    except (OSError, http_client.HTTPException):
        c.close()
        raise
    if r.status >= 300:
        raise RuntimeError(f"HTTP {r.status}: {body[:300].decode(errors='replace')}")
    return body


def bodies(kind, client, clients, batch, batches):
    """This client's batches: times in order with a little jitter, 500 symbols, prices as random walks."""
    import numpy as np
    out = []
    for b in range(client, batches, clients):
        r = np.random.default_rng(b)
        ts = T0 + (b * batch + np.arange(batch)) * STEP + r.integers(0, STEP, batch)
        sym = np.minimum(r.zipf(1.3, batch), 500) - 1
        price = np.round(100 + sym * 0.5 + np.cumsum(r.normal(0, 0.02, batch)), 2)
        size = r.integers(1, 1000, batch)
        rows = zip(ts.tolist(), sym.tolist(), (sym * 7 % 8).tolist(), price.tolist(), size.tolist())
        if kind == "speedydb":
            out.append("".join(f"{t * 1000},S{s:03d},V{v},{p},{z}\n" for t, s, v, p, z in rows).encode())
        else:
            out.append("".join(f"trades,sym=S{s:03d},venue=V{v} price={p},size={z}i {t * 1000}\n" for t, s, v, p, z in rows).encode())
    return out


def client(kind, url, token, i, clients, batch, batches, ready, go, out):
    mine = bodies(kind, i, clients, batch, batches)
    path = "/t/trades/ingest" if kind == "speedydb" else "/write?precision=n"
    head = {"Authorization": f"Bearer {token}"} if token else {}
    ready.release()
    go.wait()
    lat = []
    for b in mine:
        t = time.perf_counter()
        while True:
            try:
                http(url + path, b, head)
                break
            except RuntimeError as e:
                if "HTTP 503" not in str(e):  # busy: the server asks to try again
                    raise
                time.sleep(0.01)
        lat.append((time.perf_counter() - t) * 1e3)
    out.put(lat)


QUERIES = [  # name, SpeedyDB's SQL, QuestDB's where it differs
    ("total", "SELECT count(*), sum(size) FROM trades", None),
    ("by symbol", "SELECT sym, count(*), sum(size), avg(price) FROM trades GROUP BY sym ORDER BY sym", None),
    ("by venue, one hour", "SELECT venue, count(*), avg(price) FROM trades WHERE ts >= '2026-01-01T10:00:00' AND ts < '2026-01-01T11:00:00' GROUP BY venue ORDER BY venue", None),
    ("one symbol, one hour", "SELECT count(*), min(price), max(price) FROM trades WHERE sym = 'S007' AND ts >= '2026-01-01T10:00:00' AND ts < '2026-01-01T11:00:00'", None),
    ("minute bars, one symbol", "SELECT ts, first(price), max(price), min(price), last(price), sum(size) FROM trades WHERE sym = 'S003' SAMPLE BY 1m",
     "SELECT ts, first(price), max(price), min(price), last(price), sum(size) FROM trades WHERE sym = 'S003' SAMPLE BY 1m"),
    ("hour totals", "SELECT ts, count(*), sum(size) FROM trades SAMPLE BY 1h", None),
    ("latest per symbol", "SELECT sym, price, size FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym", "SELECT sym, price, size FROM (SELECT * FROM trades LATEST ON ts PARTITION BY sym) ORDER BY sym"),
    ("price filter", "SELECT count(*), sum(size) FROM trades WHERE price > 200 AND size > 900", None),
    ("largest trades", "SELECT ts, sym, size, price FROM trades WHERE size = 999 ORDER BY ts DESC LIMIT 20", None),
    ("two keys", "SELECT sym, venue, sum(price * size) FROM trades GROUP BY sym, venue ORDER BY sym, venue", None),
]


def norm(v):
    if v is None or isinstance(v, bool):
        return v
    try:
        return float(f"{float(v):.7g}")
    except (TypeError, ValueError):
        s = str(v).replace("T", " ").rstrip("Z")
        return s.split(".")[0] if s[:4] == "2026" else s


def same(a, b):
    close = lambda x, y: x == y or isinstance(x, float) and isinstance(y, float) and math.isclose(x, y, rel_tol=1e-6)
    return len(a) == len(b) and all(len(x) == len(y) and all(map(close, map(norm, x), map(norm, y))) for x, y in zip(a, b))


# the options QuestDB's own launcher (questdb.exe) starts Java with
QDB_JAVA = ("-XX:+UnlockExperimentalVMOptions -XX:+AlwaysPreTouch -XX:+UseParallelGC --sun-misc-unsafe-memory-access=allow --enable-native-access=io.questdb "
            "--add-opens=java.base/java.lang=io.questdb --add-opens=java.base/java.lang.reflect=io.questdb --add-opens=java.base/java.nio=io.questdb "
            "--add-opens=java.base/java.time.zone=io.questdb --add-exports=java.base/jdk.internal.vm=io.questdb")


class Server:
    def __init__(self, kind, a, data):
        self.kind, self.data = kind, data
        shutil.rmtree(data, ignore_errors=True)
        data.mkdir(parents=True)
        port, pg, other = free(3)
        self.url, self.token, env = f"http://127.0.0.1:{port}", "", dict(os.environ)
        if kind == "speedydb":
            args = [a.bin, "serve", "--data-dir", str(data), "--http", f"127.0.0.1:{port}", "--pg-port", str(pg)]
            env["SPEEDYDB_SETTINGS"] = "off"
        else:
            args = [a.java, *QDB_JAVA.split(), "-m", "io.questdb/io.questdb.ServerMain", "-d", str(data)]
            env |= {"QDB_HTTP_BIND_TO": f"127.0.0.1:{port}", "QDB_PG_NET_BIND_TO": f"127.0.0.1:{pg}", "QDB_LINE_TCP_ENABLED": "false",
                    "QDB_HTTP_MIN_NET_BIND_TO": f"127.0.0.1:{other}", "QDB_TELEMETRY_ENABLED": "false", "QDB_CAIRO_COMMIT_MODE": "sync" if kind.endswith("sync") else "nosync"}
        self.log = open(data.parent / f"{kind}.log", "w")
        self.p = subprocess.Popen(args, stdout=self.log, stderr=self.log, env=env)
        for _ in range(600):
            assert self.p.poll() is None, f"{kind} did not start: see {self.log.name}"
            try:
                socket.create_connection(("127.0.0.1", port), 1).close()
                break
            except OSError:
                time.sleep(0.1)
        if kind == "speedydb":
            self.token = dict(x.split() for x in (data / "speedydb.tokens").read_text().splitlines() if x.strip() and x[0] != "#")["admin"]
            self.sql("CREATE TABLE trades (ts TIMESTAMP NOT NULL, sym TEXT, venue TEXT, price DOUBLE, size BIGINT) WITH (time = 'ts', value = 'price,size', \"group\" = 'sym,venue')")
        else:
            for _ in range(100):
                try:
                    self.sql("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, venue SYMBOL, price DOUBLE, size LONG) TIMESTAMP(ts) PARTITION BY HOUR WAL")
                    break
                except (OSError, RuntimeError):
                    time.sleep(0.2)

    def sql(self, q):
        if self.kind == "speedydb":
            r = json.loads(http(self.url + "/sql", q.encode(), {"Authorization": f"Bearer {self.token}"}))
            return [list(x.values()) if isinstance(x, dict) else x for x in r.get("rows", [])]
        r = json.loads(http(f"{self.url}/exec?query={urllib.parse.quote(q)}"))
        if "error" in r:
            raise RuntimeError(r["error"])
        return r.get("dataset", [])

    def settle(self, rows):
        """Seconds until every row can be queried and, for SpeedyDB, is out of the log and in its parts."""
        t = time.perf_counter()
        while int(self.sql("SELECT count(*) FROM trades")[0][0]) < rows:
            assert time.perf_counter() - t < 600, "rows missing"
            time.sleep(0.2)
        seen = time.perf_counter() - t
        if self.kind == "speedydb":
            last = None
            for _ in range(60):  # at most 30 s: what stays in memory is queried from there
                i = json.loads(http(self.url + "/t/trades/info", None, {"Authorization": f"Bearer {self.token}"}))
                now = (i["parts"], i["tail_rows"])
                if now == last:
                    break
                last = now
                time.sleep(3)
        return seen

    def stop(self):
        self.p.kill()
        self.p.wait()
        self.log.close()


def free(n):
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def size_mb(d):
    return round(sum(f.stat().st_size for f in d.rglob("*") if f.is_file()) / 2**20)


def main():
    ap = argparse.ArgumentParser()
    for x in ("--bin", "--java", "--work", "--out"):
        ap.add_argument(x, required=True)
    ap.add_argument("--rows", type=int, default=20_000_000)
    ap.add_argument("--clients", type=int, default=8)
    ap.add_argument("--batch", type=int, default=10_000)
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--arms", default="speedydb,questdb_sync,questdb")
    a = ap.parse_args()
    batches = a.rows // a.batch
    rows = batches * a.batch
    res, answers = {"rows": rows, "clients": a.clients, "batch": a.batch}, {}
    for kind in a.arms.split(","):
        s = Server(kind, a, Path(a.work) / kind)
        try:
            ready, go, out = mp.Semaphore(0), mp.Event(), mp.Queue()
            ps = [mp.Process(target=client, args=(kind, s.url, s.token, i, a.clients, a.batch, batches, ready, go, out)) for i in range(a.clients)]
            for p in ps:
                p.start()
            for _ in ps:
                ready.acquire()
            t = time.perf_counter()
            go.set()
            lat = sorted(x for _ in ps for x in out.get(timeout=900))
            took = time.perf_counter() - t
            for p in ps:
                p.join()
            late = s.settle(rows)
            r = {"rows_per_s": round(rows / took), "seconds": round(took, 1), "queryable_after_s": round(late, 1), "ack_ms_median": round(st.median(lat), 1),
                 "ack_ms_p99": round(lat[int(len(lat) * 0.99)], 1), "disk_mb": size_mb(s.data), "ms": {}, "first_ms": {}}
            for name, q, other in QUERIES:
                q = other if other and kind != "speedydb" else q
                try:
                    v = []
                    for _ in range(a.rounds + 1):
                        t = time.perf_counter()
                        got = s.sql(q)
                        v.append((time.perf_counter() - t) * 1e3)
                    r["first_ms"][name], r["ms"][name] = round(v[0], 2), round(st.median(v[1:]), 2)
                    answers.setdefault(name, {})[kind] = got
                except RuntimeError as e:
                    r["ms"][name] = None
                    print(f"{kind}: {name}: {e}"[:300], flush=True)
            res[kind] = r
            print(kind, {k: v for k, v in r.items() if k not in ("ms", "first_ms")}, flush=True)
        finally:
            s.stop()
    arms = [k for k in a.arms.split(",")]
    print(f"{'median ms':<26}" + "".join(f"{k:>14}" for k in arms) + "   answers")
    res["different"] = []
    for name, _, _ in QUERIES:
        got = answers.get(name, {})
        ok = all(same(v, next(iter(got.values()))) for v in got.values())
        if not ok:
            res["different"].append({"query": name, **{k: v[:3] for k, v in got.items()}})
        print(f"{name:<26}" + "".join(f"{res[k]['ms'].get(name) or float('nan'):14.2f}" for k in arms) + ("   equal" if ok else "   DIFFERENT"))
    good = [n for n, _, _ in QUERIES if all(res[k]["ms"].get(n) for k in arms)]
    print(f"{'geometric mean':<26}" + "".join(f"{st.geometric_mean(res[k]['ms'][n] for n in good):14.2f}" for k in arms))
    for d in res["different"]:
        print(json.dumps(d, default=str)[:600])
    Path(a.out).write_text(json.dumps(res, indent=1, default=str))


if __name__ == "__main__":
    main()
