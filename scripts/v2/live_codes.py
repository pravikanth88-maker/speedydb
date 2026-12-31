"""Text codes on live tables: real ClickBench rows sent to a live table over HTTP, then queries.

Arms: `before` (the build before live codes), `off` (this build, SPEEDYDB_LIVE_CODES=off), `on`.
Each ingest round starts a new table per arm, in turn: rows/s until the last ack, p99 of a request,
bytes on disk once folds and merges are quiet. The last round's tables then answer the same
queries, arms taking turns: at rest, and while more rows arrive. DuckDB has the same rows, for the
answers and as a yardstick. Run it alone.

    python3 scripts/v2/live_codes.py [rows=4000000] [rounds=3] [repeats=7] [out.json]
"""

import json
import os
import shutil
import statistics as st
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

arg = lambda i, d: int(sys.argv[i]) if len(sys.argv) > i else d
ROWS, ROUNDS, REPEATS = arg(1, 4_000_000), arg(2, 3), arg(3, 7)
OUT = sys.argv[4] if len(sys.argv) > 4 else None
NEW = os.environ.get("NEW", "/target/step8_livecodes/speedydb")
ARMS = {"before": ("/target/step6_fixes/speedydb", {}), "off": (NEW, {"SPEEDYDB_LIVE_CODES": "off"}), "on": (NEW, {})}
if os.environ.get("ARMS") == "one":  # this build alone (text codes were removed 30 December 2026)
    ARMS = {"new": (NEW, {})}
BASE, BATCH, CLIENTS = Path("/work/live_codes"), 10_000, 4
INTS = ["WatchID", "UserID", "CounterID", "RegionID", "ResolutionWidth", "AdvEngineID", "SearchEngineID", "IsRefresh", "TraficSourceID", "OS", "UserAgent", "Age", "WindowClientWidth", "URLHash"]
TEXTS = ["URL", "Title", "Referer", "SearchPhrase", "MobilePhoneModel", "BrowserLanguage", "PageCharset"]
TEXT_Q = {
    "phrases": "SELECT SearchPhrase, COUNT(*) c FROM h WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 10",
    "urls": "SELECT URL, COUNT(*) c FROM h GROUP BY URL ORDER BY c DESC, URL LIMIT 10",
    "titles": "SELECT Title, COUNT(*) c, AVG(ResolutionWidth) FROM h WHERE Title <> '' GROUP BY Title ORDER BY c DESC, Title LIMIT 10",
    "distinct_urls": "SELECT COUNT(DISTINCT URL) FROM h",
    "phrases_by_region": "SELECT RegionID, COUNT(DISTINCT SearchPhrase) c FROM h GROUP BY RegionID ORDER BY c DESC, RegionID LIMIT 10",
    "users_by_phone": "SELECT MobilePhoneModel, COUNT(DISTINCT UserID) c FROM h WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY c DESC, MobilePhoneModel LIMIT 10",
    "engine_phrases": "SELECT SearchEngineID, SearchPhrase, COUNT(*) c FROM h WHERE SearchPhrase <> '' GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC, SearchEngineID, SearchPhrase LIMIT 10",
    "one_counter": "SELECT URL, COUNT(*) c FROM h WHERE CounterID = {counter} AND IsRefresh = 0 GROUP BY URL ORDER BY c DESC, URL LIMIT 10",
    "language": "SELECT BrowserLanguage, PageCharset, COUNT(*) c FROM h GROUP BY BrowserLanguage, PageCharset ORDER BY c DESC, BrowserLanguage, PageCharset LIMIT 10",
    "one_hour": "SELECT Referer, COUNT(*) c FROM h WHERE EventTime >= {t0} AND EventTime < {t1} GROUP BY Referer ORDER BY c DESC, Referer LIMIT 10",
}
OTHER_Q = {
    "count_regions": "SELECT RegionID, COUNT(*) c, AVG(Age) FROM h GROUP BY RegionID ORDER BY c DESC, RegionID LIMIT 10",
    "like": "SELECT COUNT(*) FROM h WHERE URL LIKE '%google%'",
    "one_phrase": "SELECT COUNT(*), MAX(EventTime) FROM h WHERE SearchPhrase = '{phrase}'",
    "latest": "SELECT EventTime, UserID, URL FROM h ORDER BY EventTime DESC, WatchID LIMIT 10",
    "users": "SELECT COUNT(DISTINCT UserID) FROM h",
    "by_counter": "SELECT CounterID, COUNT(*) c, SUM(ResolutionWidth) FROM h GROUP BY CounterID ORDER BY c DESC, CounterID LIMIT 10",
    "phrase_like_group": "SELECT SearchPhrase, MIN(URL), COUNT(*) c FROM h WHERE URL LIKE '%google%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 10",
}


def rows(more):
    """ROWS + `more` rows from places spread over the whole file (it is sorted by counter), in
    time order, as they would arrive: tables of BATCH rows."""
    f, need, picked = pq.ParquetFile("/work/parquet/hits.parquet"), ROWS + more, []
    groups = min(40, f.num_row_groups)
    for g in range(groups):
        b = f.read_row_group(g * f.num_row_groups // groups, columns=["EventTime", *INTS, *TEXTS])
        picked.append(b.slice(0, need // groups + 1))
    t = pa.concat_tables(picked)
    cols = {c: t.column(c).cast(pa.int64()) for c in ["EventTime", *INTS]} | {c: t.column(c).cast(pa.binary()).cast(pa.string()) for c in TEXTS}
    t = pa.table({c.lower(): v for c, v in cols.items()})  # (SQL folds names to lower case)
    t = t.sort_by("eventtime").combine_chunks()
    assert len(t) >= need, (len(t), need)
    return [t.slice(k, BATCH) for k in range(0, need, BATCH)]


def body(t):
    s = pa.BufferOutputStream()
    with pa.ipc.new_stream(s, t.schema) as w:
        w.write_table(t)
    return s.getvalue().to_pybytes()


class Server:
    def __init__(self, arm, port):
        self.bin, self.env = ARMS[arm]
        self.dir, self.port = BASE / arm, port
        shutil.rmtree(self.dir, ignore_errors=True)
        self.dir.mkdir(parents=True)
        self.start()
        cols = ", ".join([f"{c} BIGINT" for c in ["EventTime", *INTS]] + [f"{c} TEXT" for c in TEXTS])
        self.sql(f"CREATE TABLE h ({cols}) WITH (time='eventtime', value='resolutionwidth', group='counterid')")

    def start(self):
        self.proc = subprocess.Popen([self.bin, "serve", "--http", f"127.0.0.1:{self.port}", "--data-dir", str(self.dir / "d"), "--token-file", str(self.dir / "tokens")],
                                     stdout=open(self.dir / "log", "a"), stderr=subprocess.STDOUT, env={**os.environ, "SPEEDYDB_SETTINGS": "off", **self.env})
        while True:
            assert self.proc.poll() is None, open(self.dir / "log").read()[-2000:]
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{self.port}/health", timeout=2).read()
                break
            except OSError:
                time.sleep(0.05)
        self.token = next(l.split()[1] for l in open(self.dir / "tokens") if l.startswith("admin "))

    def req(self, path, data=None, kind=None):
        h = {"Authorization": f"Bearer {self.token}"} | ({"Content-Type": kind} if kind else {})
        with urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", data=data, headers=h), timeout=300) as r:
            return json.load(r)

    def sql(self, q):
        try:
            return self.req("/sql", q.encode()).get("rows")
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"{q}: {e.read()[:500]}") from None

    def send(self, b):
        t = time.perf_counter()
        while True:
            try:
                self.req("/t/h/ingest", b, "application/vnd.apache.arrow.stream")
                return (time.perf_counter() - t) * 1e3
            except urllib.error.HTTPError as e:
                if e.code != 503:
                    raise RuntimeError(e.read()[:500]) from None
                time.sleep(0.01)

    def size(self):
        return sum(p.stat().st_size for p in (self.dir / "d" / "h").rglob("*") if p.is_file() and "wal" not in p.parts)

    def quiet(self):
        """Waits until folds and merges are done (merged-away files leave after a minute: a
        restart removes them), then the bytes on disk."""
        same, last, t0 = 0, None, time.time()
        while same < 8:
            i = self.req("/t/h/info")
            now = (i["parts"], i["tail_rows"], i["merges"], i["unsorted_parts"])
            busy = i["tail_rows"] or i["folds_in_flight"] or (i["unsorted_parts"] and time.time() - t0 < 90)
            same, last = (same + 1 if now == last and not busy else 0), now
            time.sleep(1)
        self.stop()
        self.start()
        return self.size()

    def stop(self):
        self.proc.kill()
        self.proc.wait()


def ingest(s, bodies):
    lat, at, lock = [], iter(bodies), threading.Lock()

    def client():
        while True:
            with lock:
                b = next(at, None)
            if b is None:
                return
            ms = s.send(b)
            with lock:
                lat.append(ms)

    t0 = time.perf_counter()
    ts = [threading.Thread(target=client) for _ in range(CLIENTS)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    return len(lat) * BATCH / (time.perf_counter() - t0), sorted(lat)[int(len(lat) * 0.99)]


def norm(rs):
    return sorted(json.dumps([round(float(x), 6) if isinstance(x, (int, float)) else x for x in r]) for r in rs)


more = min(ROWS // 4, 1_000_000)
print("reading rows", flush=True)
tables = rows(more)
bodies = [body(t) for t in tables]
main, extra = bodies[: ROWS // BATCH], bodies[ROWS // BATCH:]
names, res = list(ARMS), {"rows": ROWS, "ingest": {a: [] for a in ARMS}, "disk": {}}
servers = {}
for r in range(ROUNDS):
    for k, a in enumerate(names[r % 3:] + names[: r % 3]):
        if a in servers:
            servers[a].stop()
        s = servers[a] = Server(a, 9100 + names.index(a))
        rate, p99 = ingest(s, main)
        size = s.quiet()
        res["ingest"][a].append((rate, p99))
        res["disk"][a] = size
        fails = open(s.dir / "log").read().count("merge failed")
        if fails and a != "before":
            print("\n".join(l[:400] for l in open(s.dir / "log") if "failed" in l or "given up" in l))
        print(f"ingest {r + 1} {a:7} {rate / 1e3:7.0f}k rows/s  p99 {p99:6.0f} ms  disk {size / 1e6:6.0f} MB" + (f"  {fails} failed merges" if fails else ""), flush=True)
if os.environ.get("INGEST_ONLY"):
    for a, s in servers.items():
        s.stop()
        print(a, open(s.dir / "log").read()[-3000:])
    shutil.rmtree(BASE)
    sys.exit()
i = {a: tuple(st.median(x[j] for x in res["ingest"][a]) for j in (0, 1)) for a in names}
print("ingest medians: " + "  ".join(f"{a} {i[a][0] / 1e3:.0f}k/s p99 {i[a][1]:.0f} ms" for a in names))
print(f"on/off: rows/s {i['on'][0] / i['off'][0]:.2f}x, p99 {i['on'][1] / i['off'][1]:.2f}x, disk {res['disk']['on'] / res['disk']['off']:.2f}x")

duck = duckdb.connect(str(BASE / "duck.db")) if not (BASE / "duck.db").exists() else None
if duck is None:
    (BASE / "duck.db").unlink()
    duck = duckdb.connect(str(BASE / "duck.db"))
whole = pa.concat_tables(tables[: ROWS // BATCH])
duck.execute("CREATE TABLE h AS SELECT * FROM whole")
duck.execute("CHECKPOINT")
top = duck.execute("SELECT CounterID FROM h GROUP BY 1 ORDER BY COUNT(*) DESC LIMIT 1 OFFSET 5").fetchone()[0]
mid = duck.execute("SELECT CAST(quantile_cont(EventTime, 0.5) AS BIGINT) FROM h").fetchone()[0]
phrase = duck.execute("SELECT SearchPhrase FROM h WHERE SearchPhrase <> '' AND SearchPhrase NOT LIKE '%''%' GROUP BY 1 ORDER BY COUNT(*) DESC, 1 LIMIT 1 OFFSET 20").fetchone()[0]
fill = lambda q: q.replace("{counter}", str(top)).replace("{t0}", str(mid)).replace("{t1}", str(mid + 3600)).replace("{phrase}", phrase)


def timed(f, q):
    t = time.perf_counter()
    r = f(q)
    return (time.perf_counter() - t) * 1e3, r


def table(title, repeats, answers):
    print(f"{title:20}" + "".join(f"{a:>10}" for a in [*names, "duckdb"]) + "   off/on  first run off/on", flush=True)
    out = {}
    for group in (TEXT_Q, OTHER_Q):
        ratio = []
        for n, (q, sql) in enumerate(group.items()):
            sql, ms = fill(sql), {a: [] for a in [*names, "duckdb"]}
            for r in range(repeats + 1):
                k, rs = (r + n) % 3, {}
                for a in names[k:] + names[:k]:
                    t, rs[a] = timed(servers[a].sql, sql)
                    ms[a].append(t)
                if answers:
                    t, rs["duckdb"] = timed(lambda q: duck.execute(q).fetchall(), sql)
                    ms["duckdb"].append(t)
                    if r == 0:
                        bad = [a for a in names if norm(rs[a]) != norm(rs["duckdb"])]
                        for a in bad:
                            print(f"WRONG ANSWER {a}: {q}", flush=True)
                            res.setdefault("wrong", []).append((a, q))
                        assert not set(bad) - {"before"}, (q, bad, rs)
            m = {a: st.median(v[1:]) if v else 0 for a, v in ms.items()}
            ratio.append(m["off"] / m["on"])
            out[q] = ms
            print(f"{q:20}" + "".join(f"{m[a]:10.1f}" for a in m) + f"   {ratio[-1]:.2f}x   {ms['off'][0]:.0f} / {ms['on'][0]:.0f}", flush=True)
        print(f"geometric mean, {'text' if group is TEXT_Q else 'other'} queries: off/on {st.geometric_mean(ratio):.2f}x", flush=True)
    return out


res["rest"] = table("at rest, ms", REPEATS, True)

# while rows arrive: 50,000 a second to each arm
stop = threading.Event()


def drip(s):
    n = 0
    while not stop.is_set():
        s.send(extra[n % len(extra)])
        n += 1
        stop.wait(0.2)


if os.environ.get("AT_REST"):
    [s.stop() for s in servers.values()]
    if OUT:
        json.dump(res, open(OUT, "w"))
    duck.close()
    shutil.rmtree(BASE)
    sys.exit()
ts = [threading.Thread(target=drip, args=(s,)) for s in servers.values()]
[t.start() for t in ts]
time.sleep(3)
res["arriving"] = table("rows arriving, ms", max(3, REPEATS // 2), False)
stop.set()
[t.join() for t in ts]
for s in servers.values():
    n = s.sql("SELECT COUNT(*), COUNT(DISTINCT URL) FROM h")
    print("rows, different URLs now:", n)
    s.stop()
if OUT:
    json.dump(res, open(OUT, "w"))
duck.close()
shutil.rmtree(BASE)
