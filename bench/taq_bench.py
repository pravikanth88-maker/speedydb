#!/usr/bin/env python3
"""
Trades and quotes (TAQ-style) benchmark: SpeedyDB general tables vs DuckDB (answers) and
ClickHouse (answers and latency).

Synthetic day of market data: `--symbols` symbols, `--quotes` quotes and `--trades` trades with
nanosecond timestamps (unique, so "the last quote at or before a trade" is unambiguous) and
prices in whole cents (exact sums in f64). Data is generated once with numpy and sent to every
engine as Arrow.

Measured (median of --runs after a warm-up):
  * ingest: rows/s into SpeedyDB (Arrow IPC over HTTP, durable) and ClickHouse (ArrowStream)
  * asof:   every trade with the prevailing quote of its symbol
            SpeedyDB  SELECT ... FROM asof_join('trades', 'quotes', 'ts', 'sym')
            DuckDB    trades ASOF JOIN quotes ON t.sym = q.sym AND t.ts >= q.ts
            ClickHouse the same ASOF JOIN
  * ohlc:   1-minute bars (open/high/low/close/volume) of one symbol (SpeedyDB /t/trades/ohlc)
  * latest: the latest quote of every symbol (SpeedyDB /t/quotes/latest; LATEST BY)
Every answer is checked against DuckDB's; the script fails on any difference.

    python bench/taq_bench.py --bin /target/live/release/speedydb --out out.json
    # with ClickHouse: CH_URL=... CH_USER=... CH_PASSWORD=... (or --ch-env file)
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.ipc as ipc

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tests"))
from spdb_testutil import write_spdb  # noqa: E402

DAY0 = 1_700_000_000 * 10**9  # ns
MINUTE = 60 * 10**9


def gen(n_sym: int, n_q: int, n_t: int, seed: int = 1):
    rng = np.random.default_rng(seed)
    day = 6.5 * 3600 * 10**9
    # unique sorted timestamps: random gaps >= 1 ns
    def stamps(n):
        gaps = rng.integers(1, max(2, int(2 * day / n)), size=n, dtype=np.int64)
        return DAY0 + np.cumsum(gaps)
    syms = np.array([f"S{i:04d}" for i in range(n_sym)])
    # Zipf-ish activity: a few symbols trade a lot
    w = 1.0 / np.arange(1, n_sym + 1) ** 0.8
    w /= w.sum()
    qs = rng.choice(n_sym, size=n_q, p=w)
    ts_q = stamps(n_q)
    mid = 10_000 + (np.arange(n_sym) * 137) % 90_000  # cents
    drift = rng.integers(-5, 6, size=n_q).cumsum() % 200
    bid = (mid[qs] + drift - 1).astype(np.float64)
    quotes = pa.table({
        "ts": pa.array(ts_q, pa.timestamp("ns")),
        "sym": pa.array(syms[qs]),
        "bid": bid,
        "ask": bid + 2,
        "bsize": rng.integers(1, 50, size=n_q) * 100,
        "asize": rng.integers(1, 50, size=n_q) * 100,
    })
    ts_ = rng.choice(n_sym, size=n_t, p=w)
    ts_t = stamps(n_t) - rng.integers(0, 10**6, size=n_t)  # some trades before the first quote
    order = np.argsort(ts_t, kind="stable")
    ts_t, ts_ = ts_t[order], ts_[order]
    keep = np.concatenate([[True], np.diff(ts_t) != 0])  # unique trade times
    ts_t, ts_ = ts_t[keep], ts_[keep]
    trades = pa.table({
        "ts": pa.array(ts_t, pa.timestamp("ns")),
        "sym": pa.array(syms[ts_]),
        "price": (mid[ts_] + rng.integers(-100, 100, size=len(ts_t))).astype(np.float64),
        "size": rng.integers(1, 100, size=len(ts_t)) * 10,
    })
    return quotes, trades, syms


def median_ms(f, runs):
    f()
    ts = []
    for _ in range(runs):
        t0 = time.perf_counter()
        out = f()
        ts.append((time.perf_counter() - t0) * 1e3)
    return statistics.median(ts), out


# ------------------------------------------------------------------------------------------
class Speedy:
    def __init__(self, binary: str, work: Path):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        self.url = f"http://127.0.0.1:{port}"
        base = work / "base.spdb"
        ids = np.arange(1000, dtype=np.uint32)
        write_spdb(base, 1000 + ids, ids, ids % 64, ids.astype(np.float32))
        self.proc = subprocess.Popen([binary, "serve", str(base), "--http", f"127.0.0.1:{port}", "--memory-live", "--data-dir", str(work / "data")],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        for _ in range(600):
            try:
                urllib.request.urlopen(self.url + "/health", timeout=1).read()
                break
            except OSError:
                time.sleep(0.1)
        tok = Path(str(base) + ".tokens").read_text().split("\n")
        self.token = next(l.split()[1] for l in tok if l.startswith("admin "))

    def req(self, method, path, body=None, headers=None, raw=False):
        h = {"Authorization": f"Bearer {self.token}", **(headers or {})}
        try:
            r = urllib.request.urlopen(urllib.request.Request(self.url + path, data=body, method=method, headers=h), timeout=3600)
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"{method} {path}: {e.code} {e.read()[:500]!r}") from None
        data = r.read()
        return data if raw else json.loads(data)

    def sql_arrow(self, q):
        return ipc.open_stream(pa.py_buffer(self.req("POST", "/sql", q.encode(), {"Accept": "application/vnd.apache.arrow.stream"}, raw=True))).read_all()

    def ingest(self, name, table: pa.Table, batch_rows: int):
        t0 = time.perf_counter()
        for b in table.to_batches(max_chunksize=batch_rows):
            sink = pa.BufferOutputStream()
            with ipc.new_stream(sink, b.schema) as w:
                w.write_batch(b)
            body = sink.getvalue().to_pybytes()
            while True:
                try:
                    self.req("POST", f"/t/{name}/ingest", body, {"Content-Type": "application/vnd.apache.arrow.stream"})
                    break
                except urllib.error.HTTPError as e:
                    if e.code != 503:
                        raise
                    time.sleep(0.02)
        return table.num_rows / (time.perf_counter() - t0)

    def stop(self):
        self.proc.send_signal(signal.SIGTERM)
        self.proc.wait()


class ClickHouse:
    def __init__(self, url, user, password):
        self.url = url.rstrip("/")
        self.auth = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()

    def q(self, sql, body=None, fmt=True):
        url = self.url + "/?" + urllib.parse.urlencode({"query": sql + (" FORMAT JSONCompact" if fmt else "")})
        r = urllib.request.urlopen(urllib.request.Request(url, data=body, method="POST", headers={"Authorization": self.auth}), timeout=3600)
        t = r.read()
        return json.loads(t) if fmt else t


def load_ch(ch: ClickHouse, quotes, trades):
    ch.q("DROP TABLE IF EXISTS taq_quotes", fmt=False)
    ch.q("DROP TABLE IF EXISTS taq_trades", fmt=False)
    ch.q("CREATE TABLE taq_quotes (ts DateTime64(9), sym String, bid Float64, ask Float64, bsize Int64, asize Int64) ENGINE = MergeTree ORDER BY (sym, ts)", fmt=False)
    ch.q("CREATE TABLE taq_trades (ts DateTime64(9), sym String, price Float64, size Int64) ENGINE = MergeTree ORDER BY (sym, ts)", fmt=False)
    rates = {}
    for name, t in (("taq_quotes", quotes), ("taq_trades", trades)):
        t0 = time.perf_counter()
        for b in t.to_batches(max_chunksize=1_000_000):
            sink = pa.BufferOutputStream()
            with ipc.new_stream(sink, b.schema) as w:
                w.write_batch(b)
            ch.q(f"INSERT INTO {name} FORMAT ArrowStream", body=sink.getvalue().to_pybytes(), fmt=False)
        rates[name] = t.num_rows / (time.perf_counter() - t0)
    ch.q("OPTIMIZE TABLE taq_quotes FINAL", fmt=False)
    ch.q("OPTIMIZE TABLE taq_trades FINAL", fmt=False)
    return rates


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--symbols", type=int, default=500)
    ap.add_argument("--quotes", type=int, default=20_000_000)
    ap.add_argument("--trades", type=int, default=5_000_000)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--ch-env", default=os.environ.get("CH_ENV", ""))
    ap.add_argument("--out", default="")
    a = ap.parse_args()
    if a.ch_env and Path(a.ch_env).exists():
        for line in Path(a.ch_env).read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())

    t0 = time.perf_counter()
    quotes, trades, syms = gen(a.symbols, a.quotes, a.trades)
    print(f"data: {quotes.num_rows:,} quotes, {trades.num_rows:,} trades, {a.symbols} symbols ({time.perf_counter() - t0:.1f} s)")
    hot = "S0000"
    ohlc_origin = DAY0 - 10 * MINUTE  # before every trade, so bucket numbers are >= 0

    # ---- DuckDB: the reference answers ----------------------------------------------------
    con = duckdb.connect()
    con.register("quotes", quotes)
    con.register("trades", trades)
    duck = {}
    asof_sql_duck = ("SELECT count(*), count(q.bid), sum(q.bid), sum(q.ask), sum(t.price - q.bid) "
                     "FROM trades t ASOF LEFT JOIN quotes q ON t.sym = q.sym AND t.ts >= q.ts")
    duck["asof_ms"], ref_asof = median_ms(lambda: con.execute(asof_sql_duck).fetchone(), a.runs)
    ohlc_sql_duck = (f"SELECT (epoch_ns(ts) - {ohlc_origin}) // {MINUTE} AS b, arg_min(price, ts), max(price), min(price), arg_max(price, ts), count(*), sum(size) "
                     f"FROM trades WHERE sym = '{hot}' GROUP BY b ORDER BY b")
    duck["ohlc_ms"], ref_ohlc = median_ms(lambda: con.execute(ohlc_sql_duck).fetchall(), a.runs)
    latest_sql_duck = "SELECT sym, epoch_ns(max(ts)), arg_max(bid, ts), arg_max(ask, ts) FROM quotes GROUP BY sym ORDER BY sym"
    duck["latest_ms"], ref_latest = median_ms(lambda: con.execute(latest_sql_duck).fetchall(), a.runs)
    # SAMPLE BY 1m over every symbol (avg, vwap, first, last), and FILL(PREV) for the hot one
    sample_sql_duck = (f"SELECT sym, epoch_ns(ts) // {MINUTE} * {MINUTE} AS b, count(*), sum(size), avg(price), sum(price * size) / sum(size), "
                       f"arg_min(price, ts), arg_max(price, ts) FROM trades GROUP BY sym, b ORDER BY sym, b")
    duck["sample_ms"], ref_sample = median_ms(lambda: con.execute(sample_sql_duck).fetchall(), a.runs)
    fill_sql_duck = (f"WITH s AS (SELECT epoch_ns(ts) // {MINUTE} * {MINUTE} AS b, avg(price) AS p FROM trades WHERE sym = '{hot}' GROUP BY b), "
                     f"g AS (SELECT range AS b FROM range((SELECT min(b) FROM s), (SELECT max(b) FROM s) + 1, {MINUTE})) "
                     f"SELECT g.b, last_value(s.p IGNORE NULLS) OVER (ORDER BY g.b) FROM g LEFT JOIN s USING (b) ORDER BY g.b")
    duck["sample_fill_ms"], ref_fill = median_ms(lambda: con.execute(fill_sql_duck).fetchall(), a.runs)
    print(f"DuckDB {duckdb.__version__}: asof {duck['asof_ms']:.1f} ms, ohlc {duck['ohlc_ms']:.1f} ms, latest {duck['latest_ms']:.1f} ms")

    # ---- SpeedyDB ---------------------------------------------------------------------------
    work = Path(tempfile.mkdtemp(prefix="speedydb_taq_"))
    sp = Speedy(a.bin, work)
    res = {"speedydb": {}, "duckdb": duck}
    try:
        sp.req("POST", "/t/quotes/create", b"time=ts;value=bid,ask,bsize,asize;group=sym;schema=ts:ts_ns,sym:str,bid:f64,ask:f64,bsize:i64,asize:i64")
        sp.req("POST", "/t/trades/create", b"time=ts;value=price,size;group=sym;schema=ts:ts_ns,sym:str,price:f64,size:i64")
        r = res["speedydb"]
        r["ingest_quotes_rows_s"] = sp.ingest("quotes", quotes, 1_000_000)
        r["ingest_trades_rows_s"] = sp.ingest("trades", trades, 1_000_000)
        print(f"SpeedyDB ingest (Arrow over HTTP, durable): quotes {r['ingest_quotes_rows_s'] / 1e6:.2f}M rows/s, trades {r['ingest_trades_rows_s'] / 1e6:.2f}M rows/s")
        asof_sql = ("SELECT count(*), count(bid), sum(bid), sum(ask), sum(price - bid) FROM asof_join('trades', 'quotes', 'ts', 'sym')")
        r["asof_ms"], got = median_ms(lambda: sp.req("POST", "/sql", asof_sql.encode())["rows"][0], a.runs)
        assert [int(got[0]), int(got[1])] == [ref_asof[0], ref_asof[1]] and all(abs(float(g) - float(w)) <= 1e-9 * abs(float(w)) for g, w in zip(got[2:], ref_asof[2:])), f"asof {got} != {ref_asof}"
        q = f"/t/trades/ohlc?v=price&vol=size&g=sym&key={hot}&width={MINUTE}&origin={ohlc_origin}"
        r["ohlc_ms"], got = median_ms(lambda: sp.req("GET", q)["bars"], a.runs)
        want = [[(b * MINUTE) + ohlc_origin, o, h, l, c, n, float(v)] for b, o, h, l, c, n, v in ref_ohlc]
        assert [[int(x[0])] + [float(y) for y in x[1:5]] + [int(x[5]), float(x[6])] for x in got] == want, "ohlc differs"
        r["latest_ms"], got = median_ms(lambda: sp.req("GET", "/t/quotes/latest?g=sym")["rows"], a.runs)
        got_l = sorted((row[-1], row[0], row[1], row[2]) for row in got)
        want_l = list(ref_latest)
        assert [(s, int(t), float(b), float(k)) for s, t, b, k in got_l] == [(s, int(t), float(b), float(k)) for s, t, b, k in want_l], "latest differs"
        # SQL route for OHLC too (DataFusion: date_bin + first_value/last_value)
        sql_ohlc = (f"SELECT date_bin(INTERVAL '1 minute', ts, to_timestamp_nanos({ohlc_origin})) AS b, first_value(price ORDER BY ts), max(price), min(price), "
                    f"last_value(price ORDER BY ts), count(*), sum(size) FROM trades WHERE sym = '{hot}' GROUP BY b ORDER BY b")
        r["ohlc_sql_ms"], got = median_ms(lambda: sp.req("POST", "/sql", sql_ohlc.encode())["rows"], a.runs)
        assert [[float(x[1]), float(x[2]), float(x[3]), float(x[4]), int(x[5]), float(x[6])] for x in got] == [[float(w[1]), float(w[2]), float(w[3]), float(w[4]), int(w[5]), float(w[6])] for w in ref_ohlc], "SQL ohlc differs"
        # SAMPLE BY (rewritten to date_bin groups; answered from the index where it can)
        sample_sql = "SELECT ts, sym, count(*), sum(size), avg(price), vwap(price, size), first(price), last(price) FROM trades SAMPLE BY 1m"
        r["sample_ms"], got = median_ms(lambda: sp.req("POST", "/sql", sample_sql.encode())["rows"], a.runs)
        assert len(got) == len(ref_sample), f"sample rows {len(got)} != {len(ref_sample)}"
        for g, w in zip(got, ref_sample):
            assert g[1] == w[0] and [int(g[2]), float(g[3])] == [int(w[2]), float(w[3])] and float(g[6]) == float(w[6]) and float(g[7]) == float(w[7]), f"sample {g} != {w}"
            assert all(abs(float(x) - float(y)) <= 1e-9 * abs(float(y)) for x, y in ((g[4], w[4]), (g[5], w[5]))), f"sample {g} != {w}"
        fill_sql = f"SELECT ts, avg(price) FROM trades WHERE sym = '{hot}' SAMPLE BY 1m FILL(PREV)"
        r["sample_fill_ms"], got = median_ms(lambda: sp.req("POST", "/sql", fill_sql.encode())["rows"], a.runs)
        assert len(got) == len(ref_fill) and all(abs(float(g[1]) - float(w[1])) <= 1e-9 * abs(float(w[1])) for g, w in zip(got, ref_fill)), "SAMPLE BY FILL(PREV) differs"
        print(f"SpeedyDB: SAMPLE BY 1m {r['sample_ms']:.1f} ms ({len(ref_sample)} rows; DuckDB {duck['sample_ms']:.1f}), FILL(PREV) {r['sample_fill_ms']:.1f} ms (DuckDB {duck['sample_fill_ms']:.1f}) - answers equal DuckDB's")
        print(f"SpeedyDB: asof {r['asof_ms']:.1f} ms, ohlc {r['ohlc_ms']:.2f} ms (SQL {r['ohlc_sql_ms']:.1f} ms), latest {r['latest_ms']:.2f} ms - answers equal DuckDB's")
    finally:
        sp.stop()
        shutil.rmtree(work, ignore_errors=True)

    # ---- ClickHouse -------------------------------------------------------------------------
    if os.environ.get("CH_URL"):
        ch = ClickHouse(os.environ.get("CH_LOCAL_URL", "http://127.0.0.1:8123"), os.environ["CH_USER"], os.environ["CH_PASSWORD"])
        c = res["clickhouse"] = {"version": ch.q("SELECT version()")["data"][0][0]}
        rates = load_ch(ch, quotes, trades)
        c["ingest_quotes_rows_s"], c["ingest_trades_rows_s"] = rates["taq_quotes"], rates["taq_trades"]
        asof_ch = ("SELECT count(), countIf(q.sym != ''), sumIf(q.bid, q.sym != ''), sumIf(q.ask, q.sym != ''), sumIf(t.price - q.bid, q.sym != '') "
                   "FROM taq_trades t ASOF LEFT JOIN taq_quotes q ON t.sym = q.sym AND t.ts >= q.ts")
        c["asof_ms"], got = median_ms(lambda: ch.q(asof_ch)["data"][0], a.runs)
        assert [int(got[0]), int(got[1])] == [ref_asof[0], ref_asof[1]] and all(abs(float(g) - float(w)) <= 1e-9 * abs(float(w)) for g, w in zip(got[2:], ref_asof[2:])), f"CH asof {got} != {ref_asof}"
        ohlc_ch = (f"SELECT intDiv(toUnixTimestamp64Nano(ts) - {ohlc_origin}, {MINUTE}) AS b, argMin(price, ts), max(price), min(price), argMax(price, ts), count(), sum(size) "
                   f"FROM taq_trades WHERE sym = '{hot}' GROUP BY b ORDER BY b")
        c["ohlc_ms"], got = median_ms(lambda: ch.q(ohlc_ch)["data"], a.runs)
        assert [[int(x[0])] + [float(y) for y in x[1:5]] + [int(x[5]), float(x[6])] for x in got] == [[int(w[0])] + [float(y) for y in w[1:5]] + [int(w[5]), float(w[6])] for w in ref_ohlc], "CH ohlc differs"
        latest_ch = "SELECT sym, toUnixTimestamp64Nano(max(ts)), argMax(bid, ts), argMax(ask, ts) FROM taq_quotes GROUP BY sym ORDER BY sym"
        c["latest_ms"], got = median_ms(lambda: ch.q(latest_ch)["data"], a.runs)
        assert [(s, int(t), float(b), float(k)) for s, t, b, k in got] == [(s, int(t), float(b), float(k)) for s, t, b, k in want_l], "CH latest differs"
        print(f"ClickHouse {c['version']}: ingest quotes {c['ingest_quotes_rows_s'] / 1e6:.2f}M rows/s (default settings, no fsync), asof {c['asof_ms']:.1f} ms, ohlc {c['ohlc_ms']:.1f} ms, latest {c['latest_ms']:.1f} ms - answers equal DuckDB's")
    res["data"] = {"symbols": a.symbols, "quotes": quotes.num_rows, "trades": trades.num_rows, "runs": a.runs}
    res["note"] = ("Latency is client round trip (HTTP + JSON for SpeedyDB and ClickHouse, in-process for DuckDB). "
                   "SpeedyDB ingest is durable (fsync before ack); ClickHouse uses its defaults (no fsync).")
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(json.dumps(res, indent=2) + "\n")
        print(f"Wrote {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
