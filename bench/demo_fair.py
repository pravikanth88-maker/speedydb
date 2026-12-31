"""D1 same-work comparison: SpeedyDB dashboard endpoints vs DuckDB doing the SAME work.

Every row gives both engines identical work and checks that both return the same answer.
SpeedyDB is measured over HTTP loopback (request + JSON), DuckDB in-process through its
Python API; so the HTTP cost (~0.2-0.4 ms) counts against SpeedyDB.

Rows:
  viewport_page      25 rows at row 1M in time order     /viewport?sort=ts  vs ORDER BY ts LIMIT/OFFSET
  sorted_page        25 rows at offset 1M, sorted by val desc
                     (the general table keeps the sort permutation; first sort reported separately)
                                                         /viewport?sort=val  vs ORDER BY val DESC LIMIT/OFFSET
  brush_uncached     count, sum and a 64-bin time histogram, new filter every iteration
                                                         /brush             vs GROUP BY bin
  region_agg_sql     SELECT region_id, COUNT(*), SUM(val) ... GROUP BY region_id, through each engine's SQL
                                                         POST /sql          vs DuckDB SQL

Usage (inside speedydb-test, after `cargo build --release`):
  python bench/demo_fair.py --bin /target/release/speedydb --spdb /work/hits_M.spdb --duckdb /work/hits_M.duckdb
"""

import argparse
import json
import math
import os
import platform
import statistics
import subprocess
import time
import urllib.error
import urllib.request

import duckdb


def pct(vals, p):
    s = sorted(vals)
    return s[min(len(s) - 1, int(round(p * (len(s) - 1))))]


def summary(samples):
    return {"p50_ms": round(statistics.median(samples), 3), "p95_ms": round(pct(samples, 0.95), 3), "iters": len(samples)}


def timed(fn, iters, warmup=1, vary=None):
    """Runs fn(i) iters times after warmup; returns (summary, last result)."""
    for w in range(warmup):
        fn(-1 - w)
    samples, out = [], None
    for i in range(iters):
        t0 = time.perf_counter()
        out = fn(i)
        samples.append((time.perf_counter() - t0) * 1000.0)
    return summary(samples), out


def read_reader_token(path):
    # `speedydb serve` writes one `<role> <token>` line per role.
    for line in open(path):
        parts = line.split()
        if len(parts) == 2 and parts[0] == "reader":
            return parts[1]
    raise SystemExit(f"no reader token in {path}")


class Speedy:
    def __init__(self, base, token):
        self.base, self.token = base, token

    def req(self, path, data=None):
        r = urllib.request.Request(self.base + path, data=data, headers={"Authorization": "Bearer " + self.token})
        try:
            with urllib.request.urlopen(r, timeout=600) as resp:
                return json.loads(resp.read())
        except urllib.error.HTTPError as e:
            raise SystemExit(f"{path}: HTTP {e.code}: {e.read().decode(errors='replace')}") from None


def close(a, b, rel=1e-9):
    return math.isclose(float(a), float(b), rel_tol=rel, abs_tol=1e-6)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="/target/release/speedydb")
    ap.add_argument("--spdb", default="/work/hits_M.spdb")
    ap.add_argument("--duckdb", default="/work/hits_M.duckdb")
    ap.add_argument("--port", type=int, default=18081)
    ap.add_argument("--iters", type=int, default=20)
    ap.add_argument("--out", default="bench_results/demo/fair-hits.json")
    a = ap.parse_args()

    con = duckdb.connect(a.duckdb, read_only=True)
    tbl = con.execute("SHOW TABLES").fetchall()[0][0]
    n_duck = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
    ts_lo, ts_hi = con.execute(f"SELECT MIN(ts), MAX(ts) FROM {tbl}").fetchone()

    proc = subprocess.Popen([a.bin, "serve", a.spdb, "--http", f"127.0.0.1:{a.port}"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    try:
        sp = None
        for _ in range(600):
            try:
                sp = Speedy(f"http://127.0.0.1:{a.port}", read_reader_token(a.spdb + ".tokens"))
                health = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{a.port}/health", timeout=5).read())
                break
            except Exception:
                time.sleep(0.5)
        else:
            raise SystemExit("server did not start")
        n = health["rows"]
        assert n == n_duck, f"row counts differ: speedydb {n} duckdb {n_duck}"
        res, checks = {}, {}

        # 1. Viewport page at a fixed position in time order (the general table's storage order
        #    is (group, time), not DuckDB's rowid order, so the positional page is sorted by ts;
        #    rows with equal ts may come in either order, so the ts column is compared).
        off = min(1_000_000, n - 25)
        s, sv = timed(lambda i: sp.req(f"/viewport?offset={off}&limit=25&sort=ts"), a.iters)
        d, dv = timed(lambda i: con.execute(
            f"SELECT ts FROM {tbl} ORDER BY ts LIMIT 25 OFFSET {off}").fetchall(), max(3, a.iters // 4), warmup=0)
        checks["viewport_page"] = [r[0] for r in sv["rows"]] == [r[0] for r in dv]
        res["viewport_page"] = {"speedydb": s, "duckdb": d}

        # 2. Sorted page: first sort is a one-off cost; later pages reuse the permutation.
        t0 = time.perf_counter()
        first = sp.req("/viewport?offset=0&limit=25&sort=val&desc=1")
        first_ms = (time.perf_counter() - t0) * 1000.0
        soff = min(1_000_000, n - 25)
        s, sv = timed(lambda i: sp.req(f"/viewport?offset={soff}&limit=25&sort=val&desc=1"), a.iters)
        d, dv = timed(lambda i: con.execute(
            f"SELECT val FROM {tbl} ORDER BY val DESC LIMIT 25 OFFSET {soff}").fetchall(), max(3, a.iters // 4), warmup=0)
        checks["sorted_page"] = [r[3] for r in sv["rows"]] == [float(r[0]) for r in dv]
        res["sorted_page"] = {"speedydb": s, "speedydb_first_sort_ms": round(first_ms, 3),
                              "speedydb_sort_backend": first["sort_backend"], "duckdb": d}

        # 4. Brush, uncached: a different val threshold each iteration defeats the tile cache.
        bins = 64
        thresholds = [round(-0.5 + 0.01 * i, 2) for i in range(a.iters + 1)]

        def brush(i):
            return sp.req("/brush", f"0,4294967295,{thresholds[i]},{bins}".encode())

        s, sv = timed(brush, a.iters, warmup=0)
        # the same bins as SpeedyDB's reply (power-of-two widths over the table's time range)
        origin, bw = sv["bin_origin"], sv["bin_width"]

        def duck_brush(i):
            return con.execute(
                f"SELECT LEAST((ts - {origin}) // {bw}, {bins - 1}) AS b, COUNT(*), SUM(val) FROM {tbl} "
                f"WHERE val >= {thresholds[i]} GROUP BY b ORDER BY b").fetchall()

        d, dv = timed(duck_brush, a.iters, warmup=0)
        hist = [0] * len(sv["bins"])
        for b, c, _ in dv:
            hist[int(b)] = c
        checks["brush"] = sv["bins"] == hist and sv["count"] == sum(hist) and close(sv["sum"], sum(r[2] for r in dv), 1e-6)
        sc, _ = timed(lambda i: brush(a.iters - 1), a.iters)
        res["brush_uncached"] = {"speedydb": s, "duckdb": d, "speedydb_cached_repeat": sc}

        # 5. Region aggregate through each engine's SQL layer (`speedydb serve` names the table `t`).
        sql = f"SELECT region_id, COUNT(*), SUM(val) FROM {{t}} WHERE val >= 0.0 GROUP BY region_id ORDER BY region_id"
        s, sv = timed(lambda i: sp.req("/sql", sql.format(t="t").encode()), a.iters)
        d, dv = timed(lambda i: con.execute(sql.format(t=tbl)).fetchall(), a.iters)
        checks["region_agg_sql"] = len(sv["rows"]) == len(dv) and all(
            int(x[0]) == int(y[0]) and int(x[1]) == int(y[1]) and close(x[2], y[2], 1e-6) for x, y in zip(sv["rows"], dv))
        res["region_agg_sql"] = {"speedydb": s, "duckdb": d, "speedydb_fast_path": sv.get("fast_path_aggregates", 0)}

        out = {
            "rows": n,
            "host": platform.node(),
            "note": "SpeedyDB over HTTP loopback incl. JSON; DuckDB in-process. Same work and same answers per row.",
            "duckdb_version": duckdb.__version__,
            "results": res,
            "answers_match": checks,
        }
        os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
        json.dump(out, open(a.out, "w"), indent=2)
        print(json.dumps(out, indent=2))
        if not all(checks.values()):
            raise SystemExit(f"answers differ: {checks}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    main()
