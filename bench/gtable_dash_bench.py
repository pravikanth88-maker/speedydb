#!/usr/bin/env python3
"""
Dashboard queries on a general table vs the 4-column `.spdb` table, same data.

The 4-column `hits_M.spdb` maps ClickBench `hits` to ts = EventDate (days), region_id =
RegionID % 64, val = ResolutionWidth (tools/import_dataset.py). The general table is the full
105-column Vortex import adopted as is, with roles time = EventDate, value = ResolutionWidth,
group = RegionID (all ~9,000 regions, no 64 limit).

For each query of bench/queries/hits.json (time range, val >= val_min, per-region COUNT/SUM,
plus the cube's time buckets) this runs:
  * general:  GET /t/hits/agg?t0&t1&v=ResolutionWidth&vmin&g=RegionID&b=<buckets>
  * 4-column: POST /sql on table t (fast path: COUNT/SUM by region over ts/val ranges);
              cube cells through SQL with CASE buckets
and checks that rolling the general answer up to RegionID % 64 gives the 4-column answer
exactly (counts) and to 1e-9 (sums). Also times the same aggregate through SQL on the general
table (the index fast path) and as plain DataFusion over the Vortex parts.

    python bench/gtable_dash_bench.py --bin /target/live/release/speedydb \
        --spdb /work/hits_M.spdb --vortex /work/hits_g --out out.json
"""
from __future__ import annotations

import argparse
import json
import signal
import socket
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def cube_spec(ts_min: int, ts_max: int, row_dim: int, col_dim: int) -> dict:
    """The dashboard cube's time buckets: 10 row buckets and 8 column buckets over the range."""
    span = ts_max - ts_min + 1
    return {"o": ts_min, "rw": max(1, -(-span // 10)), "cw": max(1, -(-span // 8)),
            "row_dim": row_dim, "col_dim": col_dim}


class Server:
    def __init__(self, binary, spdb, vortex, spdb_table=None):
        port = free_port()
        self.url = f"http://127.0.0.1:{port}"
        t0 = time.time()
        extra = ["--gtable", f"spdb4={spdb_table}"] if spdb_table else []
        self.proc = subprocess.Popen([binary, "serve", spdb, "--http", f"127.0.0.1:{port}", "--memory-live", "--memory-tables",
                                      "--gtable", f"hits={vortex};time=EventDate;value=ResolutionWidth;group=RegionID"] + extra,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.log = []
        while True:
            if self.proc.poll() is not None:
                raise RuntimeError("server exited: " + self.proc.stdout.read())
            try:
                urllib.request.urlopen(self.url + "/health", timeout=1).read()
                break
            except OSError:
                time.sleep(0.2)
        self.start_s = time.time() - t0
        tok = Path(spdb + ".tokens").read_text().split("\n")
        self.token = next(l.split()[1] for l in tok if l.startswith("reader ") or l.startswith("admin "))

    def get(self, path):
        r = urllib.request.urlopen(urllib.request.Request(self.url + path, headers={"Authorization": f"Bearer {self.token}"}), timeout=600)
        return json.loads(r.read())

    def post(self, path, body):
        r = urllib.request.urlopen(urllib.request.Request(self.url + path, data=body.encode(), method="POST", headers={"Authorization": f"Bearer {self.token}"}), timeout=600)
        return json.loads(r.read())

    def sql(self, q, explain=False):
        try:
            r = urllib.request.urlopen(urllib.request.Request(self.url + "/sql" + ("?explain=1" if explain else ""), data=q.encode(), method="POST", headers={"Authorization": f"Bearer {self.token}"}), timeout=3600)
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"{q}\n-> {e.code} {e.read()[:500]!r}") from None
        return json.loads(r.read())

    def stop(self):
        self.proc.send_signal(signal.SIGTERM)
        self.proc.wait()


def timed(f, runs):
    f()
    ts = []
    for _ in range(runs):
        t0 = time.perf_counter()
        out = f()
        ts.append((time.perf_counter() - t0) * 1e3)
    return statistics.median(ts), out


def bucket_case(o, w, m, col):
    return f"CASE WHEN {col} < {o} THEN 0 ELSE least(({col} - {o}) / {w}, {m}) END"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--spdb", required=True)
    ap.add_argument("--vortex", required=True, help="directory of hits Vortex parts (adopted as a general table)")
    ap.add_argument("--queries", default=str(Path(__file__).resolve().parent / "queries" / "hits.json"))
    ap.add_argument("--runs", type=int, default=7)
    ap.add_argument("--out", default="")
    ap.add_argument("--wait-sorted", action="store_true", help="wait until the adopted parts are re-sorted before measuring")
    ap.add_argument("--spdb-table", default="", help="also run every query on the .spdb file imported as a general table here "
                    "(speedydb import-spdb, done first if the directory holds no table): the same data on the general engine")
    a = ap.parse_args()
    import_s = None
    if a.spdb_table and not (Path(a.spdb_table) / "table.spec").exists():
        t0 = time.time()
        subprocess.run([a.bin, "import-spdb", a.spdb, a.spdb_table], check=True)
        import_s = round(time.time() - t0, 1)
        print(f"imported {a.spdb} as a general table in {import_s} s")
    srv = Server(a.bin, a.spdb, a.vortex, a.spdb_table or None)
    sort_wait_s = None
    if a.wait_sorted:
        t0 = time.time()
        while True:
            i = srv.get("/t/hits/info")
            if i["unsorted_parts"] <= i.get("resort_failed", 0):
                break
            time.sleep(2)
        if i.get("resort_failed"):
            print(f"warning: {i['resort_failed']} parts could not be re-sorted (see the server log)")
        sort_wait_s = round(time.time() - t0, 1)
        print(f"adopted parts re-sorted after {sort_wait_s} s")
    info = srv.get("/t/hits/info")
    print(f"server up in {srv.start_s:.1f} s; general table: {info['rows']:,} rows, {info['parts']} parts, {info['granules']} granules, "
          f"{info['group_counts'][0]:,} regions")
    ts_min, ts_max = (int(x) for x in srv.sql("SELECT min(ts), max(ts) FROM t")["rows"][0])
    results = []
    try:
        for q in json.loads(Path(a.queries).read_text()):
            spec = cube_spec(ts_min, ts_max, q["row_dim"], q["col_dim"])
            buckets = []
            if spec["row_dim"] == 1:
                buckets.append((spec["o"], spec["rw"], 9))
            if spec["col_dim"] == 0:
                buckets.append((spec["o"], spec["cw"], 7))
            b = ",".join(f"{o}:{w}:{m}" for o, w, m in buckets)
            path = (f"/t/hits/agg?t0={q['ts_lo']}&t1={q['ts_hi']}&v=ResolutionWidth&vmin={float(q['val_min'])!r}&g=RegionID"
                    + (f"&b={b}" if b else ""))
            g_ms, g = timed(lambda: srv.get(path), a.runs)
            # roll up to region % 64 (and the same buckets)
            gen = {}
            for key, cell, cnt, s, _mn, _mx in g["cells"]:
                k = (abs(int(key)) % 64 if key is not None else 0, cell)
                c = gen.setdefault(k, [0, 0.0])
                c[0] += cnt
                c[1] += s
            # 4-column reference through SQL on t
            keys = ["region_id"] + [bucket_case(o, w, m, "ts") for o, w, m in buckets]
            where = f"ts >= {q['ts_lo']} AND ts <= {q['ts_hi']} AND val >= {float(q['val_min'])!r}"
            sql4 = f"SELECT {', '.join(keys)}, COUNT(*), SUM(val) FROM t WHERE {where} GROUP BY {', '.join(f'{i + 1}' for i in range(len(keys)))}"
            f_ms, ref = timed(lambda: srv.sql(sql4), a.runs)
            want = {}
            for row in ref["rows"]:
                cell = 0
                for (o, w, m), bv in zip(buckets, row[1:1 + len(buckets)]):
                    cell = cell * (m + 1) + int(bv)
                want[(int(row[0]), cell)] = [int(row[-2]), float(row[-1])]
            assert set(gen) == set(want), f"{q['name']}: cells differ ({len(gen)} vs {len(want)})"
            for k in want:
                assert gen[k][0] == want[k][0], f"{q['name']} {k}: count {gen[k][0]} != {want[k][0]}"
                assert abs(gen[k][1] - want[k][1]) <= 1e-9 * max(1.0, abs(want[k][1])), f"{q['name']} {k}: sum {gen[k][1]} != {want[k][1]}"
            # the same aggregate through SQL on the general table (index fast path), and as plain DataFusion
            gkeys = ['"RegionID"'] + [bucket_case(o, w, m, 'CAST(CAST("EventDate" AS INT) AS BIGINT)') for o, w, m in buckets]
            gwhere = (f"\"EventDate\" >= to_date('{ts_date(q['ts_lo'])}') AND \"EventDate\" <= to_date('{ts_date(q['ts_hi'])}') "
                      f"AND \"ResolutionWidth\" >= {float(q['val_min'])!r}")
            sqlg = f'SELECT "RegionID", COUNT(*), SUM("ResolutionWidth") FROM hits WHERE {gwhere} GROUP BY "RegionID"'
            s_ms, sg = timed(lambda: srv.sql(sqlg), a.runs)
            # check it: per region % 64, over all cells
            got_r, want_r = {}, {}
            for key, cnt, sm in sg["rows"]:
                c = got_r.setdefault(abs(int(key)) % 64 if key is not None else 0, [0, 0.0])
                c[0] += int(cnt)
                c[1] += float(sm or 0)
            for (reg, _), (cnt, sm) in want.items():
                c = want_r.setdefault(reg, [0, 0.0])
                c[0] += cnt
                c[1] += sm
            assert {k: v[0] for k, v in got_r.items()} == {k: v[0] for k, v in want_r.items()}, f"{q['name']}: general SQL counts differ"
            assert all(abs(got_r[k][1] - want_r[k][1]) <= 1e-9 * max(1.0, abs(want_r[k][1])) for k in want_r), f"{q['name']}: general SQL sums differ"
            # The 4-column file as a general table: same data, the general engine; exact answers.
            s4_ms = None
            if a.spdb_table:
                p4 = (f"/t/spdb4/agg?t0={q['ts_lo']}&t1={q['ts_hi']}&v=val&vmin={float(q['val_min'])!r}&g=region_id"
                      + (f"&b={b}" if b else ""))
                s4_ms, g4 = timed(lambda: srv.get(p4), a.runs)
                got4 = {(int(k), cell): [cnt, sm] for k, cell, cnt, sm, _mn, _mx in g4["cells"]}
                assert set(got4) == set(want), f"{q['name']}: spdb4 general cells differ ({len(got4)} vs {len(want)})"
                for k in want:
                    assert got4[k][0] == want[k][0], f"{q['name']} {k}: spdb4 general count {got4[k][0]} != {want[k][0]}"
                    assert abs(got4[k][1] - want[k][1]) <= 1e-9 * max(1.0, abs(want[k][1])), f"{q['name']} {k}: spdb4 general sum {got4[k][1]} != {want[k][1]}"
            sqlg_df = f"SELECT {', '.join(gkeys)}, COUNT(*), SUM(\"ResolutionWidth\") FROM hits WHERE {gwhere} GROUP BY {', '.join(str(i + 1) for i in range(len(gkeys)))}"
            d_ms, _ = timed(lambda: srv.sql(sqlg_df), max(1, a.runs // 3))
            r = {"name": q["name"], "general_agg_ms": round(g_ms, 3), "server_ms": g["ms"], "granules_from_totals": g["granules_from_totals"],
                 "granules_scanned": g["granules_scanned"], "spdb4_sql_ms": round(f_ms, 3), "general_sql_index_ms": round(s_ms, 3),
                 "general_sql_datafusion_ms": round(d_ms, 3), "cells": len(g["cells"]), "answers": "equal"}
            if s4_ms is not None:
                r["spdb_as_general_ms"] = round(s4_ms, 3)
            # How each SQL form ran (untimed): index answers, plan with per-operator metrics.
            r["explain"] = {"general_sql_index": srv.sql(sqlg, explain=True).get("explain"),
                            "general_sql_datafusion": srv.sql(sqlg_df, explain=True).get("explain")}
            results.append(r)
            print(f"  OK [{q['name']:<15}] general /agg {g_ms:8.2f} ms ({g['granules_from_totals']} granules from totals, {g['granules_scanned']} scanned) | "
                  f"4-col SQL {f_ms:7.2f} ms | general SQL (index) {s_ms:7.2f} ms | DataFusion on parts {d_ms:8.1f} ms | equal"
                  + (f" | .spdb as general {s4_ms:7.2f} ms" if s4_ms is not None else ""))
        brush = None
        if a.spdb_table:
            # The brush tile: .spdb `/brush` vs the general table's; same counts.
            b_old_ms, b_old = timed(lambda: srv.post("/brush", "0,4294967295,0,64"), a.runs)
            b_new_ms, b_new = timed(lambda: srv.post("/t/spdb4/brush", ",,0,64"), a.runs)
            assert b_old["count"] == b_new["count"], f"brush counts differ: {b_old['count']} vs {b_new['count']}"
            brush = {"repeat_spdb_ms": round(b_old_ms, 3), "repeat_general_ms": round(b_new_ms, 3), "count": b_new["count"]}
            print(f"  OK [brush repeat   ] .spdb /brush {b_old_ms:7.2f} ms | general /t/spdb4/brush {b_new_ms:7.2f} ms | same count")
            # A drag: a new random window every call (no repeats, so the .spdb tile cache misses).
            # The general brush counts whole cells (t0_used..t1_used); the .spdb brush is asked for
            # that same window, so the counts must be equal.
            import random
            rnd = random.Random(11)
            lo, hi = b_new["bin_origin"], b_new["bin_origin"] + b_new["bin_width"] * 64
            lat_old, lat_new, lat_exact = [], [], []
            for _ in range(max(20, a.runs * 4)):
                x = rnd.randrange(lo, hi)
                y = rnd.randrange(x, hi)
                t0 = time.perf_counter()
                g = srv.post("/t/spdb4/brush", f"{x},{y},0,64")
                lat_new.append((time.perf_counter() - t0) * 1e3)
                u0, u1 = max(0, g["t0_used"]), min(4294967295, g["t1_used"])
                t0 = time.perf_counter()
                s = srv.post("/brush", f"{u0},{u1},0,64")
                lat_old.append((time.perf_counter() - t0) * 1e3)
                t0 = time.perf_counter()
                e = srv.post("/t/spdb4/brush?exact=1", f"{x},{y},0,64")
                lat_exact.append((time.perf_counter() - t0) * 1e3)
                assert s["count"] == g["count"], f"drag {x}..{y}: .spdb {s['count']} vs general {g['count']}"
            p = lambda v, q: sorted(v)[min(len(v) - 1, int(q * len(v)))]
            brush["drag"] = {"n": len(lat_new), "spdb_p50_ms": round(p(lat_old, .5), 3), "spdb_p99_ms": round(p(lat_old, .99), 3),
                             "general_p50_ms": round(p(lat_new, .5), 3), "general_p99_ms": round(p(lat_new, .99), 3),
                             "general_exact_p50_ms": round(p(lat_exact, .5), 3)}
            print(f"  OK [brush drag     ] .spdb p50/p99 {p(lat_old, .5):7.2f}/{p(lat_old, .99):7.2f} ms | general {p(lat_new, .5):7.2f}/{p(lat_new, .99):7.2f} ms"
                  f" | general exact=1 p50 {p(lat_exact, .5):7.2f} ms | same counts")
        try:
            gpu = srv.get("/metrics").get("gpu")
            if gpu:
                print(f"gpu {json.dumps(gpu)}")
        except Exception as e:  # noqa: BLE001 (older binaries have no gpu field)
            print(f"gpu metrics unavailable: {e}")
    finally:
        srv.stop()
    out = {"table": info, "server_start_s": round(srv.start_s, 2), "runs": a.runs, "results": results, "resort_wait_s": sort_wait_s,
           "spdb_import_s": import_s, "brush": brush,
           "method": "client round trip over HTTP (JSON), median; answers rolled up to RegionID % 64 and checked against the 4-column table"}
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(json.dumps(out, indent=2) + "\n")
        print("Wrote", a.out)


def ts_date(days: int) -> str:
    import datetime
    epoch = datetime.date(1970, 1, 1)
    lo, hi = (datetime.date.min - epoch).days, (datetime.date.max - epoch).days
    return (epoch + datetime.timedelta(days=max(lo, min(int(days), hi)))).isoformat()


if __name__ == "__main__":
    main()
