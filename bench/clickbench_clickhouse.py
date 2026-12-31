"""ClickBench's 43 queries on ClickHouse (MergeTree, ClickBench's own table definition and
query file), answers checked against DuckDB on the same hits.parquet, like bench/clickbench.py
does for SpeedyDB. Timing: 3 runs, best of runs 2-3; ClickHouse's server-side elapsed time
(the number most favourable to it) and the HTTP round trip are both recorded.

    CH_URL=... CH_USER=... CH_PASSWORD=... python bench/clickbench_clickhouse.py \
        --parquet /work/parquet/hits.parquet --ch-file work/parquet/hits.parquet --load \
        --speedydb-results bench_results/clickbench/<machine>.json --out bench_results/clickbench/<machine>-clickhouse.json
"""
import argparse
import json
import math
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from clickbench import QDIR, check_answers, duckdb_connect, duckdb_runner, load_queries, rows_norm, timed3  # noqa: E402
from ch_client import ClickHouse  # noqa: E402

# Parquet stores these as integers (seconds / days since 1970); ClickBench's table has
# DateTime / Date columns.
CONVERT = {"EventTime": "toDateTime({c})", "ClientEventTime": "toDateTime({c})",
           "LocalEventTime": "toDateTime({c})", "EventDate": "toDate({c})"}


def load(ch, ch_file):
    create = (QDIR / "clickhouse_create.sql").read_text(encoding="utf-8")
    ch.query("DROP TABLE IF EXISTS hits", fmt=False)
    ch.query(create, fmt=False)
    cols = [r[0] for r in ch.query("SELECT name FROM system.columns WHERE table = 'hits' AND database = currentDatabase() "
                                   "ORDER BY position")["data"]]
    sel = ", ".join(CONVERT.get(c, "{c}").format(c=f"`{c}`") for c in cols)
    t0 = time.perf_counter()
    ch.query(f"INSERT INTO hits SELECT {sel} FROM file('{ch_file}', Parquet)", fmt=False,
             settings="max_insert_threads=8&input_format_parquet_allow_missing_columns=0")
    load_ms = (time.perf_counter() - t0) * 1e3
    t0 = time.perf_counter()
    ch.query("OPTIMIZE TABLE hits FINAL", fmt=False)
    opt_ms = (time.perf_counter() - t0) * 1e3
    rows, size, parts = ch.query("SELECT sum(rows), sum(bytes_on_disk), count() FROM system.parts "
                                 "WHERE table = 'hits' AND active")["data"][0]
    return {"load_ms": round(load_ms), "optimize_ms": round(opt_ms), "rows": int(rows),
            "bytes_on_disk": int(size), "parts": int(parts)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", required=True, help="hits.parquet for DuckDB (reference answers)")
    ap.add_argument("--ch-file", required=True, help="the same file as ClickHouse's file() sees it")
    ap.add_argument("--load", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--speedydb-results", help="bench/clickbench.py output to put side by side")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()

    ch = ClickHouse(os.environ["CH_URL"], os.environ["CH_USER"], os.environ["CH_PASSWORD"])
    report = {"benchmark": "clickbench-43", "engine": "clickhouse",
              "clickhouse_version": ch.query("SELECT version()")["data"][0][0]}
    if a.load:
        report["load"] = load(ch, a.ch_file)
        print("load:", report["load"], flush=True)

    # ClickHouse 25 keeps filter results between runs (query condition cache), which the
    # project's rules do not allow SpeedyDB: off here too
    nocache = os.environ.get("CH_SETTINGS", "use_query_condition_cache=0")

    def ch_run(sql):
        res = ch.query(sql.rstrip().rstrip(";"), settings=nocache)
        return [m["name"] for m in res["meta"]], res["data"], res["statistics"]["elapsed"] * 1e3

    cq, dq = load_queries("clickhouse.sql"), load_queries("duckdb.sql")
    idx = [int(x) - 1 for x in a.only.split(",") if x] or list(range(43))
    con, report["duckdb_version"] = duckdb_connect(a.parquet)
    sp = {}
    if a.speedydb_results:
        sp = {r["q"]: r for r in json.load(open(a.speedydb_results, encoding="utf-8"))["results"]}
    rows = []
    for i in idx:
        r = {"q": i + 1, "sql": cq[i]}
        server, trip, out, err = [], [], None, None
        for _ in range(3):
            t0 = time.perf_counter()
            try:
                out = ch_run(cq[i])
            except Exception as e:  # report, keep going
                err = str(e)[:300]
                break
            trip.append((time.perf_counter() - t0) * 1e3)
            server.append(out[2])
        if err:
            r["clickhouse_error"] = err
        else:
            r["clickhouse_first_ms"] = round(server[0], 2)
            r["clickhouse_hot_ms"] = round(min(server[1:]), 2)
            r["clickhouse_hot_roundtrip_ms"] = round(min(trip[1:]), 2)
            d_times, d_rows, d_err = timed3(lambda: con.execute(dq[i]).fetchall())
            if d_err:
                r["duckdb_error"] = d_err
            else:
                r["duckdb_hot_ms"] = round(min(d_times[1:]), 2)
                d_cols = [c[0] for c in con.description]
                r["answers"] = check_answers(lambda q: ch_run(q)[:2], duckdb_runner(con), cq[i], dq[i],
                                             out[0], out[1], d_cols, d_rows)
                if r["answers"].startswith("different"):
                    r["clickhouse_rows"] = [list(x)[:12] for x in rows_norm(out[1])[:12]]
                    r["duckdb_rows"] = [list(x)[:12] for x in rows_norm(d_rows)[:12]]
        if i + 1 in sp and "speedydb_hot_ms" in sp[i + 1]:
            r["speedydb_hot_ms"] = sp[i + 1]["speedydb_hot_ms"]
        rows.append(r)
        print(f"Q{i + 1:>2}  clickhouse {r.get('clickhouse_hot_ms', float('nan')):9.1f} ms   "
              f"speedydb {r.get('speedydb_hot_ms', float('nan')):9.1f}   duckdb {r.get('duckdb_hot_ms', float('nan')):9.1f}   "
              f"{r.get('answers', r.get('clickhouse_error', ''))[:70]}", flush=True)
    report["results"] = rows
    ok = [r for r in rows if all(k in r for k in ("clickhouse_hot_ms", "duckdb_hot_ms", "speedydb_hot_ms"))]
    if ok:
        geo = lambda k: round(math.exp(sum(math.log(max(r[k], 0.01)) for r in ok) / len(ok)), 2)
        report["summary"] = {
            "queries_all_three_ran": len(ok),
            "clickhouse_errors": sum("clickhouse_error" in r for r in rows),
            "answers_vs_duckdb": {k: sum(r.get("answers", "").split(" (")[0] == k for r in rows)
                                  for k in ("equal", "equal up to ties", "any rows valid", "different")},
            "geomean_hot_ms": {"clickhouse": geo("clickhouse_hot_ms"), "speedydb": geo("speedydb_hot_ms"),
                               "duckdb": geo("duckdb_hot_ms")},
            "total_hot_ms": {k: round(sum(r[f"{k}_hot_ms"] for r in ok), 1) for k in ("clickhouse", "speedydb", "duckdb")},
            "fastest_on": {k: sum(min(("clickhouse", "speedydb", "duckdb"), key=lambda e: r[f"{e}_hot_ms"]) == k for r in ok)
                           for k in ("clickhouse", "speedydb", "duckdb")},
        }
        print(json.dumps(report["summary"], indent=1))
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(report, indent=1, ensure_ascii=False), encoding="utf-8")


if __name__ == "__main__":
    main()
