"""
Real-data dashboard benchmark, SpeedyDB vs DuckDB, the same SQL in both (replaces the
`bench-file` kernel benchmark retired with the .spdb engine in B6).

For each query in bench/queries/<key>.json (time range, value threshold, cube dimensions) one
SQL statement groups by region plus the cube's time buckets, as the dashboard does:
  row_dim 1: 10 time buckets over the table's range   col_dim 0: 8 time buckets
  col_dim 1: region band (region_id >> 4)             row_dim/col_dim 2: none
SpeedyDB serves <key>_M.spdb as general table `t` (imported next to it on first use), and runs
each statement --runs times through one `sql-batch` process; DuckDB runs it on its native copy
(<key>_M.duckdb, table `mapped`) --runs times. Medians are reported; answers must be equal
(counts exactly, sums to 1e-9 relative).

    python bench/fair_sql.py --bin target/release/speedydb --data /work --machine laptop \
        [--datasets nyc_taxi,ghcn,bls,hits] [--runs 9] [--out bench_results/fair_sql]
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time

import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests"))
from spdb_testutil import rows_match  # noqa: E402

QUERY_FILES = {"nyc_taxi": "nyc_taxi_jan23.json"}


def bucket(o, w, m, div):
    return f"CASE WHEN ts < {o} THEN 0 ELSE least((CAST(ts AS BIGINT) - {o}) {div} {w}, {m}) END"


def sql_for(q, ts_min, ts_max, table, div):
    span = ts_max - ts_min + 1
    rw, cw = max(1, -(-span // 10)), max(1, -(-span // 8))
    keys = ["region_id"]
    if q["row_dim"] == 1:
        keys.append(f"{bucket(ts_min, rw, 9, div)} AS rb")
    if q["col_dim"] == 0:
        keys.append(f"{bucket(ts_min, cw, 7, div)} AS cb")
    elif q["col_dim"] == 1:
        keys.append("region_id >> 4 AS band")
    names = [k.split(" AS ")[-1] for k in keys]
    where = f"ts >= {q['ts_lo']} AND ts <= {q['ts_hi']} AND val >= CAST({float(q['val_min'])!r} AS FLOAT)"
    return (f"SELECT {', '.join(keys)}, COUNT(*) AS n, SUM(CAST(val AS DOUBLE)) AS s FROM {table} "
            f"WHERE {where} GROUP BY {', '.join(names)} ORDER BY {', '.join(names)}")


def run_dataset(binary, data, key, runs):
    spdb, duck = os.path.join(data, f"{key}_M.spdb"), os.path.join(data, f"{key}_M.duckdb")
    with open(os.path.join(ROOT, "bench", "queries", QUERY_FILES.get(key, f"{key}.json"))) as f:
        queries = json.load(f)
    con = duckdb.connect(duck, read_only=True)
    ts_min, ts_max = con.execute("SELECT min(ts), max(ts) FROM mapped").fetchone()
    # SpeedyDB: the first start imports the file (timed apart from the queries)
    t0 = time.perf_counter()
    subprocess.run([binary, "sql", spdb, "SELECT 1"], capture_output=True, check=True)
    import_s = time.perf_counter() - t0
    sp_sql = [sql_for(q, ts_min, ts_max, "t", "/") for q in queries]
    lines = [s for s in sp_sql for _ in range(runs)]
    proc = subprocess.run([binary, "sql-batch", spdb], input="\n".join(lines) + "\n", capture_output=True, text=True, check=True)
    out = [json.loads(x) for x in proc.stdout.splitlines() if x.strip()]
    results = []
    for i, q in enumerate(queries):
        mine = out[i * runs:(i + 1) * runs]
        if any("error" in m for m in mine):
            results.append({"query": q["name"], "error": next(m["error"] for m in mine if "error" in m)})
            continue
        dsql = sql_for(q, ts_min, ts_max, "mapped", "//")
        times, want = [], None
        for _ in range(runs):
            t = time.perf_counter()
            want = [list(r) for r in con.execute(dsql).fetchall()]
            times.append((time.perf_counter() - t) * 1e3)
        results.append({
            "query": q["name"],
            "speedydb_ms": round(statistics.median(m["ms"] for m in mine), 3),
            "duckdb_ms": round(statistics.median(times), 3),
            "index_answers": mine[0].get("fast_path_aggregates", 0),
            "groups": len(want),
            "answers_equal": rows_match(mine[-1]["rows"], want),
            "sql": sp_sql[i],
        })
    con.close()
    return {"dataset": key, "tier": "M", "runs": runs, "speedydb_import_s": round(import_s, 2), "queries": results}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--data", required=True)
    ap.add_argument("--machine", default=os.environ.get("COMPUTERNAME") or os.uname().nodename)
    ap.add_argument("--datasets", default="nyc_taxi,ghcn,bls,hits")
    ap.add_argument("--runs", type=int, default=9)
    ap.add_argument("--out", default=os.path.join(ROOT, "bench_results", "fair_sql"))
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    bad = 0
    for key in a.datasets.split(","):
        if not os.path.exists(os.path.join(a.data, f"{key}_M.spdb")):
            print(f"skip {key}: {key}_M.spdb not in {a.data}")
            continue
        r = run_dataset(a.bin, a.data, key, a.runs)
        r["machine"] = a.machine
        with open(os.path.join(a.out, f"{a.machine}-{key}_M.json"), "w") as f:
            json.dump(r, f, indent=1)
        for q in r["queries"]:
            if "error" in q or not q["answers_equal"]:
                bad += 1
            print(f"{key:9} {q['query']:16} " + (f"ERROR {q['error']}" if "error" in q else
                  f"speedydb {q['speedydb_ms']:9.2f} ms  duckdb {q['duckdb_ms']:9.2f} ms  "
                  f"groups {q['groups']:5}  index {q['index_answers']}  {'equal' if q['answers_equal'] else 'DIFFERENT'}"))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
