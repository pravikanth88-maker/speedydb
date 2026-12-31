"""Where each ClickBench query spends its time (Phase 3, step 0).

For each query: two warm runs (the faster counts), then EXPLAIN-JSON for the physical plan with
per-operator metrics. Writes one plan file per query and prints a line per query: wall ms, CPU ms
by kind of operator (summed over threads, so it can exceed wall time), rows out of the scans.

Usage: profile_queries.py --bin B --table DIR --out DIR [--only 5,9,10]
"""
import argparse, json, pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "bench"))
from clickbench import SpeedyDB, breakdown, load_queries  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--bin", required=True)
ap.add_argument("--table", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--only", default="")
a = ap.parse_args()
out = pathlib.Path(a.out)
out.mkdir(parents=True, exist_ok=True)
qs = load_queries("datafusion.sql")
idx = [int(x) for x in a.only.split(",") if x] or list(range(1, 44))
db = SpeedyDB(a.bin, a.table)
summary = []
for q in idx:
    sql = qs[q - 1]
    runs = [db.run(sql) for _ in range(3)]
    if any("error" in r for r in runs):
        print(f"Q{q}: error {runs[-1].get('error')}", flush=True)
        continue
    ms = min(r["ms"] for r in runs[1:])
    ex = db.run("EXPLAIN-JSON " + sql)
    plan = ex.get("explain", {}).get("physical_plan", "") if isinstance(ex.get("explain"), dict) else ""
    (out / f"q{q:02}.txt").write_text(f"-- Q{q}: {ms:.1f} ms\n{sql}\n\n{plan}\n", encoding="utf-8")
    b = breakdown(plan)
    cpu = " ".join(f"{k} {v:.0f}" for k, v in sorted(b["ms"].items(), key=lambda kv: -kv[1]))
    print(f"Q{q:>2} {ms:8.1f} ms | cpu ms: {cpu} | scan rows {b['scan_rows']:,}", flush=True)
    summary.append({"q": q, "ms": ms, "breakdown": b})
(out / "summary.json").write_text(json.dumps(summary, indent=1))
db.close()
