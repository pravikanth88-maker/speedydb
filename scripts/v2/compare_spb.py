"""SpeedyDB on Vortex against SpeedyDB on SPB against DuckDB, from bench/clickbench.py results.

python3 scripts/v2/compare_spb.py <dir>   (with vortex.json and spb_duckdb_a.json, spb_duckdb_b.json)
"""
import json
import math
import sys
from pathlib import Path

d = Path(sys.argv[1])
vx = {r["q"]: r for r in json.loads((d / "vortex.json").read_text())["results"]}
spb = {}
for h in "ab":
    p = d / f"spb_duckdb_{h}.json"
    if p.exists():
        spb.update({r["q"]: r for r in json.loads(p.read_text())["results"]})


def geo(xs):
    xs = [max(x, 0.01) for x in xs]
    return math.exp(sum(map(math.log, xs)) / len(xs)) if xs else float("nan")


print(f"{'q':>3} {'vortex':>9} {'spb':>9} {'duckdb':>9} {'spb/vx':>7} {'spb/dk':>7}  first vx/spb   answers")
cols = {"vx": [], "spb": [], "dk": [], "vxf": [], "spbf": []}
for q in sorted(spb):
    a, b = vx.get(q, {}), spb[q]
    v, s, k = a.get("speedydb_hot_ms"), b.get("speedydb_hot_ms"), b.get("duckdb_hot_ms")
    if None in (v, s, k):
        print(f"{q:>3}  missing: {a.get('speedydb_error', '')[:60]} {b.get('speedydb_error', '')[:60]}")
        continue
    for key, x in (("vx", v), ("spb", s), ("dk", k), ("vxf", a["speedydb_first_ms"]), ("spbf", b["speedydb_first_ms"])):
        cols[key].append(x)
    print(f"{q:>3} {v:9.1f} {s:9.1f} {k:9.1f} {s / v:7.2f} {s / k:7.2f}  {a['speedydb_first_ms']:7.0f}/{b['speedydb_first_ms']:<7.0f} {b.get('answers', '')[:40]}")
g = {k: geo(v) for k, v in cols.items()}
print(f"\ngeometric mean of {len(cols['vx'])} queries, repeats: vortex {g['vx']:.1f} ms, spb {g['spb']:.1f} ms, duckdb {g['dk']:.1f} ms")
print(f"first runs: vortex {g['vxf']:.1f} ms, spb {g['spbf']:.1f} ms")
print(f"spb faster than vortex on {sum(s < v for s, v in zip(cols['spb'], cols['vx']))}, than duckdb on {sum(s < k for s, k in zip(cols['spb'], cols['dk']))}")
print("wrong answers:", sum(r.get("answers", "").startswith("different") for r in spb.values()))

# Same conditions: SPB and Vortex each run without DuckDB in between, taking turns by half
# (scripts/v2/fair_run.sh): DuckDB's buffer pool and files do not push either one's pages out.
alone = {}
for name in ("spb_alone", "vortex_alone"):
    alone[name] = {}
    for h in "ab":
        p = d / f"{name}_{h}.json"
        if p.exists():
            alone[name].update({r["q"]: r for r in json.loads(p.read_text())["results"]})
if alone["spb_alone"] and alone["vortex_alone"]:
    S, V = alone["spb_alone"], alone["vortex_alone"]
    qs = [q for q in sorted(S) if "speedydb_hot_ms" in S[q] and "speedydb_hot_ms" in V.get(q, {})]
    print(f"\nsame conditions (each format alone, taking turns), {len(qs)} queries")
    print(f"{'q':>3} {'vx first':>9} {'spb first':>9} {'vx hot':>8} {'spb hot':>8} {'first':>6} {'hot':>6}  faults spb/vx")
    for q in qs:
        s, v = S[q], V[q]
        print(f"{q:>3} {v['speedydb_first_ms']:9.1f} {s['speedydb_first_ms']:9.1f} {v['speedydb_hot_ms']:8.1f} {s['speedydb_hot_ms']:8.1f} "
              f"{s['speedydb_first_ms'] / v['speedydb_first_ms']:6.2f} {s['speedydb_hot_ms'] / v['speedydb_hot_ms']:6.2f}  {s.get('speedydb_majflt')}/{v.get('speedydb_majflt')}")
    for k, label in (("speedydb_first_ms", "first runs"), ("speedydb_hot_ms", "repeats")):
        gs, gv = geo([S[q][k] for q in qs]), geo([V[q][k] for q in qs])
        slow = [q for q in qs if S[q][k] > 1.2 * V[q][k]]
        print(f"{label}: vortex {gv:.1f} ms, spb {gs:.1f} ms ({gv / gs:.2f}x), spb faster on {sum(S[q][k] < V[q][k] for q in qs)}, more than 20% slower on {slow}")
