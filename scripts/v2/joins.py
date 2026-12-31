"""Join benchmarks on SPB: TPC-H and the Join Order Benchmark, one arm per switch, and DuckDB.

Every arm is one program kept open; per query the arms take turns in an order that rotates.
First run and median of the repeats per query; each answer is checked against DuckDB's (numbers to
6 digits, the order of rows not compared). Run it alone.

    python3 scripts/v2/joins.py tpch10|job [rounds=3] [out.json] [queries, e.g. 1,6 or 1a,2b]

ARMS=off,join,like,all,duckdb picks arms; BIN=<program>. Arm `new` is a second program, BIN_NEW;
`new_abc` the same with SPEEDYDB_JOINS2=abc (without change d of docs/PLAN_MIGRATION.md, second round).
"""

import datetime
import decimal
import json
import os
import re
import statistics as st
import subprocess
import sys
import threading
import time

import duckdb

BIN = os.environ.get("BIN", "/target/live/release/speedydb")
J, L = "SPEEDYDB_JOIN_FILTER", "SPEEDYDB_LIKE_CODES"
SWITCHES = {"off": {J: "off", L: "off"}, "join": {J: "on", L: "off"}, "like": {J: "off", L: "on"}, "all": {J: "on", L: "on"}, "new": {J: "on", L: "on"}}
SWITCHES |= {f"new_{x}": {J: "on", L: "on", "SPEEDYDB_JOINS2": x} for x in ("abc", "abd", "acd", "bcd", "off")}
what = sys.argv[1]
ROUNDS = int(sys.argv[2]) if len(sys.argv) > 2 else 3
OUT = sys.argv[3] if len(sys.argv) > 3 and sys.argv[3] != "-" else None
ROOT = f"{os.environ.get('BENCH_DATA', '/work')}/{what}"  # BENCH_DATA: the folder with job/ and tpch10/
Q = re.sub(r"\bat(?=\.)|(?<=AS )at\b", '"at"', open(f"{ROOT}/queries.sql").read()).splitlines()
NAMES = open(f"{ROOT}/names.txt").read().split() if what == "job" else [str(i + 1) for i in range(len(Q))]
if len(sys.argv) > 4:
    pick = sys.argv[4].split(",")
    Q, NAMES = [q for q, n in zip(Q, NAMES) if n in pick], [n for n in NAMES if n in pick]
ARMS = os.environ.get("ARMS", "off,join,like,all,duckdb").split(",")
LIMIT = float(os.environ.get("LIMIT_S", "60"))
tables = [t.removesuffix(".done") for t in sorted(os.listdir(f"{ROOT}/spb")) if t.endswith(".done")]


def start(a):
    args = [x for t in tables for x in ("--table", f"{t}={ROOT}/spb/{t}")]
    return subprocess.Popen([os.environ["BIN_NEW"] if a.startswith("new") else BIN, "sql-batch", "-", *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env={**os.environ, "SPEEDYDB_SETTINGS": "off", **SWITCHES[a]})


P = {a: start(a) for a in ARMS if a != "duckdb"}
D = duckdb.connect(f"{ROOT}/{'job' if what == 'job' else 'tpch'}.duckdb", read_only=True, config={"memory_limit": os.environ.get("DUCK_MEM", "6GB")})


def cell(v):
    if isinstance(v, bool) or v is None:
        return v
    if isinstance(v, (int, float, decimal.Decimal)):
        return float(f"{float(v):.6g}")
    if isinstance(v, (datetime.date, datetime.datetime)):
        return str(v)[:10]
    try:
        return float(f"{float(v):.6g}")
    except ValueError:
        return str(v)[:10] if len(str(v)) >= 10 and str(v)[4:5] == "-" else str(v)


def rows(rs):
    return sorted(json.dumps([cell(v) for v in (r.values() if isinstance(r, dict) else r)]) for r in rs)


def same(a, b):
    """Equal but for the last digits: DuckDB's averages are doubles, ours decimals."""
    def eq(x, y):
        return x == y or isinstance(x, float) and isinstance(y, float) and abs(x - y) <= 1e-4 * max(abs(x), abs(y))
    if a == b:
        return True
    return len(a) == len(b) and all(len(x) == len(y) and all(map(eq, x, y)) for x, y in zip(map(json.loads, a), map(json.loads, b)))


def ask(a, q):
    """(ms, rows), or (None, why)."""
    if a == "duckdb":
        t = time.perf_counter()
        r = D.execute(q).fetchall()
        return (time.perf_counter() - t) * 1000, rows(r)
    p = P[a]
    late = threading.Timer(LIMIT, p.kill)
    late.start()
    try:
        p.stdin.write(q + "\n")
        p.stdin.flush()
        while True:
            line = p.stdout.readline()
            if not line:
                P[a] = start(a)
                ask(a, "SELECT 1")
                return None, "stopped (over the time limit, or it crashed)"
            if line.startswith("{"):
                r = json.loads(line)
                return (None, r["error"]) if "error" in r else (r["ms"], rows(r["rows"]))
    finally:
        late.cancel()


for a in P:
    ask(a, "SELECT 1")
out, wrong, failed = {}, [], {}
print("ms, median of repeats " + "".join(f"{a:>10}" for a in ARMS), flush=True)
for i, (n, q) in enumerate(zip(NAMES, Q)):
    ms, ans = {a: [] for a in ARMS}, {}
    for r in range(ROUNDS + 1):
        k = (r + i) % len(ARMS)
        for a in ARMS[k:] + ARMS[:k]:
            if (n, a) in failed:
                continue
            t, got = ask(a, q)
            if t is None:
                failed[n, a] = got
                continue
            ms[a].append(t)
            ans.setdefault(a, got)
    base = ans.get("duckdb", ans.get("off", next(iter(ans.values()), None)))
    wrong += [f"{n} {a}" for a in ans if not same(ans[a], base)]
    out[n] = {a: [round(x, 2) for x in v] for a, v in ms.items()}
    print(f"{n:<22}" + "".join(f"{st.median(v[1:]):10.1f}" if len(v) > 1 else f"{'-':>10}" for v in ms.values()), flush=True)
ok = [n for n in out if all(len(v) > 1 for v in out[n].values())]
for name, f in [("repeats", lambda v: st.median(v[1:])), ("first runs", lambda v: v[0])]:
    g = {a: st.geometric_mean(f(out[n][a]) for n in ok) for a in ARMS}
    total = {a: sum(f(out[n][a]) for n in ok) for a in ARMS}
    print(f"{name}: geomean ms", {a: round(g[a], 1) for a in ARMS}, "sum s", {a: round(total[a] / 1000, 2) for a in ARMS}, "| off / arm", {a: round(g["off"] / g[a], 3) for a in ARMS if "off" in g})
for a in ARMS:
    if a not in ("off", "duckdb") and "off" in ARMS:
        x = {n: st.median(out[n]["off"][1:]) / st.median(out[n][a][1:]) for n in ok}
        print(f"{a}: over 1.1x faster {sum(v > 1.1 for v in x.values())}, over 1.1x slower", {n: round(1 / v, 2) for n, v in x.items() if v < 1 / 1.1} or "none")
if "new" in ARMS and "all" in ARMS:
    x = {n: st.median(out[n]["new"][1:]) / st.median(out[n]["all"][1:]) for n in ok}
    print(f"new/all: geomean {st.geometric_mean(x.values()):.3f}, over 1.1x slower", {n: round(v, 2) for n, v in x.items() if v > 1.1} or "none")
for a in ARMS:
    if a.startswith("new_") and "new" in ARMS:
        x = {n: st.median(out[n][a][1:]) / st.median(out[n]["new"][1:]) for n in ok}
        print(f"{a}/new: geomean {st.geometric_mean(x.values()):.3f}")
print("queries counted", len(ok), "of", len(out), "| answers unlike DuckDB's:", wrong or "none", "| failed:", {f"{n} {a}": w[:120] for (n, a), w in failed.items()} or "none")
if OUT:
    json.dump({"rounds": ROUNDS, "ms": out, "wrong": wrong, "failed": [f"{n} {a}: {w}" for (n, a), w in failed.items()]}, open(OUT, "w"))
