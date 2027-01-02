"""A/B of ClickBench queries under two settings of the environment, run inside a container:
best ms of N runs per process, settings alternated twice, and a digest of each answer's rows
(sorted, so row order does not count; LIMIT without ORDER BY can still differ).

  docker run --rm -v "$(pwd -W)":/src -v speedydb-target:/target -v speedydb-bench:/work -w /src \
    speedydb-test:vortex python3 scripts/v2/ab_queries.py --bin /target/fast/release/speedydb \
    --table /work/hits_spb --only 9,10 --a SPEEDYDB_X=off --b SPEEDYDB_X=on
"""
import argparse, hashlib, json, os, subprocess

ap = argparse.ArgumentParser()
ap.add_argument("--bin", required=True)
ap.add_argument("--table", required=True)
ap.add_argument("--only", required=True)
ap.add_argument("--a", default="", help="NAME=VALUE[,NAME=VALUE] for setting A (BIN=path: another binary)")
ap.add_argument("--b", default="", help="the same for setting B")
ap.add_argument("--n", type=int, default=5)
ap.add_argument("--rounds", type=int, default=2)
a = ap.parse_args()
qs = open("bench/queries/clickbench/datafusion.sql").read().splitlines()


def env_of(s):
    e = dict(os.environ)
    for kv in filter(None, s.split(",")):
        k, v = kv.split("=", 1)
        e[k] = v
    return e


def run(sql, s):
    # BIN=/path in a setting runs another binary (comparing builds)
    env = env_of(s)
    p = subprocess.run([env.pop("BIN", a.bin), "sql-batch", "-", "--table", f"hits={a.table}", "--repeat", str(a.n)], input=sql, capture_output=True, text=True, encoding="utf-8", env=env)
    lines = [json.loads(l) for l in p.stdout.splitlines() if l.strip().startswith("{")]
    if not lines:
        return None, "error: " + p.stderr.strip()[-200:]
    d = lines[-1]
    if "error" in d:
        return None, "error: " + str(d["error"])[:200]
    rows = d.get("rows", [])
    return d.get("ms"), hashlib.md5(json.dumps(sorted(json.dumps(r) for r in rows)).encode()).hexdigest()[:8]


tot = {"a": [], "b": []}
for q in [int(x) for x in a.only.split(",")]:
    sql = qs[q - 1] + "\n"
    best, dig = {"a": [], "b": []}, {"a": set(), "b": set()}
    for _ in range(a.rounds):
        for k, s in (("a", a.a), ("b", a.b)):
            ms, d = run(sql, s)
            if ms is not None:
                best[k].append(ms)
            dig[k].add(d)
    ma, mb = min(best["a"] or [float("nan")]), min(best["b"] or [float("nan")])
    tot["a"].append(ma), tot["b"].append(mb)
    same = "same" if dig["a"] == dig["b"] and len(dig["a"]) == 1 else f"DIFFER {sorted(dig['a'])} {sorted(dig['b'])}"
    print(f"Q{q:<3} A {ma:9.1f}  B {mb:9.1f}  B/A {mb / ma:5.2f}  {same}", flush=True)
import math
g = lambda xs: math.exp(sum(map(math.log, xs)) / len(xs))
print(f"geomean A {g(tot['a']):.1f}  B {g(tot['b']):.1f}  B/A {g(tot['b']) / g(tot['a']):.2f}")
