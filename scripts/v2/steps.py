"""One benchmark, tracked per step: the 43 ClickBench queries on SPB, one arm per step.

Each arm is a build (and switches) kept open as its own process; for every query the arms take
turns, in an order that rotates. Per query: the first run and the median of the repeats, each
step against the step before it and against the first arm. Answers must match. Run it alone.

    python3 scripts/v2/steps.py [rounds=7] [out.json] [queries, e.g. 24,25]
"""

import json
import os
import statistics as st
import subprocess
import sys

ARMS = {
    "before": ("/target/before_types/speedydb", {}),
    "decimals": ("/target/step1_decimals/speedydb", {}),
    "types": ("/target/step5_topk/speedydb", {"SPEEDYDB_TOPK_ROW_IDS": "off"}),
    "topk": ("/target/step5_topk/speedydb", {}),
    "fixes": ("/target/step6_fixes/speedydb", {}),
    "trial_off": ("/target/step9_trials/speedydb", {"SPEEDYDB_TRIAL": "off"}),
    "trial_on": ("/target/step9_trials/speedydb", {"SPEEDYDB_TRIAL": "on"}),
    "fixes2": ("/target/step6_fixes/speedydb", {}),
    "final": ("/target/step10_final/speedydb", {}),
    "fatlto": ("/target/step11_fatlto/speedydb", {}),
    "avx2": ("/target/step11_avx2/speedydb", {}),
    "pgo": ("/target/step12_pgo/speedydb", {}),
    "joins2": ("/target/step13_joins2/speedydb", {}),
    "groups": ("/target/step14_decimals/speedydb", {}),
    "groups_off": ("/target/step14_decimals/speedydb", {"SPEEDYDB_FEW_GROUPS": "off"}),
    "final_off": ("/target/step10_final/speedydb", {"SPEEDYDB_JOIN_FILTER": "off", "SPEEDYDB_LIKE_CODES": "off"}),
}
if os.environ.get("ONLY"):  # e.g. ONLY=before,fixes
    ARMS = {a: ARMS[a] for a in os.environ["ONLY"].split(",")}
ROUNDS = int(sys.argv[1]) if len(sys.argv) > 1 else 7
OUT = sys.argv[2] if len(sys.argv) > 2 else None
Q = open("/src/bench/queries/clickbench/datafusion.sql").read().splitlines()
QS = [int(x) for x in sys.argv[3].split(",")] if len(sys.argv) > 3 else list(range(1, len(Q) + 1))

P = {a: subprocess.Popen([b, "sql-batch", "-", "--table", "hits=/work/hits_spb"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                         text=True, env={**os.environ, "SPEEDYDB_SETTINGS": "off", **e}) for a, (b, e) in ARMS.items()}


def ask(a, q):
    P[a].stdin.write(q + "\n")
    P[a].stdin.flush()
    while True:
        line = P[a].stdout.readline()
        assert line, f"{a} ended on {q}"
        if line.startswith("{"):
            r = json.loads(line)
            assert "error" not in r, (a, q, r)
            return r["ms"], sorted(json.dumps(x) for x in r["rows"])


names = list(ARMS)
out, differ = {}, []
for a in names:
    ask(a, "SELECT 1")
print("ms, median of repeats   " + "".join(f"{a:>10}" for a in names) + "   each step / the one before")
for q in QS:
    ms, ans = {a: [] for a in names}, {}
    for r in range(ROUNDS + 1):
        k = (r + q) % len(names)
        for a in names[k:] + names[:k]:
            t, rows = ask(a, Q[q - 1])
            ms[a].append(t)
            ans.setdefault(a, rows)
    m = {a: st.median(ms[a][1:]) for a in names}
    out[q] = ms
    if any(ans[a] != ans[names[0]] for a in names):
        differ.append(q)
    print(f"Q{q:<3} first {ms[names[0]][0]:7.0f} {ms[names[-1]][0]:6.0f} " + "".join(f"{m[a]:10.1f}" for a in names) + "   " + " ".join(f"{m[b] / m[a]:.2f}" for a, b in zip(names, names[1:])), flush=True)
g = lambda a, pick: st.geometric_mean(pick(out[q][a]) for q in QS)
rep = lambda v: st.median(v[1:])
print("geomean repeats", {a: round(g(a, rep), 1) for a in names}, " last/before %.3f" % (g(names[-1], rep) / g(names[0], rep)))
print("answers differ from before (ties are allowed to):", differ or "none")
print(">5% slower than before:", [q for q in QS if rep(out[q][names[-1]]) > 1.05 * rep(out[q][names[0]])] or "none")
if OUT:
    json.dump({"rounds": ROUNDS, "ms": out, "differ": differ}, open(OUT, "w"))
for p in P.values():
    p.stdin.close()
    p.wait()
