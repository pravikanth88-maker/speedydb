"""Features on trial, each on general queries of its kind: switch off against on, same program,
taking turns. The queries are ordinary ones for the feature, some chosen because they may lose.

    python3 scripts/v2/trials.py like [rounds=7] [out.json]     (BIN=<program>)
"""

import json
import os
import statistics as st
import subprocess
import sys

BIN = os.environ.get("BIN", "/target/live/release/speedydb")
what = sys.argv[1]
ROUNDS = int(sys.argv[2]) if len(sys.argv) > 2 else 7
SETS = {
    "like": ("SPEEDYDB_LIKE_CODES", "hits=/work/hits_spb", [
        ("start", "SELECT COUNT(*) FROM hits WHERE \"URL\" LIKE 'http://irr%'"),
        ("start, common", "SELECT COUNT(*) FROM hits WHERE \"URL\" LIKE 'http%'"),
        ("end", "SELECT COUNT(*) FROM hits WHERE \"URL\" LIKE '%.html'"),
        ("start and end", "SELECT COUNT(*), MIN(\"EventTime\") FROM hits WHERE \"Referer\" LIKE 'http://%.jpg'"),
        ("two texts", "SELECT COUNT(*) FROM hits WHERE \"URL\" LIKE '%google%search%'"),
        ("two texts, common", "SELECT COUNT(*) FROM hits WHERE \"Referer\" LIKE '%yandex%text%'"),
        ("not like", "SELECT COUNT(*) FROM hits WHERE \"Title\" NOT LIKE '%.%.%'"),
        ("equal", "SELECT COUNT(*), MAX(\"EventTime\") FROM hits WHERE \"URL\" = 'http://irr.ru/index.php?showalbum/login-leniya7777294,938303130'"),
        ("not equal", "SELECT COUNT(*) FROM hits WHERE \"SearchPhrase\" <> 'google'"),
        ("with groups", "SELECT \"RegionID\", COUNT(*) c FROM hits WHERE \"URL\" LIKE 'http://%auto%' GROUP BY 1 ORDER BY c DESC, 1 LIMIT 10"),
    ]),
}
switch, table, queries = SETS[what]
P = {a: subprocess.Popen([BIN, "sql-batch", "-", "--table", table], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env={**os.environ, "SPEEDYDB_SETTINGS": "off", switch: a}) for a in ("off", "on")}


def ask(a, q):
    P[a].stdin.write(q + "\n")
    P[a].stdin.flush()
    while True:
        line = P[a].stdout.readline()
        assert line, (a, q, "ended")
        if line.startswith("{"):
            r = json.loads(line)
            assert "error" not in r, (a, q, r)
            return r["ms"], r["rows"]


for a in P:
    ask(a, "SELECT 1")
out, wrong = {}, []
for name, q in queries:
    ms, ans = {"off": [], "on": []}, {}
    for r in range(ROUNDS + 1):
        for a in (["off", "on"] if r % 2 else ["on", "off"]):
            t, rows = ask(a, q)
            ms[a].append(t)
            ans[a] = rows
    if ans["off"] != ans["on"]:
        wrong.append(name)
    out[name] = ms
    m = {a: st.median(v[1:]) for a, v in ms.items()}
    print(f"{name:<22} off {m['off']:8.1f}  on {m['on']:8.1f}  {m['off'] / m['on']:5.2f}x   first {ms['off'][0]:7.0f} {ms['on'][0]:7.0f}", flush=True)
print("geomean %.2fx" % st.geometric_mean(st.median(m["off"][1:]) / st.median(m["on"][1:]) for m in out.values()), "| answers differ:", wrong or "none")
if len(sys.argv) > 3:
    json.dump(out, open(sys.argv[3], "w"))
