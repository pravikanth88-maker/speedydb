"""Decimal arithmetic and totals with few groups, not TPC-H: 40M payments with NULLs, refunds
(negative amounts), three scales, texts, a store of 400, and a small table to join.

Arms take turns: the build before (BIN), the new one (BIN_NEW), also as `off` (SPEEDYDB_FEW_GROUPS=off), and
DuckDB. SpeedyDB's answers must be the same to the last digit, and DuckDB's to 6 digits (its averages
are doubles). Run it alone.

    BIN=.. BIN_NEW=.. python3 scripts/v2/decimal_sums.py [rounds=5] [out.json] [part of a query's name]
"""

import json
import os
import statistics as st
import subprocess
import sys
import time
from decimal import Decimal

import duckdb

ROUNDS = int(sys.argv[1]) if len(sys.argv) > 1 else 5
OUT = sys.argv[2] if len(sys.argv) > 2 and sys.argv[2] != "-" else None
PICK = sys.argv[3] if len(sys.argv) > 3 else ""
ARMS = os.environ.get("ARMS", "before,new,duckdb").split(",")
D = "/work/decimal_sums"
MAKE = f"""
COPY (SELECT i::BIGINT AS id, TIMESTAMP '2024-01-01' + INTERVAL 1 SECOND * (i * 2) AS at, (DATE '2024-01-01' + (i * 2 // 86400)::INTEGER) AS day,
    (hash(i) % 400)::INTEGER AS store, (hash(i, 9) % 200000)::INTEGER AS customer,
    ['card', 'cash', 'transfer', 'voucher', 'wallet'][(1 + hash(i, 1) % 5)::BIGINT] AS method,
    CASE WHEN hash(i, 2) % 20 = 0 THEN NULL ELSE ['EUR', 'USD', 'INR'][(1 + hash(i, 3) % 3)::BIGINT] END AS currency,
    ((hash(i, 4) % 500000)::BIGINT / 100 * (CASE WHEN hash(i, 5) % 25 = 0 THEN -1 ELSE 1 END))::DECIMAL(12,2) AS amount,
    (CASE WHEN hash(i, 6) % 10 < 3 THEN NULL ELSE (hash(i, 6) % 900) / 10000 END)::DECIMAL(6,4) AS fee,
    ((hash(i, 7) % 300000)::BIGINT / 100000 + 0.5)::DECIMAL(18,6) AS rate, (1 + hash(i, 8) % 9)::INTEGER AS items
  FROM range(40000000) t(i) ORDER BY id) TO '{D}/payments.parquet'
"""
STORES = f"COPY (SELECT i::INTEGER AS s_id, 'region' || (i % 12) AS region, (i % 7 / 100)::DECIMAL(4,2) AS bonus FROM range(400) t(i)) TO '{D}/stores.parquet'"

# "A ..": taken by the few-groups path; "B ..": products it does not take; "= ..": neither, must not get slower
Q = {
    "A net": "SELECT SUM(amount * (1 - fee)) FROM payments",
    "A net by method": "SELECT method, SUM(amount * (1 - fee)), COUNT(*) FROM payments GROUP BY method",
    "A method, currency": "SELECT method, currency, COUNT(*), SUM(amount), AVG(fee), SUM(amount * rate) FROM payments GROUP BY method, currency",
    "A by store": "SELECT store, SUM(amount), AVG(amount), SUM(items) FROM payments GROUP BY store",
    "A by day": "SELECT day, SUM(amount * rate), COUNT(*) FROM payments GROUP BY day",
    "A refunds by store": "SELECT store, COUNT(*), SUM(amount) FROM payments WHERE amount < 0 GROUP BY store",
    "A one week": "SELECT method, SUM(amount * (1 - fee)) FROM payments WHERE day BETWEEN DATE '2024-08-01' AND DATE '2024-08-07' GROUP BY method",
    "A counts": "SELECT method, items, COUNT(*) FROM payments GROUP BY method, items",
    "A integer sums": "SELECT items, SUM(store * items), MIN(customer), MAX(customer) FROM payments GROUP BY items",
    "B by month": "SELECT date_trunc('month', day) AS m, SUM(amount * (1 - fee)) FROM payments GROUP BY m",
    "B by customer": "SELECT customer, SUM(amount * (1 - fee)) AS s FROM payments GROUP BY customer ORDER BY s DESC, customer LIMIT 10",
    "B joined": "SELECT region, SUM(amount * (1 - bonus) * rate) FROM payments JOIN stores ON store = s_id GROUP BY region",
    "B largest": "SELECT id, amount * rate * (1 - fee) AS x FROM payments WHERE items = 9 ORDER BY x DESC NULLS LAST, id LIMIT 10",
    "= sum": "SELECT SUM(amount), AVG(rate) FROM payments",
    "= by customer": "SELECT customer, COUNT(*) AS n FROM payments GROUP BY customer ORDER BY n DESC, customer LIMIT 10",
    "= division": "SELECT method, SUM(amount / items) FROM payments GROUP BY method",
}


def norm(rows, digits):
    def one(c):
        if isinstance(c, (int, float, Decimal)):
            return float(f"{float(c):.{digits}g}") if digits else str(c)
        return None if c is None else str(c)[:10]
    return sorted(([one(c) for c in r] for r in rows), key=repr)


os.makedirs(D, exist_ok=True)
for t, sql in (("payments", MAKE), ("stores", STORES)):
    if not os.path.exists(f"{D}/{t}.done"):
        duckdb.sql(sql)
        subprocess.run([os.environ["BIN_NEW"], "import", f"{D}/{t}.parquet", f"{D}/{t}"], check=True, capture_output=True)
        with duckdb.connect(f"{D}/t.duckdb") as c:
            c.execute(f"CREATE OR REPLACE TABLE {t} AS FROM '{D}/{t}.parquet'")
        open(f"{D}/{t}.done", "w").close()
con = duckdb.connect(f"{D}/t.duckdb", read_only=True, config={"memory_limit": "5GB"})
SET = {"before": "on", "new": "on", "off": "off"}
P = {a: subprocess.Popen([os.environ["BIN" if a == "before" else "BIN_NEW"], "sql-batch", "-", "--table", f"payments={D}/payments", "--table", f"stores={D}/stores"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env={**os.environ, "SPEEDYDB_SETTINGS": "off", "SPEEDYDB_FEW_GROUPS": SET[a]}) for a in ARMS if a != "duckdb"}


def ask(a, q):
    if a == "duckdb":
        at = time.perf_counter()
        rows = con.execute(q).fetchall()
        return (time.perf_counter() - at) * 1000, rows
    P[a].stdin.write(q + "\n")
    P[a].stdin.flush()
    while not (line := P[a].stdout.readline()).startswith("{"):
        assert line, (a, q)
    r = json.loads(line, parse_float=Decimal)
    assert "error" not in r, (a, q, r)
    return float(r["ms"]), r["rows"]


res, wrong = {}, []
print(f"{'ms, median of repeats':24}" + "".join(f"{a:>10}" for a in ARMS), flush=True)
for name, q in Q.items():
    if PICK not in name:
        continue
    ms, ans = {a: [] for a in ARMS}, {}
    for r in range(ROUNDS + 1):
        for a in ARMS[r % len(ARMS):] + ARMS[:r % len(ARMS)]:
            t, rows = ask(a, q)
            ms[a].append(t)
            ans[a] = rows
    if any(norm(ans[a], d) != norm(ans[ARMS[0]], d) for a in ARMS for d in [6 if a == "duckdb" else 0]):
        wrong.append(name)
        print("  DIFFERENT ANSWERS", name, {a: v[:2] for a, v in ans.items()})
    res[name] = ms
    print(f"{name:24}" + "".join(f"{st.median(ms[a][1:]):10.1f}" for a in ARMS), flush=True)
for k in "AB=":
    qs = [ms for n, ms in res.items() if n[0] == k]
    if qs:
        g = {a: st.geometric_mean(st.median(ms[a][1:]) for ms in qs) for a in ARMS}
        f = {a: st.geometric_mean(ms[a][0] for ms in qs) for a in ARMS}
        print(k, "repeats", {a: round(v, 1) for a, v in g.items()}, "first runs", {a: round(v, 1) for a, v in f.items()}, "before/arm", {a: round(g[ARMS[0]] / v, 2) for a, v in g.items()})
print("different answers:", wrong or "none")
if OUT:
    json.dump({"ms": res, "different": wrong}, open(OUT, "w"), indent=1)
sys.exit(bool(wrong))
