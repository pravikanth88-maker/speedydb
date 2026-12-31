"""Decimals in SPB against Vortex and DuckDB: order lines with prices, discounts and taxes.

One Parquet file (made once, in /work/decimals) is imported as SPB and as Vortex parts and loaded
into DuckDB. Every query runs in each, engines taking turns; the first run and the median of the
repeats are shown, and file sizes. Answers must agree. Run it alone.

    SPEEDYDB_BIN=... python3 scripts/v2/decimals.py [million rows] [rounds] [out.json]
"""

import json
import os
import statistics
import subprocess
import sys
import time
from decimal import Decimal

import duckdb

BIN = os.environ["SPEEDYDB_BIN"]
M = int(sys.argv[1]) if len(sys.argv) > 1 else 30
ROUNDS = int(sys.argv[2]) if len(sys.argv) > 2 else 7
OUT = sys.argv[3] if len(sys.argv) > 3 else None
D = f"/work/decimals/{M}m"

# prices follow the product (list price, some marked down); amount and tax are computed, rounded
MAKE = f"""
COPY (
  SELECT *, (qty * price * (1 - discount))::DECIMAL(18,2) AS amount, (qty * price * (1 - discount) * 0.19)::DECIMAL(38,6) AS tax
  FROM (
    SELECT i::BIGINT AS id, DATE '2022-01-01' + (i * 1000 // {M * 1_000_000})::INTEGER AS day, (hash(i) % 20000)::INTEGER AS product,
      (1 + hash(i, 1) % 50)::INTEGER AS qty,
      ((99 + hash((hash(i) % 20000)) % 200000) / 100 * (CASE WHEN hash(i, 2) % 10 = 0 THEN 0.8 ELSE 1 END))::DECIMAL(18,2) AS price,
      ((hash(i, 3) % 11) / 100)::DECIMAL(4,2) AS discount
    FROM range({M * 1_000_000}) t(i))
  ORDER BY id
) TO '{D}/lines.parquet'
"""

QUERIES = {
    "sum": "SELECT SUM(price), SUM(amount), AVG(amount), COUNT(*) FROM t",
    "min max": "SELECT MIN(price), MAX(price), MIN(discount), MAX(amount) FROM t",
    "sum, 38 digits": "SELECT SUM(tax), MAX(tax) FROM t",
    "filter": "SELECT COUNT(*), SUM(qty) FROM t WHERE price BETWEEN 19.99 AND 24.99",
    "one price": "SELECT COUNT(*), SUM(qty) FROM t WHERE price = 19.99",
    "TPC-H Q6": "SELECT SUM(price * discount) FROM t WHERE day >= DATE '2023-01-01' AND day < DATE '2024-01-01' AND discount BETWEEN 0.05 AND 0.07 AND qty < 24",
    "TPC-H Q1": "SELECT discount, SUM(qty), SUM(price), SUM(price * (1 - discount)), AVG(amount), COUNT(*) FROM t GROUP BY discount ORDER BY discount",
    "by month": "SELECT date_trunc('month', day) AS m, SUM(amount), SUM(tax) FROM t GROUP BY m ORDER BY m",
    "by product": "SELECT product, SUM(amount) AS s FROM t GROUP BY product ORDER BY s DESC, product LIMIT 10",
    "dearest": "SELECT id, amount FROM t ORDER BY amount DESC, id LIMIT 10",
    "filter, 38 digits": "SELECT COUNT(*) FROM t WHERE tax > 5000",
    "rows": "SELECT * FROM t WHERE amount = 1234.56 ORDER BY id LIMIT 100",
}


def size(p):
    return sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(p) for f in fs) if os.path.isdir(p) else os.path.getsize(p)


def norm(rows):
    # averages are doubles in DuckDB and decimals here; dates and timestamps differ in how they are written
    def one(c):
        if isinstance(c, (int, float, Decimal)):
            return round(float(c), 3)
        return None if c is None else str(c)[:10]
    return [[one(c) for c in r] for r in rows]


def main():
    os.makedirs(D, exist_ok=True)
    pq = f"{D}/lines.parquet"
    if not os.path.exists(pq):
        duckdb.sql("SET preserve_insertion_order = false")
        duckdb.sql(MAKE)
    took = {}
    for kind in ("spb", "vortex"):
        if not os.path.exists(f"{D}/{kind}"):
            at = time.time()
            subprocess.run([BIN, "import", pq, f"{D}/{kind}", "--format", kind], check=True, capture_output=True)
            took[kind] = time.time() - at
    if not os.path.exists(f"{D}/t.duckdb"):
        at = time.time()
        con = duckdb.connect(f"{D}/t.duckdb")
        con.execute(f"CREATE TABLE t AS FROM '{pq}'")
        con.close()
        took["duckdb"] = time.time() - at
    sizes = {k: size(f"{D}/{'t.duckdb' if k == 'duckdb' else k}") for k in ("spb", "vortex", "duckdb")}
    print("import s", {k: round(v, 1) for k, v in took.items()}, " MB", {k: round(v / 1e6) for k, v in sizes.items()}, f" SPB {sizes['spb'] / sizes['vortex']:.2f}x Vortex")

    con = duckdb.connect(f"{D}/t.duckdb", read_only=True)
    servers = {k: subprocess.Popen([BIN, "sql-batch", "-", "--table", f"t={D}/{k}"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True) for k in ("spb", "vortex")}

    def ask(k, q):
        if k == "duckdb":
            at = time.perf_counter()
            rows = con.execute(q).fetchall()
            return (time.perf_counter() - at) * 1000, rows
        p = servers[k]
        p.stdin.write(q + "\n")
        p.stdin.flush()
        while True:
            line = p.stdout.readline()
            if line.startswith("{"):
                r = json.loads(line, parse_float=Decimal)
                assert "error" not in r, (q, r)
                return float(r["ms"]), r["rows"]

    out, wrong = {}, 0
    print(f"{'ms: first run / repeats':24}{'SPB':>16}{'Vortex':>16}{'DuckDB':>16}   Vortex/SPB  DuckDB/SPB")
    for name, q in QUERIES.items():
        ms = {k: [] for k in ("spb", "vortex", "duckdb")}
        ans = {}
        for r in range(ROUNDS):
            for k in sorted(ms, key=lambda k: hash((r, k))):
                t, rows = ask(k, q)
                ms[k].append(t)
                ans[k] = norm(rows)
        if not ans["spb"] == ans["vortex"] == ans["duckdb"]:
            wrong += 1
            print("  DIFFERENT ANSWERS", name, {k: v[:2] for k, v in ans.items()})
        w = {k: statistics.median(v[1:]) for k, v in ms.items()}
        out[name] = {"first": {k: v[0] for k, v in ms.items()}, "repeats": w}
        print(f"{name:24}" + "".join(f"{ms[k][0]:8.1f}/{w[k]:7.1f}" for k in ms) + f"{w['vortex'] / w['spb']:12.2f}{w['duckdb'] / w['spb']:12.2f}")
    geo = {k: statistics.geometric_mean(o["repeats"][k] for o in out.values()) for k in ("spb", "vortex", "duckdb")}
    print("geometric mean", {k: round(v, 1) for k, v in geo.items()}, f" wrong answers: {wrong}")
    if OUT:
        json.dump({"rows": M * 1_000_000, "sizes": sizes, "import_s": took, "queries": out, "geomean": geo, "wrong": wrong}, open(OUT, "w"), indent=1)
    for p in servers.values():
        p.stdin.close()
        p.wait()
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
