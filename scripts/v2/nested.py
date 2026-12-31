"""Lists and structs in SPB against Vortex and DuckDB: posts with tags, authors, readings.
(No UUIDs: Vortex cannot store them.)

As decimals.py: one Parquet file (made once, in /work/nested), imported as SPB and Vortex parts and
loaded into DuckDB; engines take turns; first run / median of the repeats, and sizes, per column
too. Answers must agree. Run it alone.

    SPEEDYDB_BIN=... python3 scripts/v2/nested.py [million rows] [rounds] [out.json]
"""

import json
import os
import re
import statistics
import subprocess
import sys
import time
from decimal import Decimal

import duckdb

BIN = os.environ["SPEEDYDB_BIN"]
M = int(sys.argv[1]) if len(sys.argv) > 1 else 5
ROUNDS = int(sys.argv[2]) if len(sys.argv) > 2 else 7
OUT = sys.argv[3] if len(sys.argv) > 3 else None
D = f"/work/nested/{M}m"

# tags are skewed as real ones are (few common, many rare)
MAKE = f"""
COPY (
  SELECT i::BIGINT AS id, TIMESTAMP '2024-01-01' + to_seconds(i * 6) AS at,
    CASE WHEN hash(i) % 20 = 0 THEN NULL ELSE list_transform(range((hash(i, 1) % 6)::BIGINT), lambda k: 'tag-' || (pow(5000, (hash(i, k, 7) % 100000) / 100000.0))::INTEGER) END AS tags,
    list_transform(range(8), lambda k: round(20 + 5 * sin((i + k) / 1000.0) + (hash(i, k) % 100) / 50.0, 2)) AS readings,
    {{'name': 'user' || (hash(i, 2) % 200000), 'country': ['US','IN','DE','BR','JP','FR','GB'][1 + (hash(i, 3) % 7)::INTEGER], 'age': (18 + hash(i, 4) % 60)::INTEGER}} AS author
  FROM range({M * 1_000_000}) t(i) ORDER BY id
) TO '{D}/lines.parquet'
"""

QUERIES = {
    "lists by length": "SELECT array_length(tags, 1) AS n, COUNT(*) FROM t GROUP BY 1 ORDER BY 1 NULLS FIRST",
    "has a tag": "SELECT COUNT(*) FROM t WHERE array_has(tags, 'tag-17')",
    "top tags": "SELECT u, COUNT(*) AS c FROM (SELECT unnest(tags) AS u FROM t) q GROUP BY u ORDER BY c DESC, u LIMIT 10",
    "sum of readings": "SELECT SUM(u), MAX(u) FROM (SELECT unnest(readings) AS u FROM t) q",
    "first reading": "SELECT AVG(readings[1]) FROM t WHERE id < 1000000",
    "struct field": "SELECT author['country'] AS c, COUNT(*), AVG(author['age']) FROM t GROUP BY 1 ORDER BY c",
    "struct filter": "SELECT COUNT(*) FROM t WHERE author['name'] = 'user4242'",
    "one row": "SELECT id, tags, author FROM t WHERE id = 3456789",
    "newest": "SELECT id, tags, readings, author FROM t WHERE author['country'] = 'JP' ORDER BY id DESC LIMIT 20",
}


def size(p):
    return sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(p) for f in fs) if os.path.isdir(p) else os.path.getsize(p)


KEYS = {"name", "country", "age", "None"}


def norm(rows):
    def one(c):
        if isinstance(c, (int, float, Decimal)):
            return round(float(c), 3)
        # lists and structs are written differently (JSON text here, Python objects from DuckDB): their words
        return None if c is None else [w for w in re.findall(r"[A-Za-z0-9.-]+", str(c)) if w not in KEYS]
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
