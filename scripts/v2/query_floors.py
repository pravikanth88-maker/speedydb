"""Lower bounds per ClickBench query on this machine, from the bytes each query must read (Phase 3, step 0).

hot floor  = compressed bytes of the columns a query names / memory read speed
cold floor = the same bytes / disk read speed
Both are floors for reading only: work on the rows (hashing, matching text) comes on top. Columns
are taken as the query names them; a text column counts at its full SPB size, though some queries
need only its codes or lengths (noted with *). Usage: query_floors.py <spb-info.txt> <compare.txt>
<cold.json> [read GB/s] [disk MB/s]
"""
import json, math, re, sys

info, compare, cold = sys.argv[1:4]
mem = float(sys.argv[4]) if len(sys.argv) > 4 else 29.0
disk = float(sys.argv[5]) if len(sys.argv) > 5 else 80.0
size, kind = {}, {}
for line in open(info):
    p = line.split()
    if len(p) >= 3 and re.match(r"^[\d.]+$", p[1]):
        size[p[0]] = float(p[1]); kind[p[0]] = p[2]
sql = [l.strip() for l in open("bench/queries/clickbench/datafusion.sql") if l.strip()]
hot = {}
for l in open(compare):
    p = l.split()
    if p and p[0].isdigit():
        hot[int(p[0])] = float(p[2])
first = {r["q"]: r["speedydb_first_ms"] for r in json.load(open(cold))["results"]}
# Umbra on c6a.4xlarge (8 Zen 3 cores), hot ms, ClickBench raw results 2026-12-12
umbra = [1,4,8,13,55,77,1,4,143,206,21,24,144,288,159,146,301,65,510,2,112,54,65,23,4,9,4,42,426,9,68,98,663,651,645,120,10,5,3,21,3,3,4]
g = lambda xs: math.exp(sum(math.log(max(x, 0.1)) for x in xs) / len(xs))
print(f"memory {mem} GB/s, disk {disk} MB/s; floors are for reading only")
print(f"{'q':>3} {'MB':>7} {'hot floor':>9} {'spb hot':>8} {'x':>6} {'umbra':>6} | {'cold floor':>10} {'spb cold':>9} {'x':>5}  columns")
rows = []
for i, q in enumerate(sql, 1):
    cols = sorted({c for c in re.findall(r'"([A-Za-z]+)"', q) if c in size})
    if "SELECT *" in q:
        cols = sorted(c for c in size if "#" not in c)
    mb = sum(size[c] for c in cols)
    text = any(kind[c] == "Utf8View" for c in cols)
    hf, cf = mb / mem, mb / disk * 1000
    rows.append((hf, hot[i], cf, first[i]))
    shown = ", ".join(cols) if len(cols) < 8 else f"{len(cols)} columns"
    print(f"{i:>3} {mb:>7.1f} {hf:>9.2f} {hot[i]:>8.1f} {hot[i]/max(hf,0.1):>6.0f} {umbra[i-1]:>6} | {cf:>10.0f} {first[i]:>9.0f} {first[i]/max(cf,1):>5.1f}  {shown}{' *' if text else ''}")
print(f"geometric means: hot floor {g([r[0] for r in rows]):.2f} ms, spb hot {g([r[1] for r in rows]):.1f} ms, umbra {g(umbra):.1f} ms; "
      f"cold floor {g([r[2] for r in rows]):.0f} ms, spb cold {g([r[3] for r in rows]):.0f} ms")
