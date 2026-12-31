import sys, time, json, tempfile, shutil
from pathlib import Path
import multiprocessing as mp
sys.path.insert(0, "/src/bench")
import gtable_ingest_compare as g
work = Path(tempfile.mkdtemp(dir="/work"))
sp = g.Speedy(sys.argv[1], work, wipe=True)
rows = 50_000_000
pool = mp.get_context("fork").Pool(16)
start = time.time() + 0.5
pool.map(g.ingest_worker, [(sp.target, 10000, c, 16, start + 3600, rows // 10000 // 16, start) for c in range(16)])
for _ in range(60):
    info = json.loads(g.http(sp.url + "/t/trades/info", None, sp.target.headers()))
    if info["tail_rows"] == 0:
        break
    time.sleep(1)
d = work / "data" / "trades"
by = {}
for p in d.rglob("*"):
    if p.is_file():
        k = p.suffix or p.name
        by[k] = by.get(k, 0) + p.stat().st_size
n = info["rows"]
print(f"{n:,} rows:", {k: f"{v / 2**20:.0f} MB ({v / n:.1f} B/row)" for k, v in sorted(by.items())})
sp.stop(); pool.terminate(); print("KEEP", work) if len(sys.argv) > 2 else shutil.rmtree(work)
