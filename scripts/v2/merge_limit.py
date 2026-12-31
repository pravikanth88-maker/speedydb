"""Does SPEEDYDB_MERGE_WRITE_MB hold merges to their limit, and what does it cost? The wide-row
ingest of live_codes.py (4M ClickBench rows, 22 columns) without a limit, then with one; the
server's disk writes come from /proc/<pid>/io, every second.

    python3 scripts/v2/merge_limit.py [rows=4000000] [limits=0,20]     (BIN=<program>)
"""
import os
import subprocess
import sys
import time

ROWS = sys.argv[1] if len(sys.argv) > 1 else "4000000"
BIN = os.environ.get("BIN", "/target/live/release/speedydb")


def written():
    """MB written by the running server; None: no server."""
    for p in filter(str.isdigit, os.listdir("/proc")):
        try:
            if os.readlink(f"/proc/{p}/exe") == BIN:
                return int(next(l for l in open(f"/proc/{p}/io") if l.startswith("write_bytes")).split()[1]) / 1e6
        except OSError:
            pass


for limit in (sys.argv[2] if len(sys.argv) > 2 else "0,20").split(","):
    env = {**os.environ, "INGEST_ONLY": "1", "ARMS": "one", "NEW": BIN, "SPEEDYDB_MERGE_WRITE_MB": limit}
    print(f"== limit {limit} MB/s", flush=True)
    p = subprocess.Popen([sys.executable, "/src/scripts/v2/live_codes.py", ROWS, "1", "1"], env=env)
    per, last = [], None
    while p.poll() is None:
        time.sleep(1)
        now = written()
        if now is not None and last is not None and now >= last:
            per.append(now - last)
        last = now
    per.sort(reverse=True)
    print(f"disk writes: {sum(per):.0f} MB in {len(per)} s, busiest seconds {[round(x) for x in per[:5]]} MB, median of the 30 busiest {sorted(per[:30])[len(per[:30]) // 2]:.0f} MB, exit {p.returncode}", flush=True)
