#!/usr/bin/env python3
"""Three-way ClickBench benchmark on Windows:
    win_spb     native Windows speedydb.exe reading Windows NTFS hits_spb
    docker_spb  Linux speedydb inside Docker reading /work/hits_spb (volume)
    ch_docker   ClickHouse 25.8 inside Docker (sdb-clickhouse)

Runs all 43 ClickBench queries in taking-turns order (rotated by query index),
reporting:
  - warm repeats (median of REPEATS runs after a warmup run in one session)
  - first runs (1st execution in a fresh process / with CH caches dropped)
  - geometric mean, win counts, misses, and row-count/answer checks.

Note: OS page cache cannot be dropped portably from user mode on Windows NTFS,
so first-run timings reflect fresh-process / engine-cache-cold timings while
setup differences (NTFS vs WSL2 volume) are reported plainly.

Usage (Windows host):
    CH_URL=http://127.0.0.1:<port> python scripts/v2/win_docker_ch.py ^
        --win-bin target\\release\\speedydb.exe ^
        --win-spb <folder>\\hits_spb ^
        --out bench_results/v2/desktop-5700x/win_docker_ch.json
"""

from __future__ import annotations

import argparse
import json
import math
import os
import statistics as st
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

QD = Path(__file__).resolve().parents[2] / "bench" / "queries" / "clickbench"


def load_queries(filename: str) -> list[str]:
    return [l.strip().rstrip(";") for l in (QD / filename).read_text(encoding="utf-8").splitlines() if l.strip()]


class BatchProc:
    def __init__(self, cmd: list[str]):
        self.cmd = cmd
        self.proc: subprocess.Popen | None = None

    def start(self):
        self.stop()
        self.proc = subprocess.Popen(
            self.cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        self.proc.stdin.write("SELECT 1\n")
        self.proc.stdin.flush()
        self.proc.stdout.readline()

    def run(self, sql: str) -> dict:
        if self.proc is None or self.proc.poll() is not None:
            self.start()
        self.proc.stdin.write(sql + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            return {"ms": None, "error": "process exited"}
        return json.loads(line)

    def stop(self):
        if self.proc is not None:
            try:
                self.proc.stdin.close()
                self.proc.wait(timeout=10)
            except Exception:
                self.proc.kill()
            self.proc = None


class ClickHouseClient:
    def __init__(self, url: str, user: str = "default", password: str = ""):
        self.url = url.rstrip("/")
        self.user = user
        self.password = password

    def query(self, sql: str, fmt: str = "JSONCompact", settings: dict | None = None, timeout: int = 300) -> dict:
        params = dict(settings or {})
        body = f"{sql} FORMAT {fmt}" if fmt else sql
        full = f"{self.url}/?{urllib.parse.urlencode(params)}" if params else f"{self.url}/"
        headers = {"X-ClickHouse-User": self.user}
        if self.password:
            headers["X-ClickHouse-Key"] = self.password
        req = urllib.request.Request(full, data=body.encode("utf-8"), headers=headers, method="POST")
        t0 = time.perf_counter()
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8")
        wall_ms = (time.perf_counter() - t0) * 1e3
        if not fmt:
            return {"wall_ms": wall_ms, "raw": raw}
        obj = json.loads(raw)
        return {
            "ms": obj["statistics"]["elapsed"] * 1e3,
            "wall_ms": wall_ms,
            "rows": obj.get("rows", 0),
            "data": obj.get("data", []),
        }

    def drop_caches(self):
        for c in ("MARK CACHE", "UNCOMPRESSED CACHE", "QUERY CONDITION CACHE"):
            try:
                self.query(f"SYSTEM DROP {c}", fmt="")
            except Exception:
                pass


def geomean(vals: list[float]) -> float:
    pos = [max(v, 0.05) for v in vals if v is not None]
    return math.exp(sum(math.log(v) for v in pos) / len(pos)) if pos else float("nan")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--win-bin", required=True)
    ap.add_argument("--win-spb", required=True)
    ap.add_argument("--docker-image", default="speedydb-test:vortex")
    ap.add_argument("--docker-bin", default="/target/live/release/speedydb")
    ap.add_argument("--docker-spb", default="/work/hits_spb")
    ap.add_argument("--ch-url", default=os.environ.get("CH_URL", ""))
    ap.add_argument("--ch-user", default=os.environ.get("CH_USER", "default"))
    ap.add_argument("--ch-password", default=os.environ.get("CH_PASSWORD", ""))
    ap.add_argument("--repeats", type=int, default=5)
    ap.add_argument("--queries", default=",".join(str(i) for i in range(1, 44)))
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    q_df = load_queries("datafusion.sql")
    q_ch = load_queries("clickhouse.sql")
    qs = [int(x) for x in args.queries.split(",") if x.strip()]

    engines = ["win_spb", "docker_spb"]
    ch = None
    if args.ch_url:
        ch = ClickHouseClient(args.ch_url, args.ch_user, args.ch_password)
        engines.append("ch_docker")

    win_cmd = [args.win_bin, "sql-batch", "-", "--table", f"hits={args.win_spb}", "--repeat", "1"]
    docker_worker = "speedydb-opt2-bench"
    subprocess.run(["docker", "rm", "-f", docker_worker], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(
        ["docker", "run", "-d", "--name", docker_worker,
         "-v", "speedydb-target:/target", "-v", "speedydb-bench:/work",
         args.docker_image, "sleep", "infinity"],
        check=True, stdout=subprocess.DEVNULL,
    )
    docker_cmd = ["docker", "exec", "-i", docker_worker, args.docker_bin, "sql-batch", "-", "--table", f"hits={args.docker_spb}", "--repeat", "1"]

    res = {
        "meta": {
            "win_bin": args.win_bin,
            "win_spb": args.win_spb,
            "docker_bin": args.docker_bin,
            "docker_spb": args.docker_spb,
            "ch_url": args.ch_url,
            "repeats": args.repeats,
            "engines": engines,
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        },
        "first": {e: {} for e in engines},
        "warm": {e: {} for e in engines},
        "row_counts": {e: {} for e in engines},
        "errors": {e: {} for e in engines},
    }

    try:
        # Phase 1: first runs (fresh process for SpeedyDB; CH caches dropped)
        print("== Phase 1: first runs (fresh process / CH caches dropped, OS cache warm)", flush=True)
        for q in qs:
            order = engines[q % len(engines):] + engines[:q % len(engines)]
            for e in order:
                if e == "win_spb":
                    p = BatchProc(win_cmd)
                    p.start()
                    r = p.run(q_df[q - 1])
                    p.stop()
                    res["first"][e][q] = r.get("ms")
                    res["row_counts"][e][q] = len(r.get("rows", [])) if "rows" in r else None
                    if r.get("error"):
                        res["errors"][e][q] = r["error"][:200]
                elif e == "docker_spb":
                    p = BatchProc(docker_cmd)
                    p.start()
                    r = p.run(q_df[q - 1])
                    p.stop()
                    res["first"][e][q] = r.get("ms")
                    res["row_counts"][e][q] = len(r.get("rows", [])) if "rows" in r else None
                    if r.get("error"):
                        res["errors"][e][q] = r["error"][:200]
                elif e == "ch_docker":
                    ch.drop_caches()
                    try:
                        r = ch.query(q_ch[q - 1], settings={"use_query_condition_cache": "0"})
                        res["first"][e][q] = r["ms"]
                        res["row_counts"][e][q] = r["rows"]
                    except Exception as ex:
                        res["first"][e][q] = None
                        res["errors"][e][q] = str(ex)[:200]
            print(
                f"first Q{q:<2}  " + "  ".join(
                    f"{e}={res['first'][e][q]:7.1f}ms" if res["first"][e][q] is not None else f"{e}=ERR"
                    for e in engines
                ),
                flush=True,
            )

        # Phase 2: warm repeats (persistent session per engine, taking turns)
        print(f"\n== Phase 2: warm repeats (median of {args.repeats}, taking turns)", flush=True)
        bp = {"win_spb": BatchProc(win_cmd), "docker_spb": BatchProc(docker_cmd)}
        bp["win_spb"].start()
        bp["docker_spb"].start()
        try:
            for q in qs:
                for e in engines:
                    res["warm"][e][q] = []
                # 1 warmup + REPEATS timed, taking turns
                for rep in range(args.repeats + 1):
                    order = engines[(q + rep) % len(engines):] + engines[:(q + rep) % len(engines)]
                    for e in order:
                        if e in bp:
                            r = bp[e].run(q_df[q - 1])
                            ms = r.get("ms")
                        else:
                            try:
                                r = ch.query(q_ch[q - 1])
                                ms = r["ms"]
                            except Exception:
                                ms = None
                        if rep > 0:
                            res["warm"][e][q].append(ms)
                print(
                    f"warm  Q{q:<2}  " + "  ".join(
                        f"{e}={st.median([x for x in res['warm'][e][q] if x is not None]):7.1f}ms"
                        if any(x is not None for x in res["warm"][e][q]) else f"{e}=ERR"
                        for e in engines
                    ),
                    flush=True,
                )
        finally:
            bp["win_spb"].stop()
            bp["docker_spb"].stop()

        # Summary
        ok_w = [q for q in qs if all(any(x is not None for x in res["warm"][e][q]) for e in engines)]
        med = lambda e, q: st.median([x for x in res["warm"][e][q] if x is not None])
        print(f"\n== Summary ({len(ok_w)}/{len(qs)} queries ran on all arms) ==")
        for e in engines:
            g_first = geomean([res["first"][e][q] for q in ok_w if res["first"][e][q] is not None])
            g_warm = geomean([med(e, q) for q in ok_w])
            wins_w = sum(1 for q in ok_w if min(engines, key=lambda x: med(x, q)) == e)
            wins_f = sum(1 for q in ok_w if res["first"][e][q] is not None and min(
                [x for x in engines if res["first"][x][q] is not None],
                key=lambda x: res["first"][x][q],
            ) == e)
            print(f"{e:12s} first_geomean={g_first:7.1f} ms (fastest {wins_f:2d})   warm_geomean={g_warm:7.1f} ms (fastest {wins_w:2d})   errors={len(res['errors'][e])}")

        mismatches = []
        for q in qs:
            rcs = {e: res["row_counts"][e].get(q) for e in engines}
            if len({v for v in rcs.values() if v is not None}) > 1:
                mismatches.append((q, rcs))
        print(f"Row-count mismatches: {len(mismatches)}", mismatches[:10])
        res["summary"] = {
            "ok_queries": len(ok_w),
            "first_geomean_ms": {e: round(geomean([res["first"][e][q] for q in ok_w if res["first"][e][q] is not None]), 2) for e in engines},
            "warm_geomean_ms": {e: round(geomean([med(e, q) for q in ok_w]), 2) for e in engines},
            "row_count_mismatches": mismatches,
        }
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        print(f"Saved: {out_path}")
    finally:
        subprocess.run(["docker", "rm", "-f", docker_worker], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
