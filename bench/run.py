#!/usr/bin/env python3
"""One entry point for builds, tests and benchmarks (run inside the test image: bench/run.sh).

Commands:
  build   [--rev REV]          optimized (LTO) binary, cached by source hash (or commit)
  test                         unit tests (fast profile), skipped if this source already passed
  smoke   [--rows N]           a short ingest (20M rows) to catch hangs and errors before a long run
  ingest  [--var NAME:ENV=V,ENV=V ...] [--runs K] [--rows N] [--rev REV]
                               500M-row ingest per variant, variants interleaved per run
  ab      --rev REV [--runs K] old (REV) and new (working tree) interleaved, same settings
  dash    [--fresh]            dashboard bench on the re-sorted hits table and the imported .spdb
                               (restored from snapshots in seconds; --fresh rebuilds them)
  crash   [--iters N --scale S] kill-and-recover test

Every command builds and tests first unless --skip-build / --skip-tests is given; a build or test
already done for the same source is skipped anyway. Each run writes /work/runs/<time>-<command>/:
run.log (every line timestamped to the millisecond), server logs, result JSON, summary.txt.
An ingest that stops acknowledging rows for SPEEDYDB_STALL_S (30) seconds is stopped, and the
server's thread stacks and table info are written next to its result (<name>.stall.txt).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

SRC = Path("/src")
WORK = Path("/work")
BINS = Path("/target/bins")
T0 = time.time()
LOG = None


def log(msg: str):
    now = time.time()
    line = f"[{time.strftime('%H:%M:%S', time.localtime(now))}.{int(now * 1000) % 1000:03d} +{now - T0:7.1f}s] {msg}"
    print(line, flush=True)
    if LOG:
        with open(LOG, "a") as f:
            f.write(line + "\n")


def sh(cmd, env=None, cwd=None, out: Path | None = None, keep=None) -> int:
    """Run `cmd`; every line goes to `out` (if given) and the lines matching `keep` to the log."""
    e = dict(os.environ, **(env or {}))
    p = subprocess.Popen(cmd, env=e, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
    f = open(out, "a") if out else None
    for line in p.stdout:
        if f:
            f.write(line)
        if keep is None or re.search(keep, line):
            log("  " + line.rstrip())
    p.wait()
    if f:
        f.close()
    return p.returncode


def source_key() -> str:
    """Hash of everything the binary is built from (working tree, uncommitted edits included)."""
    subprocess.run(["git", "config", "--global", "--add", "safe.directory", "/src"], capture_output=True)
    files = subprocess.run(["git", "ls-files", "-co", "--exclude-standard", "src", "Cargo.toml", "Cargo.lock", "build.rs"],
                           cwd=SRC, capture_output=True, text=True, check=True).stdout.split()
    h = hashlib.sha256()
    for f in sorted(files):
        p = SRC / f
        if p.is_file():
            h.update(f.encode() + b"\0" + p.read_bytes() + b"\0")
    return "src-" + h.hexdigest()[:12]


def build(rev: str | None, run: Path) -> Path:
    if rev:
        sha = subprocess.run(["git", "rev-parse", rev], cwd=SRC, capture_output=True, text=True, check=True).stdout.strip()
        key, tree, target = "rev-" + sha[:12], Path(f"/tmp/rev-{sha[:12]}"), "/target/old"
    else:
        key, tree, target = source_key(), SRC, "/target/live"
    binary = BINS / key / "speedydb"
    if binary.exists():
        log(f"build {key}: cached")
        return binary
    if rev:
        shutil.rmtree(tree, ignore_errors=True)
        tree.mkdir(parents=True)
        subprocess.run(f"git archive {sha} | tar -x -C {tree}", shell=True, cwd=SRC, check=True)
    log(f"build {key}: cargo build --release (LTO, ~7 min)")
    t = time.time()
    rc = sh(["cargo", "build", "--release"], env={"CARGO_TARGET_DIR": target}, cwd=tree, out=run / "build.log", keep=r"^error|warning: unused|Finished")
    if rc:
        sys.exit(f"build failed: see {run / 'build.log'}")
    binary.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(f"{target}/release/speedydb", binary)
    log(f"build {key}: done in {time.time() - t:.0f} s -> {binary}")
    return binary


def test(run: Path):
    key = source_key()
    mark = BINS / key / "tests-ok"
    if mark.exists():
        log(f"tests {key}: passed before")
        return
    log("tests: cargo test (fast profile)")
    env = {"CARGO_TARGET_DIR": "/target/fast", "CARGO_PROFILE_RELEASE_LTO": "false", "CARGO_PROFILE_RELEASE_CODEGEN_UNITS": "16",
           "CARGO_PROFILE_RELEASE_OPT_LEVEL": "2"}
    rc = sh(["cargo", "test", "--release"], env=env, cwd=SRC, out=run / "test.log", keep=r"^error|^test result|FAILED|panicked")
    if rc:
        sys.exit(f"tests failed: see {run / 'test.log'}")
    mark.parent.mkdir(parents=True, exist_ok=True)
    mark.touch()


def ingest_line(name: str, path: Path) -> str:
    d = json.loads(path.read_text())["runs"][0]
    q = d["query_during_ingest"]
    b = d.get("brush_during_ingest") or {}
    st = ""
    if b.get("stages_p50_ms"):
        st = "\n" + " " * 15 + "brush stages p50 " + " ".join(f"{k} {v:.1f}" for k, v in b["stages_p50_ms"].items()) + \
             " | p99 " + " ".join(f"{k} {v:.1f}" for k, v in b["stages_p99_ms"].items()) + " ms"
    return (f"{name:<14} rows/s {d['rows_per_s'] / 1e6:5.2f}M  insert p50/p99 {d['insert_p50_ms']:4.0f}/{d['insert_p99_ms']:4.0f} ms  "
            f"query p50/p99 {q['p50_ms']:4.0f}/{q['p99_ms']:4.0f} ms  brush p50/p99 {b.get('p50_ms', 0):4.0f}/{b.get('p99_ms', 0):4.0f} ms "
            f"(in server {b.get('server_p50_ms', 0):.1f}/{b.get('server_p99_ms', 0):.1f})  "
            f"rss {d['rss_mb_max']} MB  folds {d['folds']} merges {d['merges']} busy {d['busy_rejections']}  answers {d['answers']}" + st)


def fold_means(path: Path) -> str:
    cols = {"order": [], "copy": [], "vortex+dash": [], "total": []}

    def ms(x):
        x = x.strip(",")
        if x.endswith("ms"):
            return float(x[:-2])
        if x.endswith("µs"):
            return float(x[:-2]) / 1000
        return float(x[:-1]) * 1000

    if path.exists():
        for line in open(path, encoding="utf-8", errors="replace"):
            if line.startswith("fold"):
                for k, v in re.findall(r"(order|copy|vortex\+dash|total) (\S+)", line):
                    cols[k].append(ms(v))
    return "fold mean ms " + " ".join(f"{k} {sum(v) / max(1, len(v)):.0f}" for k, v in cols.items())


def one_ingest(run: Path, name: str, binary: Path, env: dict, rows: int, limit: int) -> str | None:
    out, slog = run / f"ingest-{name}.json", run / f"server-{name}.log"
    log(f"ingest {name}: {rows / 1e6:.0f}M rows, {binary.parent.name}, env {env or '-'}")
    e = dict(env, SPEEDYDB_BIN=str(binary), SPEEDYDB_FOLD_TRACE="1", SPEEDYDB_BENCH_LOG=str(slog))
    rc = sh([sys.executable, "bench/gtable_ingest_compare.py", "--modes", "speedydb", "--rows", str(rows), "--limit", str(limit), "--out", str(out)],
            env=e, cwd=SRC, out=run / f"bench-{name}.log", keep=r"\[#|STALL|stacks|Error|error|Traceback|DIFFERENT")
    if rc or not out.exists():
        log(f"ingest {name}: FAILED (exit {rc}); see {run / f'bench-{name}.log'}" + (f" and {out.with_suffix('.stall.txt')}" if out.with_suffix(".stall.txt").exists() else ""))
        return None
    line = ingest_line(name, out) + "\n" + " " * 15 + fold_means(slog)
    log(line)
    return line


def parse_var(v: str) -> tuple[str, dict]:
    name, _, rest = v.partition(":")
    env = dict(kv.split("=", 1) for kv in rest.split(",") if kv)
    return name or "base", env


def restore(snap: Path, dst: Path, engine_only: bool):
    """Copy a snapshot back: part files (never changed once written) as hard links, the rest
    (MANIFEST, dictionaries, WAL: rewritten or appended) as copies."""
    if engine_only:
        for x in list(dst.glob("dict-*")) + [dst / n for n in ("parts", "MANIFEST", "table.spec", "schema.arrow", "wal")]:
            shutil.rmtree(x, ignore_errors=True) if x.is_dir() else x.unlink(missing_ok=True)
    else:
        shutil.rmtree(dst, ignore_errors=True)
        dst.mkdir(parents=True)
    for x in snap.iterdir():
        if x.name == "parts":
            subprocess.run(["cp", "-al", str(x), str(dst / "parts")], check=True)
        elif x.is_dir():
            shutil.copytree(x, dst / x.name)
        else:
            shutil.copy2(x, dst / x.name)


def snapshot(src: Path, snap: Path, engine_only: bool):
    shutil.rmtree(snap, ignore_errors=True)
    snap.mkdir(parents=True)
    names = ["parts", "MANIFEST", "table.spec", "schema.arrow", "wal"] if engine_only else [x.name for x in src.iterdir()]
    for n in names + ([x.name for x in src.glob("dict-*")] if engine_only else []):
        x = src / n
        if not x.exists():
            continue
        if x.is_dir():
            subprocess.run(["cp", "-a" + ("l" if n == "parts" else ""), str(x), str(snap / n)], check=True)
        else:
            shutil.copy2(x, snap / n)


def main():
    global LOG
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["build", "test", "smoke", "ingest", "ab", "dash", "gpu", "crash"])
    ap.add_argument("--rev", default=None)
    ap.add_argument("--var", action="append", default=[])
    ap.add_argument("--runs", type=int, default=1)
    ap.add_argument("--rows", type=int, default=None)
    ap.add_argument("--limit", type=int, default=2400)
    ap.add_argument("--fresh", action="store_true")
    ap.add_argument("--iters", type=int, default=20)
    ap.add_argument("--scale", type=int, default=1)
    ap.add_argument("--skip-build", action="store_true")
    ap.add_argument("--skip-tests", action="store_true")
    a = ap.parse_args()

    run = WORK / "runs" / (time.strftime("%Y%m%d-%H%M%S") + "-" + a.cmd)
    run.mkdir(parents=True)
    LOG = run / "run.log"
    log(f"run folder {run}")
    summary = []

    if not a.skip_tests and a.cmd != "build":
        test(run)
    if a.cmd == "test":
        return
    binary = Path("/target/live/release/speedydb") if a.skip_build else build(None, run)
    if a.cmd == "build":
        if a.rev:
            build(a.rev, run)
        return

    if a.cmd in ("smoke", "ingest", "ab"):
        rows = a.rows or (20_000_000 if a.cmd == "smoke" else 500_000_000)
        limit = 180 if a.cmd == "smoke" else a.limit
        if a.cmd == "ab":
            if not a.rev:
                sys.exit("ab needs --rev")
            old = build(a.rev, run)
            plan = [("old", old, {}), ("new", binary, {})]
        else:
            vb = build(a.rev, run) if a.rev else binary
            plan = [(n, vb, e) for n, e in map(parse_var, a.var or ["base:"])]
        for r in range(1, a.runs + 1):
            for name, b, env in plan:
                line = one_ingest(run, f"{name}{r if a.runs > 1 else ''}", b, env, rows, limit)
                summary.append(line or f"{name}{r if a.runs > 1 else ''}: FAILED")
                if line is None and a.cmd == "smoke":
                    break

    elif a.cmd in ("dash", "gpu"):
        hits, spdb4 = WORK / "hits_g", WORK / "spdb4_g"
        snap_h, snap_s = WORK / "snap" / "hits_g_sorted", WORK / "snap" / "spdb4_g"
        fresh = a.fresh or not (snap_h / "MANIFEST").exists() or not (snap_s / "MANIFEST").exists()
        if fresh:
            log("dash: no snapshots (or --fresh): adopting and re-sorting hits (~11 min), importing the .spdb")
            restore_empty = [hits / n for n in ("parts", "MANIFEST", "table.spec", "schema.arrow", "wal")] + list(hits.glob("dict-*"))
            for x in restore_empty:
                shutil.rmtree(x, ignore_errors=True) if x.is_dir() else x.unlink(missing_ok=True)
            shutil.rmtree(spdb4, ignore_errors=True)
        else:
            t = time.time()
            restore(snap_h, hits, engine_only=True)
            restore(snap_s, spdb4, engine_only=False)
            log(f"dash: tables restored from snapshots in {time.time() - t:.1f} s")
        # `gpu`: the same queries with the GPU path off and on `auto` (answers checked in both);
        # /metrics of the GPU run says which adapter ran how many queries.
        for mode in (["off", "auto"] if a.cmd == "gpu" else [None]):
            tag = f"dash-gpu-{mode}" if mode else "dash"
            env = {"SPEEDYDB_MERGE_SMALL_ROWS": "0"}
            if mode:
                env["SPEEDYDB_GPU"] = mode
            rc = sh([sys.executable, "bench/gtable_dash_bench.py", "--bin", str(binary), "--spdb", str(WORK / "hits_M.spdb"), "--vortex", str(hits),
                     "--runs", "5", "--wait-sorted", "--spdb-table", str(spdb4), "--out", str(run / f"{tag}.json")],
                    env=env, cwd=SRC, out=run / f"{tag}.log", keep=r"OK \[|re-sorted|imported|Error|error|assert|warning|gpu")
            if rc:
                sys.exit(f"{tag} failed: see {run / f'{tag}.log'}")
            summary += [f"{mode or ''} {l}" for l in (run / f"{tag}.log").read_text().splitlines() if "OK [" in l or "gpu " in l]
        if fresh:
            snapshot(hits, snap_h, engine_only=True)
            snapshot(spdb4, snap_s, engine_only=False)
            log("dash: snapshots saved for the next run")

    elif a.cmd == "crash":
        for iters, scale in ((a.iters, a.scale),):
            log(f"crash: {iters} kills, scale {scale}")
            rc = sh([sys.executable, "tests/gtable_crash_test.py", "--iters", str(iters), "--scale", str(scale)], env={"SPEEDYDB_BIN": str(binary)},
                    cwd=SRC, out=run / "crash.log", keep=r"iter|PASS|FAIL|Error|error|lost|missing|Traceback")
            summary.append(f"crash iters {iters} scale {scale}: {'passed' if rc == 0 else f'FAILED (exit {rc})'}")

    (run / "summary.txt").write_text("\n".join(summary) + "\n")
    log("summary:\n" + "\n".join(summary))
    log(f"done in {time.time() - T0:.0f} s; everything is in {run}")


if __name__ == "__main__":
    main()
