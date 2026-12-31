#!/usr/bin/env python3
"""
Fault-injection suite for durability (R1, docs/REVIEW_90.md A4).

Every scenario starts `speedydb serve` on a fresh data directory, creates table `g` through SQL
(CREATE TABLE ... WITH (...)), writes batches through both paths (POST /t/g/ingest and SQL
INSERT), and injects one fault (src/fault.rs):

  crash points  SPEEDYDB_CRASH_AT aborts the process at an exact step: before and after a WAL
                fsync, between a fold's files and its dictionaries / MANIFEST / WAL pruning,
                between a merge's files and its MANIFEST, inside CREATE TABLE and DROP TABLE.
  I/O failures  SPEEDYDB_FAIL_AT makes one step fail as EIO/ENOSPC would: a WAL fsync, a WAL
                write, a MANIFEST write, a part write. The server must keep answering queries,
                refuse (not acknowledge) writes it cannot make durable, and lose nothing.
  torn tail     after a SIGKILL, zeros / garbage are appended to the last WAL segment, as a
                power cut can leave them.
  disk full     (--full-dir DIR, a small filesystem, e.g. docker --tmpfs DIR:size=48m) ingest
                until writes fail; the server stays up and every acknowledged batch survives.

After each fault the server restarts without faults and the table is checked: every
acknowledged batch present and whole, no batch half there, index totals equal SQL totals.
Not covered here: losing data the OS had not written yet (a real power cut); that needs a
filesystem that drops unsynced pages (LazyFS), see docs/REVIEW_90.md.

    python tests/fault_test.py            # all scenarios
    python tests/fault_test.py --only wal_sync,fold_manifest_written
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from spdb_testutil import find_binary  # noqa: E402
import gtable_crash_test as ct  # noqa: E402  (batch bodies, sums and the table check)

CREATE = ct.CREATE
SMALL = {"SPEEDYDB_FOLD_ROWS": "2000", "SPEEDYDB_MERGE_SMALL_ROWS": "20000", "SPEEDYDB_MAX_TAIL_ROWS": "200000"}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def no_core_dumps():
    # an abort writing a core of a process with gigabytes mapped can take tens of seconds
    import resource
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


class Server:
    def __init__(self, binary: str, data: Path, env: dict[str, str] | None = None):
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.log = data.parent / f"server-{self.port}.log"
        self.proc = subprocess.Popen(
            [binary, "serve", "--http", f"127.0.0.1:{self.port}", "--data-dir", str(data), "--token-file", str(data.parent / "tokens")],
            stdout=open(self.log, "w"), stderr=subprocess.STDOUT, env={**os.environ, **SMALL, **(env or {})},
            preexec_fn=no_core_dumps if os.name == "posix" else None,
        )
        deadline = time.time() + 60
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"server exited at start: {self.log.read_text()[-2000:]}")
            try:
                with urllib.request.urlopen(self.url + "/health", timeout=2):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            raise RuntimeError("server did not start")
        tokens = (data.parent / "tokens").read_text().split("\n")
        self.admin = next(line.split()[1] for line in tokens if line.startswith("admin "))

    def req(self, method: str, path: str, body: str | None = None, timeout=30):
        r = urllib.request.Request(self.url + path, data=body.encode() if body is not None else None, method=method,
                                   headers={"Authorization": f"Bearer {self.admin}"})
        try:
            with urllib.request.urlopen(r, timeout=timeout) as resp:
                return json.load(resp, parse_float=ct.Decimal)  # decimals digit for digit
        except urllib.error.HTTPError as e:
            e.msg = f"{e.msg}: {method} {path}: {e.read().decode(errors='replace')[:300]}"
            raise

    def sql(self, q: str, timeout=30):
        return self.req("POST", "/sql", q, timeout)

    def alive(self) -> bool:
        return self.proc.poll() is None

    def kill(self):
        if self.alive():
            self.proc.kill()
        self.proc.wait()


def insert_sql(b: int) -> str:
    rows = ",".join(f"({b}, to_timestamp_nanos({ct.TS0 + b * 1_000_000 + i}), 'S{i % 7}', {i * 0.5}, {i}, 'b{b}', {i}.07, {ct.fee(i) or 'NULL'})"
                    for i in range(ct.batch_rows(b)))
    return f"INSERT INTO g VALUES {rows}"


class Writers:
    """Clients writing batches (odd ones by SQL INSERT) until stopped or the server goes."""

    def __init__(self, srv: Server, state: dict, n: int = 3):
        self.srv, self.st, self.stop = srv, state, threading.Event()
        self.errors: list[str] = []
        self.threads = [threading.Thread(target=self.run, daemon=True) for _ in range(n)]
        for t in self.threads:
            t.start()

    def run(self):
        st = self.st
        while not self.stop.is_set():
            with st["lock"]:
                b = st["next"]
                st["next"] += 1
                st["sent"].add(b)
            while not self.stop.is_set():
                try:
                    if b % 2:
                        self.srv.sql(insert_sql(b), timeout=10)
                    else:
                        self.srv.req("POST", "/t/g/ingest", ct.batch_body(b), timeout=10)
                    with st["lock"]:
                        st["acked"].add(b)
                    break
                except urllib.error.HTTPError as e:
                    msg = str(e.msg)[:200]  # Server.req put the response body in it
                    if e.code == 503 or "busy" in msg:
                        time.sleep(0.01)
                        continue
                    self.errors.append(msg)  # refused: not acknowledged
                    break
                except Exception:
                    return  # the server went away mid-request: not acknowledged
            if not self.srv.alive():
                return

    def finish(self):
        self.stop.set()
        for t in self.threads:
            t.join(timeout=30)


def new_state() -> dict:
    return {"lock": threading.Lock(), "next": 0, "sent": set(), "acked": set()}


def check(srv: Server, st: dict) -> int:
    return ct.check(srv, st["acked"], st["sent"])


def wait_dead(srv: Server, seconds: float) -> bool:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if not srv.alive():
            return True
        time.sleep(0.05)
    return False


# --- scenarios ----------------------------------------------------------------------------

CRASH_POINTS = {
    # point: (visit number, how long writes may run to reach it)
    "wal_before_sync": (40, 30),
    "wal_after_sync": (40, 30),
    "fold_files_written": (3, 60),
    "fold_dicts_written": (3, 60),
    "fold_manifest_written": (3, 60),
    "fold_wal_pruned": (2, 60),
    "merge_files_written": (1, 120),
    "merge_manifest_written": (1, 120),
}


def crash_scenario(binary: str, tmp: Path, point: str) -> str:
    n, limit = CRASH_POINTS[point]
    data = tmp / "data"
    st = new_state()
    srv = Server(binary, data, {"SPEEDYDB_CRASH_AT": f"{point}:{n}"})
    srv.sql(CREATE)
    w = Writers(srv, st)
    died = wait_dead(srv, limit)
    w.finish()
    srv.kill()
    if not died:
        raise AssertionError(f"{point}: not reached in {limit} s ({len(st['acked'])} batches acknowledged)")
    srv = Server(binary, data)
    rows = check(srv, st)
    # and it keeps working after recovery
    w = Writers(srv, st)
    time.sleep(1.0)
    w.finish()
    rows2 = check(srv, st)
    srv.kill()
    return f"{len(st['acked'])} acknowledged batches, {rows} rows recovered, {rows2} after more writes"


def create_crash_scenario(binary: str, tmp: Path, point: str) -> str:
    data = tmp / "data"
    srv = Server(binary, data, {"SPEEDYDB_CRASH_AT": f"{point}:1"})
    try:
        srv.sql(CREATE, timeout=10)
    except Exception:
        pass
    # WSL hands a crashed process to its crash capture first: 5-10 s on an idle laptop, more under load
    if not wait_dead(srv, 60):
        srv.kill()
        raise AssertionError(f"{point}: CREATE TABLE did not reach it")
    srv = Server(binary, data)
    existed = any(t["name"] == "g" for t in srv.req("GET", "/tables")["tables"])
    srv.sql(CREATE.replace("CREATE TABLE g", "CREATE TABLE IF NOT EXISTS g"))
    st = new_state()
    w = Writers(srv, st)
    time.sleep(1.0)
    w.finish()
    rows = check(srv, st)
    srv.kill()
    return f"table {'kept (spec was written)' if existed else 'absent, created again'}; {rows} rows written after"


def drop_crash_scenario(binary: str, tmp: Path) -> str:
    data = tmp / "data"
    srv = Server(binary, data, {"SPEEDYDB_CRASH_AT": "drop_renamed:1"})
    srv.sql(CREATE)
    st = new_state()
    w = Writers(srv, st)
    time.sleep(1.0)
    w.finish()
    check(srv, st)
    try:
        srv.sql("DROP TABLE g", timeout=60)
    except Exception:
        pass
    if not wait_dead(srv, 60):
        srv.kill()
        raise AssertionError("DROP TABLE did not reach drop_renamed")
    srv = Server(binary, data)
    names = [t["name"] for t in srv.req("GET", "/tables")["tables"]]
    assert "g" not in names, f"dropped table came back: {names}"
    assert not (data / "g").exists() and not (data / ".dropped").exists(), "dropped files left behind"
    srv.sql(CREATE)
    st = new_state()
    w = Writers(srv, st)
    time.sleep(0.5)
    w.finish()
    rows = check(srv, st)
    srv.kill()
    return f"table gone after restart, created again with {rows} rows"


def alter_crash_scenario(binary: str, tmp: Path, point: str) -> str:
    """Killed inside ALTER TABLE ADD COLUMN: the table is there with or without the column (with
    it once the new schema is written), every acknowledged row in it, and takes the change after."""
    data = tmp / "data"
    srv = Server(binary, data, {"SPEEDYDB_CRASH_AT": f"{point}:1"})
    srv.sql(CREATE)
    st = new_state()
    w = Writers(srv, st)
    time.sleep(1.5)
    w.finish()
    check(srv, st)
    try:
        srv.sql("ALTER TABLE g ADD COLUMN extra BIGINT", timeout=60)
    except Exception:
        pass
    if not wait_dead(srv, 60):
        srv.kill()
        raise AssertionError(f"{point}: ALTER TABLE did not reach it")
    srv = Server(binary, data)
    check(srv, st)
    try:
        srv.sql("SELECT COUNT(extra) FROM g")
        there = True
    except urllib.error.HTTPError:
        there = False
    assert there == (point == "alter_schema_written"), f"{point}: column there: {there}"
    srv.sql("ALTER TABLE g ADD COLUMN IF NOT EXISTS extra BIGINT")
    rows = check(srv, st)
    srv.sql("SELECT COUNT(extra) FROM g")
    srv.kill()
    srv = Server(binary, data)
    assert check(srv, st) == rows
    srv.kill()
    return f"column {'kept' if there else 'absent, added again'}; {rows} rows"


def fail_scenario(binary: str, tmp: Path, point: str, n: int, stops_writes: bool) -> str:
    data = tmp / "data"
    st = new_state()
    srv = Server(binary, data, {"SPEEDYDB_FAIL_AT": f"{point}:{n}"})
    srv.sql(CREATE)
    w = Writers(srv, st)
    # at least 4 s, then until the failure shows (a refused write, or a part folded after it):
    # on a slow disk the n-th call of the point comes later
    t0 = time.time()
    while time.time() - t0 < 60:
        time.sleep(0.5)
        if time.time() - t0 < 4.0 or not srv.alive():
            continue
        if (w.errors if stops_writes else srv.req("GET", "/t/g/info")["parts"] > 0):
            break
    w.finish()
    assert srv.alive(), f"{point}: the server died on an I/O error"
    # queries still answer, and what was acknowledged is there before any restart
    rows_live = check(srv, st)
    refused = len(w.errors)
    if stops_writes:
        assert refused > 0, f"{point}: writes went on being acknowledged after the WAL failed"
        try:
            srv.req("POST", "/t/g/ingest", ct.batch_body(10**6), timeout=10)
            raise AssertionError(f"{point}: a write was acknowledged after the WAL failed")
        except urllib.error.HTTPError:
            pass
    else:
        info = srv.req("GET", "/t/g/info")
        assert info["parts"] > 0, f"{point}: folds never succeeded after the failure"
    srv.kill()
    srv = Server(binary, data)
    rows = check(srv, st)
    srv.kill()
    return f"{len(st['acked'])} acknowledged, {refused} refused while failing, {rows_live} rows live, {rows} after restart"


def torn_tail_scenario(binary: str, tmp: Path) -> str:
    data = tmp / "data"
    st = new_state()
    srv = Server(binary, data, {"SPEEDYDB_FOLD_ROWS": "100000000"})  # keep everything in the WAL
    srv.sql(CREATE)
    w = Writers(srv, st)
    time.sleep(1.5)
    srv.kill()
    w.finish()
    segs = sorted((data / "g" / "wal").glob("*"))
    assert segs, "no WAL segment"
    with open(segs[-1], "ab") as f:
        f.write(b"\0" * 8192 + os.urandom(3000))
    srv = Server(binary, data)
    rows = check(srv, st)
    srv.kill()
    return f"{len(st['acked'])} acknowledged batches, {rows} rows after a zero + garbage tail"


def disk_full_scenario(binary: str, tmp: Path, full_dir: Path) -> str:
    data = full_dir / "data"
    shutil.rmtree(data, ignore_errors=True)
    st = new_state()
    srv = Server(binary, data)
    srv.sql(CREATE)
    w = Writers(srv, st, n=4)
    deadline = time.time() + 120
    while time.time() < deadline and not w.errors and srv.alive():
        time.sleep(0.2)
    time.sleep(1.0)
    w.finish()
    assert srv.alive(), "the server died when the disk filled"
    assert w.errors, "the disk never filled (make --full-dir smaller)"
    rows_live = check(srv, st)
    srv.kill()
    # more room: move the data to the big disk and restart there
    big = tmp / "data"
    shutil.copytree(data, big)
    shutil.rmtree(data, ignore_errors=True)
    srv = Server(binary, big)
    rows = check(srv, st)
    srv.kill()
    return f"{len(st['acked'])} acknowledged until full ({w.errors[0][:80]!r}), {rows_live} rows live, {rows} after restart"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="")
    ap.add_argument("--full-dir", default="")
    a = ap.parse_args()
    binary = find_binary()
    scen: list[tuple[str, object]] = []
    for p in CRASH_POINTS:
        scen.append((p, lambda b, t, p=p: crash_scenario(b, t, p)))
    for p in ("create_schema_written", "create_spec_written"):
        scen.append((p, lambda b, t, p=p: create_crash_scenario(b, t, p)))
    scen.append(("drop_renamed", drop_crash_scenario))
    for p in ("alter_before_schema", "alter_schema_written"):
        scen.append((p, lambda b, t, p=p: alter_crash_scenario(b, t, p)))
    scen.append(("wal_sync", lambda b, t: fail_scenario(b, t, "wal_sync", 30, True)))
    scen.append(("wal_write", lambda b, t: fail_scenario(b, t, "wal_write", 30, True)))
    scen.append(("manifest_write", lambda b, t: fail_scenario(b, t, "manifest_write", 2, False)))
    scen.append(("part_write", lambda b, t: fail_scenario(b, t, "part_write", 1, False)))
    scen.append(("torn_tail", torn_tail_scenario))
    if a.full_dir:
        scen.append(("disk_full", lambda b, t: disk_full_scenario(b, t, Path(a.full_dir))))
    only = {x for x in a.only.split(",") if x}
    failed = 0
    for name, fn in scen:
        if only and name not in only:
            continue
        tmp = Path(tempfile.mkdtemp(prefix=f"speedydb_fault_{name}_"))
        t0 = time.time()
        try:
            print(f"PASS {name:24s} {fn(binary, tmp)} ({time.time() - t0:.1f} s)", flush=True)
        except Exception as e:  # noqa: BLE001
            failed += 1
            logs = sorted(tmp.glob("server-*.log"))
            tail = logs[-1].read_text(errors="replace")[-1500:] if logs else ""
            print(f"FAIL {name:24s} {type(e).__name__}: {e}\n---- last server log ----\n{tail}", flush=True)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
    print("all fault scenarios passed" if not failed else f"{failed} scenario(s) failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
