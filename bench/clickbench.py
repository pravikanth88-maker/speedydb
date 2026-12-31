"""ClickBench's 43 queries on the full hits table: SpeedyDB (Vortex parts through its SQL
engine) against DuckDB on the same hits.parquet, with every answer compared.

Query files are ClickBench's own (bench/queries/clickbench/, from github.com/ClickHouse/ClickBench):
datafusion.sql for SpeedyDB (DataFusion dialect), duckdb.sql for DuckDB. Both see `hits` with
EventDate as a DATE, as in ClickBench's create scripts; SpeedyDB's import does that conversion
once (see --import below).

    python bench/clickbench.py --bin target/release/speedydb --vortex /work/hits_vx \
        --parquet /work/parquet/hits.parquet --out bench_results/clickbench/<machine>.json

Timing follows ClickBench: each query runs 3 times in one process; we report the first run and
the best of runs 2-3 (ClickBench's "hot"). Data is in the OS file cache for both engines.
"""
import argparse
import json
import math
import os
import platform
import re
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
QDIR = ROOT / "bench" / "queries" / "clickbench"
def import_select(parquet):
    """SELECT over the input `src` that turns EventDate (days since 1970, UInt16) into a DATE in
    its original position, as ClickBench's DuckDB script does; every other column as stored."""
    import pyarrow.parquet as pq
    cols = []
    for name in pq.read_schema(parquet).names:
        q = '"' + name.replace('"', '""') + '"'
        cols.append(f"CAST(CAST({q} AS INTEGER) AS DATE) AS {q}" if name == "EventDate" else q)
    return "SELECT " + ", ".join(cols) + " FROM src"


DATETIME_RE = re.compile(r"^\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d+)?$")


def load_queries(name):
    return [q.strip() for q in (QDIR / name).read_text(encoding="utf-8").splitlines() if q.strip()]


def norm(v):
    """One value as comparable text: numbers to 6 significant digits, dates/times as ISO."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return str(v).lower()
    if isinstance(v, (int, float, Decimal)):
        f = float(v)
        if math.isnan(f):
            return "nan"
        if f == int(f) and abs(f) < 1e15:
            return str(int(f))
        return f"{f:.6g}"
    if isinstance(v, datetime):
        # Timestamps as epoch seconds (UTC): ClickHouse's table stores EventTime as DateTime,
        # DuckDB's and SpeedyDB's keep the Parquet integer seconds.
        return str(int(v.replace(tzinfo=timezone.utc).timestamp()))
    if isinstance(v, date):
        return v.isoformat()
    s = str(v)
    if DATETIME_RE.match(s):
        return norm(datetime.fromisoformat(s.replace("T", " ")))
    try:
        return norm(float(s)) if s.strip() not in ("", "inf", "-inf") else s
    except ValueError:
        pass
    return s


def rows_norm(rows):
    return [tuple(norm(x) for x in r) for r in rows]


ORDER_RE = re.compile(r"\bORDER BY\s+(.+?)\s+(?:LIMIT|OFFSET)\b", re.I | re.S)


def order_keys(sql):
    """ORDER BY expressions of a query (without ASC/DESC), or [] if it has none."""
    m = ORDER_RE.search(sql)
    if not m:
        return []
    return [re.sub(r"\s+(ASC|DESC)\s*$", "", k.strip(), flags=re.I) for k in m.group(1).split(",")]


def with_keys(sql, keys):
    """The same query, also returning its ORDER BY keys as the first columns."""
    return re.sub(r"^\s*SELECT\s+", "SELECT " + ", ".join(f"{k} AS k__{i}" for i, k in enumerate(keys)) + ", ",
                  sql, count=1, flags=re.I)


class SpeedyDB:
    """One `speedydb sql-batch` process with `hits` registered; queries go over stdin."""

    def __init__(self, bin_path, vortex_dir):
        self.proc = subprocess.Popen(
            [bin_path, "sql-batch", "-", "--table", f"hits={vortex_dir}", "--repeat", "1"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
        )

    def run(self, q):
        self.proc.stdin.write(q.replace("\n", " ") + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError("speedydb exited: " + self.proc.stderr.read()[-2000:])
        return json.loads(line)

    def close(self):
        self.proc.stdin.close()
        self.proc.wait(timeout=60)


def duckdb_connect(parquet, sorted_db="", order_by=""):
    """DuckDB over the Parquet file (a view), or, with `sorted_db`, over a table in that DuckDB
    file holding the same rows sorted by `order_by` (created once): the same physical order as
    SpeedyDB's sorted import, so the sorted comparison measures engines, not layouts."""
    import duckdb
    src = (f"SELECT * REPLACE (make_date(EventDate) AS EventDate) "
           f"FROM read_parquet('{parquet}', binary_as_string=True)")
    if sorted_db:
        if not os.path.exists(sorted_db):
            c = duckdb.connect(sorted_db)
            c.execute(f"CREATE TABLE hits AS {src}" + (f" ORDER BY {order_by}" if order_by else ""))
            c.close()
        con = duckdb.connect(sorted_db, read_only=True)
    else:
        con = duckdb.connect()
        con.execute(f"CREATE VIEW hits AS {src}")
    con.execute("CREATE TEMP MACRO toDateTime(t) AS epoch_ms(t * 1000)")
    if os.environ.get("DUCK_MEM"):  # e.g. 10GB: its default, 80% of all memory, may be more than is free
        con.execute(f"SET memory_limit='{os.environ['DUCK_MEM']}'")
    return con, duckdb.__version__


def drop_caches():
    """Empties the OS page cache (Linux, root, a privileged container); False if not allowed."""
    try:
        os.sync()
        with open("/proc/sys/vm/drop_caches", "w") as f:
            f.write("3\n")
        return True
    except OSError:
        return False


def disk_read_mb():
    """Megabytes read from disk into the page cache so far (Linux /proc/vmstat pgpgin, KiB); None elsewhere."""
    try:
        with open("/proc/vmstat") as f:
            for line in f:
                if line.startswith("pgpgin "):
                    return int(line.split()[1]) / 1024
    except OSError:
        pass
    return None


def reset_peak_rss(pid):
    """Resets a process's peak RSS (Linux `clear_refs` 5); False if not possible."""
    try:
        with open(f"/proc/{pid}/clear_refs", "w") as f:
            f.write("5\n")
        return True
    except OSError:
        return False


def peak_rss_mb(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) / 1024
    except OSError:
        pass
    return None


OP_RE = re.compile(r"^(\s*)(\w+?)(?:Exec)?:.*?metrics=\[(.*)\]\s*$")
METRIC_RE = re.compile(r"(\w+)=([0-9.]+) ?(ns|µs|us|ms|s|K|M|B)?(?=[,\]\s]|$)")


def breakdown(plan_text):
    """Per-query work from a physical plan with metrics: compute time by kind of operator
    (scan, filter, aggregate, sort/top-k, join, other; ms of CPU summed over partitions and
    threads, so it can exceed the wall time), rows out of
    the scans, bytes scanned, spill bytes. Approximate: operators report what they measure."""
    unit = {"ns": 1e-6, "µs": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1e3}
    count = {"K": 1e3, "M": 1e6, "B": 1e9}
    out = {"ms": {}, "scan_rows": 0, "bytes_scanned": 0, "spilled_bytes": 0}
    for line in plan_text.splitlines():
        m = OP_RE.match(line)
        if not m:
            continue
        op, metrics = m.group(2), m.group(3)
        kind = ("scan" if "Scan" in op or op.startswith("DataSource") else
                "filter" if "Filter" in op else
                "aggregate" if "Aggregate" in op else
                "sort" if "Sort" in op or "TopK" in op else
                "join" if "Join" in op else "other")
        for k, v, u in METRIC_RE.findall(metrics):
            x = float(v)
            if k in ("elapsed_compute", "time_elapsed_processing", "scan_time", "decode_time") and u in unit:
                out["ms"][kind] = round(out["ms"].get(kind, 0) + x * unit[u], 3)
            elif k == "output_rows" and kind == "scan":
                out["scan_rows"] += int(x * count.get(u, 1))
            elif k == "bytes_scanned":
                out["bytes_scanned"] += int(x * count.get(u, 1))
            elif k == "spilled_bytes":
                out["spilled_bytes"] += int(x * count.get(u, 1))
    return out


def timed3(fn):
    """ClickBench timing: three runs; returns (times_ms, last result, error)."""
    times, res = [], None
    for _ in range(3):
        t0 = time.perf_counter()
        try:
            res = fn()
        except Exception as e:  # report, keep going
            return times, None, str(e)
        times.append((time.perf_counter() - t0) * 1e3)
    return times, res, None


def key_columns(keys, cols):
    """Output column index of each ORDER BY key, or None if any key is not an output column."""
    low = [c.lower() for c in cols]
    idx = [low.index(k.strip('"').lower()) if k.strip('"').lower() in low else None for k in keys]
    return None if None in idx else idx


def check_answers(run_a, run_b, a_sql, b_sql, a_cols, a_rows, b_cols, b_rows):
    """Engine A's answer against engine B's. `run_x(sql)` returns (columns, rows) and is used
    only to fetch ORDER BY keys that are not in the output.
    'equal'; 'equal up to ties' when the rows differ only among rows with equal ORDER BY keys
    (both engines' keys, position by position, are the same, and every row not tied with a
    row outside the page matches); 'any rows valid' for LIMIT without ORDER BY; else 'different'."""
    a, b = rows_norm(a_rows), rows_norm(b_rows)
    if a == b:
        return "equal"
    if len(a) != len(b):
        return "different"
    a_keys, b_keys = order_keys(a_sql), order_keys(b_sql)
    if not a_keys and re.search(r"\bLIMIT\b", a_sql, re.I):
        return "any rows valid (LIMIT without ORDER BY)"
    if not a_keys or len(a_keys) != len(b_keys):
        return "different"
    ai, bi = key_columns(a_keys, a_cols), key_columns(b_keys, b_cols)
    if ai is not None and bi is not None:
        ak = [tuple(r[j] for j in ai) for r in a]
        bk = [tuple(r[j] for j in bi) for r in b]
    else:
        n = len(a_keys)
        try:
            ak = [r[:n] for r in rows_norm(run_a(with_keys(a_sql, a_keys))[1])]
            bk = [r[:n] for r in rows_norm(run_b(with_keys(b_sql, b_keys))[1])]
        except Exception as e:  # report, keep going
            return "different (key check failed: " + str(e)[:120] + ")"
    if ak != bk:
        return "different"
    edge = {ak[-1]} | ({ak[0]} if re.search(r"\bOFFSET\b", a_sql, re.I) else set())
    if sorted(x for x, k in zip(a, ak) if k not in edge) != sorted(x for x, k in zip(b, bk) if k not in edge):
        return "different"
    return "equal up to ties"


def speedydb_runner(sdb):
    def run(sql):
        out = sdb.run(sql)
        if "error" in out:
            raise RuntimeError(out["error"])
        return out["columns"], out["rows"]
    return run


def duckdb_runner(con):
    def run(sql):
        rows = con.execute(sql).fetchall()
        return [c[0] for c in con.description], rows
    return run


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--vortex", required=True, help="directory of hits Vortex parts")
    ap.add_argument("--parquet", required=True, help="ClickBench hits.parquet (single file)")
    ap.add_argument("--import", dest="do_import", action="store_true",
                    help="create --vortex from --parquet first (bounded-memory import)")
    ap.add_argument("--part-mb", type=int, default=256)
    ap.add_argument("--order-by", default="",
                    help='with --import: sort the parts, e.g. ClickHouse\'s key \'"CounterID", "EventDate", "UserID", "EventTime", "WatchID"\'')
    ap.add_argument("--only", default="", help="comma-separated query numbers (1-based)")
    ap.add_argument("--skip-duckdb", action="store_true")
    ap.add_argument("--duckdb-sorted-db", default="",
                    help="DuckDB file with hits sorted by --order-by (created if missing): DuckDB on the same order as SpeedyDB's sorted parts")
    ap.add_argument("--cold", action="store_true",
                    help="before each query's first run, restart SpeedyDB and reconnect DuckDB, then empty the OS page cache (needs root and a privileged container); first-run times are then cold")
    ap.add_argument("--out", required=True)
    ap.add_argument("--no-explain", action="store_true", help="do not store each query's plan and metrics (one extra untimed run)")
    a = ap.parse_args()

    report = {"benchmark": "clickbench-43", "machine": platform.node(), "platform": platform.platform(),
              "python": platform.python_version(), "cpu_count": os.cpu_count(),
              "threads": "each engine's default (all cores)"}
    if a.do_import:
        r = subprocess.run([a.bin, "import", a.parquet, a.vortex, "--select", import_select(a.parquet) + (f" ORDER BY {a.order_by}" if a.order_by else ""),
                            "--part-mb", str(a.part_mb)], capture_output=True, text=True)
        if r.returncode != 0:
            sys.exit("import failed: " + r.stderr[-2000:])
        report["import"] = json.loads(r.stdout.strip().splitlines()[-1])
        report["import"]["parquet_bytes"] = os.path.getsize(a.parquet)
        report["import"]["order_by"] = a.order_by
        print("import:", report["import"], flush=True)

    sq, dq = load_queries("datafusion.sql"), load_queries("duckdb.sql")
    assert len(sq) == len(dq) == 43, (len(sq), len(dq))
    idx = [int(x) - 1 for x in a.only.split(",") if x] or list(range(43))

    sdb = SpeedyDB(a.bin, a.vortex)
    con, report["duckdb_version"] = (None, None) if a.skip_duckdb else duckdb_connect(a.parquet, a.duckdb_sorted_db, a.order_by)
    report["duckdb_layout"] = f"sorted by {a.order_by} ({a.duckdb_sorted_db})" if a.duckdb_sorted_db else "parquet as given"
    report["cold_first_runs"] = a.cold and drop_caches()
    if a.cold and not report["cold_first_runs"]:
        print("--cold: cannot drop the page cache here (needs root, privileged); first runs are warm", flush=True)
    rows = []
    for i in idx:
        r = {"q": i + 1, "sql": sq[i]}
        # SpeedyDB time is its engine's own (sql-batch "ms"); DuckDB's includes fetching rows
        # into Python, which is small next to these queries (at most 10 rows except Q4-style).
        if report["cold_first_runs"]:
            # A page a live process has mapped survives drop_caches, so a long-lived process would
            # keep earlier queries' columns: each query gets a fresh, ready process, then the drop.
            sdb.close()
            sdb = SpeedyDB(a.bin, a.vortex)
            sdb.run("SELECT 1")
            drop_caches()
        reset_peak_rss(sdb.proc.pid)
        read0 = disk_read_mb()
        s_res = [sdb.run(sq[i])]
        read1 = disk_read_mb()
        s_res += [sdb.run(sq[i]) for _ in range(2)]
        if report["cold_first_runs"] and read0 is not None and read1 is not None:
            r["speedydb_first_disk_mb"] = round(read1 - read0, 1)
        r["speedydb_peak_rss_mb"] = peak_rss_mb(sdb.proc.pid)
        s_out = s_res[-1]
        if "error" in s_out:
            r["speedydb_error"] = s_out["error"]
        else:
            r["speedydb_first_ms"] = s_res[0]["ms"]
            r["speedydb_hot_ms"] = min(x["ms"] for x in s_res[1:])
            # pages read from disk in each run (first, repeats): faults in a repeat mean its
            # pages were pushed out of the cache in between
            r["speedydb_majflt"] = [sum(x.get("majflt", [0])) for x in s_res]
        if con is not None:
            if report["cold_first_runs"]:
                # DuckDB's own buffer pool outlives drop_caches: a new connection each query.
                con.close()
                con, _ = duckdb_connect(a.parquet, a.duckdb_sorted_db, a.order_by)
                drop_caches()
            reset_peak_rss(os.getpid())
            d_times, d_rows, d_err = timed3(lambda: con.execute(dq[i]).fetchall())
            r["duckdb_peak_rss_mb"] = peak_rss_mb(os.getpid())  # in-process: includes Python
            if d_err:
                r["duckdb_error"] = d_err
            else:
                r["duckdb_first_ms"] = d_times[0]
                r["duckdb_hot_ms"] = min(d_times[1:])
            if "error" not in s_out and not d_err:
                d_cols = [c[0] for c in con.description]
                r["answers"] = check_answers(speedydb_runner(sdb), duckdb_runner(con), sq[i], dq[i],
                                             s_out["columns"], s_out["rows"], d_cols, d_rows)
                if r["answers"].startswith("different"):
                    r["speedydb_rows"] = [list(x)[:12] for x in rows_norm(s_out["rows"])[:12]]
                    r["duckdb_rows"] = [list(x)[:12] for x in rows_norm(d_rows)[:12]]
        if not a.no_explain and "error" not in s_out:
            # How it ran: index answers, physical plan with per-operator metrics (untimed run).
            ex = sdb.run("EXPLAIN-JSON " + sq[i])
            r["speedydb_explain"] = ex.get("explain", {"error": ex.get("error")})
            plan = r["speedydb_explain"].get("physical_plan", "") if isinstance(r["speedydb_explain"], dict) else ""
            if plan:
                r["speedydb_breakdown"] = breakdown(plan)
        rows.append(r)
        print(f"Q{i + 1:>2}  speedydb {r.get('speedydb_hot_ms', float('nan')):9.1f} ms   "
              f"duckdb {r.get('duckdb_hot_ms', float('nan')):9.1f} ms   {r.get('answers', r.get('speedydb_error', ''))[:80]}",
              flush=True)
    sdb.close()
    report["results"] = rows
    ok = [r for r in rows if "speedydb_hot_ms" in r and "duckdb_hot_ms" in r]
    if ok:
        geo = lambda key: math.exp(sum(math.log(max(r[key], 0.01)) for r in ok) / len(ok))
        report["summary"] = {
            "queries_both_ran": len(ok),
            "speedydb_errors": sum("speedydb_error" in r for r in rows),
            "duckdb_errors": sum("duckdb_error" in r for r in rows),
            "answers": {k: sum(r.get("answers", "").split(" (")[0] == k for r in rows)
                        for k in ("equal", "equal up to ties", "any rows valid", "different")},
            "speedydb_hot_geomean_ms": round(geo("speedydb_hot_ms"), 2),
            "duckdb_hot_geomean_ms": round(geo("duckdb_hot_ms"), 2),
            "speedydb_hot_total_ms": round(sum(r["speedydb_hot_ms"] for r in ok), 1),
            "duckdb_hot_total_ms": round(sum(r["duckdb_hot_ms"] for r in ok), 1),
            "speedydb_faster_on": sum(r["speedydb_hot_ms"] < r["duckdb_hot_ms"] for r in ok),
        }
        print(json.dumps(report["summary"], indent=1))
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(report, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
