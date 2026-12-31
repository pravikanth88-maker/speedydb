"""Data for the join benchmarks: TPC-H (DuckDB's generator) and the Join Order Benchmark's IMDB
tables (CWI, 1.3 GB), each as a DuckDB file, Parquet files and SPB tables. Finished parts are kept.

    python3 scripts/v2/prepare_joins.py [tpch|job|all] [scale factor=10]
"""

import os
import re
import shutil
import subprocess
import sys
import tarfile
import urllib.request

import duckdb

BIN = os.environ.get("SPEEDYDB_BIN", "/target/live/release/speedydb")
what = sys.argv[1] if len(sys.argv) > 1 else "all"
SF = int(sys.argv[2]) if len(sys.argv) > 2 else 10


def export(db, out):
    """Tables of `db`, one Parquet file each."""
    os.makedirs(out, exist_ok=True)
    for (t,) in db.sql("SELECT table_name FROM duckdb_tables()").fetchall():
        if not os.path.exists(f"{out}/{t}.parquet"):
            db.sql(f"COPY {t} TO '{out}/{t}.part' (FORMAT parquet, ROW_GROUP_SIZE 250000)")
            os.rename(f"{out}/{t}.part", f"{out}/{t}.parquet")
    print(out, "exported", flush=True)


def spb(root):
    if os.environ.get("NO_IMPORT"):
        return
    os.makedirs(f"{root}/spb", exist_ok=True)
    for f in sorted(os.listdir(f"{root}/parquet")):
        t = f.removesuffix(".parquet")
        if f.endswith(".parquet") and not os.path.exists(f"{root}/spb/{t}.done"):
            shutil.rmtree(f"{root}/spb/{t}", ignore_errors=True)
            subprocess.run([BIN, "import", f"{root}/parquet/{f}", f"{root}/spb/{t}", "--format", "spb"], check=True, stdout=subprocess.DEVNULL)
            open(f"{root}/spb/{t}.done", "w").close()
    print(root, "imported", flush=True)


if what in ("tpch", "all"):
    root = f"/work/tpch{SF}"
    os.makedirs(root, exist_ok=True)
    if not os.path.exists(f"{root}/tpch.duckdb"):
        db = duckdb.connect(f"{root}/new.duckdb", config={"memory_limit": "6GB"})
        db.sql("INSTALL tpch; LOAD tpch")
        db.sql(f"CALL dbgen(sf={SF})")
        with open(f"{root}/queries.sql", "w") as f:
            for (q,) in db.sql("SELECT query FROM tpch_queries() ORDER BY query_nr").fetchall():
                f.write(" ".join(q.split()).rstrip(";") + "\n")
        db.close()
        os.rename(f"{root}/new.duckdb", f"{root}/tpch.duckdb")
    export(duckdb.connect(f"{root}/tpch.duckdb", read_only=True), f"{root}/parquet")
    spb(root)

if what in ("job", "all"):
    root = "/work/job"
    if not os.path.exists(f"{root}/job.duckdb"):
        tgz = f"{root}/imdb.tgz"
        if not os.path.exists(tgz):
            with urllib.request.urlopen("https://event.cwi.nl/da/job/imdb.tgz") as r, open(tgz + ".part", "wb") as f:
                shutil.copyfileobj(r, f, 1 << 20)
            os.rename(tgz + ".part", tgz)
        print("downloaded", os.path.getsize(tgz), flush=True)
        with tarfile.open(tgz) as t:
            os.makedirs(f"{root}/csv", exist_ok=True)
            for m in t:  # by file name alone: nothing lands outside the folder
                if m.isfile() and m.name.endswith(".csv"):
                    with t.extractfile(m) as r, open(f"{root}/csv/{os.path.basename(m.name)}", "wb") as f:
                        shutil.copyfileobj(r, f, 1 << 20)
        if os.path.exists(f"{root}/new.duckdb"):
            os.remove(f"{root}/new.duckdb")
        db = duckdb.connect(f"{root}/new.duckdb", config={"memory_limit": "6GB"})
        db.sql(open(f"{root}/queries/schema.sql").read())
        for (t,) in db.sql("SELECT table_name FROM duckdb_tables()").fetchall():
            db.sql(f"COPY {t} FROM '{root}/csv/{t}.csv' (FORMAT csv, HEADER false, QUOTE '\"', ESCAPE '\\', NULL '', PARALLEL false)")
        db.close()
        os.rename(f"{root}/new.duckdb", f"{root}/job.duckdb")
        shutil.rmtree(f"{root}/csv")
        os.remove(tgz)
        names = [f for f in os.listdir(f"{root}/queries") if re.fullmatch(r"\d+[a-z]\.sql", f)]
        names.sort(key=lambda f: (int(re.match(r"\d+", f)[0]), f))
        with open(f"{root}/queries.sql", "w") as f, open(f"{root}/names.txt", "w") as n:
            for q in names:
                f.write(" ".join(open(f"{root}/queries/{q}").read().split()).rstrip(";") + "\n")
                n.write(q.removesuffix(".sql") + "\n")
    export(duckdb.connect(f"{root}/job.duckdb", read_only=True), f"{root}/parquet")
    spb(root)
