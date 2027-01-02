"""One program's test on PostgreSQL 16, then on SpeedyDB: python run.py <sa.py|dj.py|ef|hib> [pg|sp]

The test gets host, port, user, password and database in the PG* variables. Set SPEEDYDB_A4 to the
folder containing the Python libraries, .NET build output, and Java jars."""
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent), str(HERE.parents[2] / "tests")]
from pg16 import Pg  # noqa: E402
from test_rights_standby import Server  # noqa: E402

_TOOLS_ENV = os.environ.get("SPEEDYDB_A4")
if not _TOOLS_ENV:
    raise RuntimeError("Set SPEEDYDB_A4 to the external client test tools directory")
TOOLS = pathlib.Path(_TOOLS_ENV)


def go(what, **at):
    env = {**os.environ, "PYTHONIOENCODING": "utf8", **{k: str(v) for k, v in at.items()}}
    if what == "ef":  # (build first: dotnet build, in ef/)
        cmd = ["dotnet", TOOLS / "ef/bin/Debug/net10.0/ef.dll"]
    elif what == "hib":
        out, jars = TOOLS / "hib/out", f"{TOOLS}/hib/jars/*"
        subprocess.run(["javac", "-nowarn", "-encoding", "utf8", "-cp", jars, "-d", out, HERE / "hib/Hib.java"], check=True, stderr=subprocess.DEVNULL if (out / "Hib.class").exists() else None)
        cmd = ["java", "-Duser.timezone=UTC", "-cp", f"{out}{os.pathsep}{jars}", "Hib"]
    else:
        cmd = [TOOLS / "py/Scripts/python.exe", HERE / what]
    return subprocess.run(cmd, env=env, timeout=170).returncode


def main():
    what, only = sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else ""
    bad = 0
    if only != "sp":
        with Pg() as p:
            d = dict(re.findall(r"(\w+)=(\S+)", p.dsn))
            print("== PostgreSQL", flush=True)
            bad += go(what, PGHOST="127.0.0.1", PGPORT=d["port"], PGUSER=d["user"], PGPASSWORD=d["password"], PGDATABASE=d["dbname"]) != 0
    if only != "pg":
        top = pathlib.Path(tempfile.mkdtemp(prefix="prog-"))
        s = Server(top / "a")
        try:
            print("== SpeedyDB", flush=True)
            bad += go(what, PGHOST="127.0.0.1", PGPORT=s.pg, PGUSER="boss", PGPASSWORD=s.admin, PGDATABASE="speedydb") != 0
        finally:
            s.kill()
            shutil.rmtree(top, ignore_errors=True)
    return bad


if __name__ == "__main__":
    sys.exit(main())
