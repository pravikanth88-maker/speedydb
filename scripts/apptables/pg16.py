"""A throwaway PostgreSQL 16 on this computer, to compare with (A3, A7, A8).

with Pg() as p: psycopg.connect(p.dsn)      # own folder, own port, 127.0.0.1 only, gone afterwards
SPEEDYDB_PG16: its bin folder.
"""

import os
import pathlib
import secrets
import shutil
import socket
import subprocess
import tempfile

_BIN_ENV = os.environ.get("SPEEDYDB_PG16")
if not _BIN_ENV:
    raise RuntimeError("Set SPEEDYDB_PG16 to your PostgreSQL 16 bin directory")
BIN = pathlib.Path(_BIN_ENV)


class Pg:
    def __init__(self, **settings):
        self.settings = settings

    def __enter__(self):
        self.top = pathlib.Path(tempfile.mkdtemp(prefix="pg16-"))
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        word, pw = secrets.token_hex(12), self.top / "pw"
        pw.write_text(word)
        subprocess.run([BIN / "initdb", "-D", self.top / "db", "-U", "boss", "-A", "scram-sha-256", f"--pwfile={pw}", "-E", "UTF8", "--locale=C"], check=True, capture_output=True)
        pw.unlink()
        with open(self.top / "db" / "postgresql.conf", "a") as f:
            for k, v in {"listen_addresses": "127.0.0.1", "port": self.port, "timezone": "UTC", **self.settings}.items():
                f.write(f"{k} = '{v}'\n")
        subprocess.run([BIN / "pg_ctl", "-D", self.top / "db", "-l", self.top / "log", "-w", "start"], check=True, stdout=subprocess.DEVNULL)
        self.dsn = f"host=127.0.0.1 port={self.port} user=boss password={word} dbname=postgres"
        return self

    def __exit__(self, *_):
        subprocess.run([BIN / "pg_ctl", "-D", self.top / "db", "-m", "immediate", "-w", "stop"], stdout=subprocess.DEVNULL)
        shutil.rmtree(self.top, ignore_errors=True)
