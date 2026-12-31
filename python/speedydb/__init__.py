"""Python client for a SpeedyDB server.

    import speedydb
    db = speedydb.connect("http://127.0.0.1:8080", token="...")
    t = db.sql("SELECT sym, count(*) FROM trades GROUP BY sym")   # a pyarrow.Table
    df = t.to_pandas()

Results travel as an Arrow IPC stream (`Accept: application/vnd.apache.arrow.stream`): the
server writes its Arrow batches straight to the socket and pyarrow maps the received buffer
without parsing or copying values, so 100M rows arrive as fast as the network carries them.

Ingest sends Arrow too (`db.ingest("trades", table)`), and the dashboard endpoints of general
tables (`agg`, `ohlc`, `latest`, `viewport`, `find`) return plain dicts.
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request

import pyarrow as pa
import pyarrow.ipc as ipc

__all__ = ["connect", "Client", "SpeedyDBError"]
__version__ = "0.1.0"

ARROW = "application/vnd.apache.arrow.stream"


class SpeedyDBError(RuntimeError):
    """An error answer from the server (status and message)."""

    def __init__(self, status: int, message: str):
        super().__init__(f"{status}: {message}")
        self.status = status
        self.message = message


def connect(url: str = "http://127.0.0.1:8080", token: str | None = None, timeout: float = 600.0) -> "Client":
    """A client for the server at `url`. `token` defaults to $SPEEDYDB_TOKEN."""
    return Client(url, token or os.environ.get("SPEEDYDB_TOKEN"), timeout)


class Client:
    def __init__(self, url: str, token: str | None, timeout: float = 600.0):
        self.url = url.rstrip("/")
        self.token = token
        self.timeout = timeout

    # -- transport ---------------------------------------------------------------------------
    def _request(self, method: str, path: str, body: bytes | None = None, headers: dict | None = None):
        h = {"Accept-Encoding": "gzip"}
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        h.update(headers or {})
        req = urllib.request.Request(self.url + path, data=body, method=method, headers=h)
        try:
            resp = urllib.request.urlopen(req, timeout=self.timeout)
        except urllib.error.HTTPError as e:
            raw = e.read()
            if e.headers.get("Content-Encoding") == "gzip":
                import gzip

                raw = gzip.decompress(raw)
            try:
                msg = json.loads(raw).get("error", raw.decode(errors="replace"))
            except ValueError:
                msg = raw.decode(errors="replace")
            raise SpeedyDBError(e.code, msg) from None
        return resp

    def _json(self, method: str, path: str, body: bytes | None = None, headers: dict | None = None) -> dict:
        with self._request(method, path, body, headers) as r:
            raw = r.read()
            if r.headers.get("Content-Encoding") == "gzip":
                import gzip

                raw = gzip.decompress(raw)
        return json.loads(raw)

    # -- SQL ---------------------------------------------------------------------------------
    def sql(self, query: str) -> pa.Table:
        """Runs `query`; the result as a pyarrow.Table (Arrow IPC, no JSON)."""
        with self._request("POST", "/sql", query.encode(), {"Accept": ARROW, "Content-Type": "text/plain"}) as r:
            buf = pa.py_buffer(r.read())
        return ipc.open_stream(buf).read_all()

    def sql_json(self, query: str) -> dict:
        """Runs `query`; the server's JSON answer (columns, rows)."""
        return self._json("POST", "/sql", query.encode(), {"Content-Type": "text/plain"})

    def health(self) -> dict:
        return self._json("GET", "/health")

    # -- general tables ----------------------------------------------------------------------
    def tables(self) -> list[dict]:
        return self._json("GET", "/tables")["tables"]

    def create_table(self, name: str, schema: dict[str, str], time: str, values: list[str], groups: list[str] = ()) -> dict:
        """Creates a table on a server started with --data-dir. `schema`: column -> type
        (i8..i64, u8..u64, f32, f64, bool, str, date, ts_s, ts_ms, ts_us, ts_ns)."""
        spec = f"time={time};value={','.join(values)};group={','.join(groups)};schema=" + ",".join(f"{c}:{t}" for c, t in schema.items())
        return self._json("POST", f"/t/{name}/create", spec.encode())

    def ingest(self, table: str, data) -> dict:
        """Appends rows (a pyarrow Table / RecordBatch, or a pandas DataFrame) to a general table.
        Durable when this returns. Retries while the server answers busy (503)."""
        if not isinstance(data, (pa.Table, pa.RecordBatch)):
            data = pa.Table.from_pandas(data, preserve_index=False)
        sink = pa.BufferOutputStream()
        with ipc.new_stream(sink, data.schema) as w:
            w.write(data)
        body = sink.getvalue().to_pybytes()
        import time as _t

        for attempt in range(200):
            try:
                return self._json("POST", f"/t/{table}/ingest", body, {"Content-Type": ARROW})
            except SpeedyDBError as e:
                if e.status != 503 or attempt == 199:
                    raise
                _t.sleep(0.05)

    def info(self, table: str) -> dict:
        return self._json("GET", f"/t/{table}/info")

    def _get(self, table: str, op: str, **params) -> dict:
        q = urllib.parse.urlencode({k: (",".join(map(str, v)) if isinstance(v, (list, tuple)) else v) for k, v in params.items() if v is not None})
        return self._json("GET", f"/t/{table}/{op}?{q}")

    def agg(self, table: str, t0=None, t1=None, v=None, vmin=None, g=None, keys=None, buckets=None) -> dict:
        """Grouped COUNT/SUM/MIN/MAX of value column `v` from stored granule totals.
        `buckets`: list of (origin, width, max_index) time bucketings."""
        b = ",".join(f"{o}:{w}:{m}" for o, w, m in buckets) if buckets else None
        return self._get(table, "agg", t0=t0, t1=t1, v=v, vmin=vmin, g=g, keys=keys, b=b)

    def ohlc(self, table: str, width: int, v=None, vol=None, g=None, key=None, t0=None, t1=None, origin=None) -> dict:
        return self._get(table, "ohlc", width=width, v=v, vol=vol, g=g, key=key, t0=t0, t1=t1, origin=origin)

    def latest(self, table: str, g=None, keys=None) -> dict:
        return self._get(table, "latest", g=g, keys=keys)

    def viewport(self, table: str, sort=None, desc=False, offset=0, limit=100) -> dict:
        return self._get(table, "viewport", sort=sort, desc=int(bool(desc)), offset=offset, limit=limit)

    def find(self, table: str, g: str, key, t0=None, t1=None, limit=100) -> dict:
        return self._get(table, "find", g=g, key=key, t0=t0, t1=t1, limit=limit)
