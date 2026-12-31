# speedydb (Python client)

```
pip install ./python          # from the repository root
```

```python
import speedydb
db = speedydb.connect("http://127.0.0.1:8080", token="<reader or admin token>")
tbl = db.sql("SELECT * FROM t LIMIT 10")     # pyarrow.Table, via Arrow IPC
db.ingest("trades", tbl)                     # Arrow IPC ingest into a general table
db.ohlc("trades", width=60_000_000_000, v="price", vol="size", g="sym", key="AAPL")
```

The client is pure Python over HTTP. Results come as an Arrow IPC stream that pyarrow maps
without parsing values (no JSON, no per-value conversion). An in-process binding (PyO3) would
remove the socket as well; it is not built yet.
