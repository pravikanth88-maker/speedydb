"""
SpeedyDB v0.4 — Unified Core Engine (Python Prototype)
Unifies:
  1. AcidControlPlane      — SQLite metadata (WAL + synchronous=FULL), salted PBKDF2 auth,
                             audit log & atomic epoch bump; thread-safe
  2. EpochLRUCache         — In-process O(1) LRU cache auto-invalidated by data_epoch; thread-safe
  3. TieredStorageManager  — VRAM -> RAM -> NVMe -> HDD placement *plan* (hits-per-MB density)
  4. IncrementalCubeEngine — DBSP-style delta OLAP cube (insert/retract deltas, guarded retracts)
  5. build_ml_features_arrow — per-series lag / pct-change / rolling mean -> Apache Arrow

Note: this control plane covers metadata only (users, part manifest, epoch). Data files are
written by the Rust engine with tmp + fsync + rename; register a part here only after that.
"""

from collections import OrderedDict
import hashlib
import hmac
import secrets
import sqlite3
import threading
import time
from dataclasses import dataclass
import numpy as np
import pyarrow as pa

PBKDF2_ITERATIONS = 600_000  # OWASP 2023 recommendation for PBKDF2-HMAC-SHA256
_MISSING = object()


# ---------------------------------------------------------------------------
# 1. ACID Control Plane (Auth, Users, Dataset Manifest, Atomic Epoch)
# ---------------------------------------------------------------------------
class AcidControlPlane:
    def __init__(self, db_path: str = ":memory:", pbkdf2_iterations: int = PBKDF2_ITERATIONS):
        self._lock = threading.RLock()
        self.iterations = pbkdf2_iterations
        self.con = sqlite3.connect(db_path, check_same_thread=False)
        mode = self.con.execute("PRAGMA journal_mode=WAL").fetchone()[0]
        # WAL needs a real file; ':memory:' stays in 'memory' mode and is NOT durable.
        self.durable = mode.lower() == "wal"
        # FULL: a committed transaction survives power loss (NORMAL may roll back in WAL mode).
        self.con.execute("PRAGMA synchronous=FULL")
        self.con.execute("PRAGMA foreign_keys=ON")
        self.con.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                k TEXT PRIMARY KEY,
                v TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS users (
                username TEXT PRIMARY KEY,
                salt BLOB NOT NULL,
                pw_hash BLOB NOT NULL,
                iterations INTEGER NOT NULL DEFAULT 100000,
                role TEXT NOT NULL,
                created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS parts (
                part_id TEXT PRIMARY KEY,
                dataset TEXT NOT NULL,
                tier TEXT NOT NULL CHECK (tier IN ('VRAM','RAM','NVME','HDD')),
                row_count INTEGER NOT NULL CHECK (row_count >= 0),
                size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
                ts_min INTEGER NOT NULL,
                ts_max INTEGER NOT NULL,
                last_access REAL NOT NULL,
                hits INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS audit_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts REAL NOT NULL,
                actor TEXT NOT NULL,
                action TEXT NOT NULL,
                detail TEXT NOT NULL
            );
            INSERT OR IGNORE INTO meta (k, v) VALUES ('data_epoch', '1');
            """
        )
        self.con.commit()
        # Dummy salt so lookups of unknown users cost the same as real ones (no user enumeration).
        self._dummy_salt = secrets.token_bytes(16)

    def close(self):
        with self._lock:
            self.con.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def get_epoch(self) -> int:
        with self._lock:
            row = self.con.execute("SELECT v FROM meta WHERE k='data_epoch'").fetchone()
        return int(row[0])

    def create_user(self, username: str, password: str, role: str = "analyst"):
        salt = secrets.token_bytes(16)
        pw_hash = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, self.iterations)
        with self._lock, self.con:
            self.con.execute(
                "INSERT INTO users (username, salt, pw_hash, iterations, role, created_at) VALUES (?,?,?,?,?,?)",
                (username, salt, pw_hash, self.iterations, role, time.time()),
            )
            self.con.execute(
                "INSERT INTO audit_log (ts, actor, action, detail) VALUES (?,?,?,?)",
                (time.time(), "system", "create_user", f"user={username} role={role}"),
            )

    def verify_user(self, username: str, password: str) -> bool:
        with self._lock:
            row = self.con.execute(
                "SELECT salt, pw_hash, iterations FROM users WHERE username=?", (username,)
            ).fetchone()
        if not row:
            # Spend the same time as a real check so response time doesn't reveal valid names.
            hashlib.pbkdf2_hmac("sha256", password.encode(), self._dummy_salt, self.iterations)
            return False
        salt, expected, iterations = row
        got = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
        return hmac.compare_digest(got, expected)

    def get_role(self, username: str) -> str | None:
        with self._lock:
            row = self.con.execute("SELECT role FROM users WHERE username=?", (username,)).fetchone()
        return row[0] if row else None

    def commit_part(
        self,
        part_id: str,
        dataset: str,
        tier: str,
        row_count: int,
        size_bytes: int,
        ts_min: int,
        ts_max: int,
        actor: str = "ingest",
    ) -> int:
        """Atomically registers an immutable part AND bumps data_epoch (one transaction).
        Call only after the part file itself is fsync'd and renamed into place."""
        now = time.time()
        with self._lock, self.con:
            self.con.execute(
                """
                INSERT INTO parts (part_id, dataset, tier, row_count, size_bytes, ts_min, ts_max, last_access, hits)
                VALUES (?,?,?,?,?,?,?,?,0)
                """,
                (part_id, dataset, tier, row_count, size_bytes, ts_min, ts_max, now),
            )
            self.con.execute(
                "UPDATE meta SET v = CAST(CAST(v AS INTEGER) + 1 AS TEXT) WHERE k='data_epoch'"
            )
            new_epoch = int(self.con.execute("SELECT v FROM meta WHERE k='data_epoch'").fetchone()[0])
            self.con.execute(
                "INSERT INTO audit_log (ts, actor, action, detail) VALUES (?,?,?,?)",
                (now, actor, "commit_part", f"part={part_id} rows={row_count} epoch={new_epoch}"),
            )
        return new_epoch


# ---------------------------------------------------------------------------
# 2. In-Process Epoch-Versioned LRU Cache
# ---------------------------------------------------------------------------
class EpochLRUCache:
    def __init__(self, max_entries: int = 512):
        self.max_entries = max_entries
        self._store: OrderedDict[tuple, object] = OrderedDict()
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    def get(self, epoch: int, key: tuple, default=None):
        """Returns `default` on a miss (so a cached None is still a hit)."""
        full_key = (epoch, key)
        with self._lock:
            value = self._store.get(full_key, _MISSING)
            if value is _MISSING:
                self.misses += 1
                return default
            self._store.move_to_end(full_key)
            self.hits += 1
            return value

    def set(self, epoch: int, key: tuple, value: object):
        full_key = (epoch, key)
        with self._lock:
            if full_key in self._store:
                self._store.move_to_end(full_key)
            elif len(self._store) >= self.max_entries:
                self._store.popitem(last=False)
            self._store[full_key] = value

    def evict_older_than(self, epoch: int) -> int:
        """Drop entries from superseded epochs (they can never hit again)."""
        with self._lock:
            stale = [k for k in self._store if k[0] < epoch]
            for k in stale:
                del self._store[k]
        return len(stale)


# ---------------------------------------------------------------------------
# 3. Tiered Storage Manager (VRAM -> RAM -> NVMe -> HDD) — produces a plan, moves nothing
# ---------------------------------------------------------------------------
@dataclass
class TierBudgetsMB:
    vram_mb: int = 6_000     # Leaves headroom on 8 GB RX 580
    ram_mb: int = 20_000     # Leaves headroom on 32 GB RAM
    nvme_mb: int = 40_000    # Safe hot-tier budget on 256 GB OS NVMe


class TieredStorageManager:
    def __init__(self, budgets: TierBudgetsMB):
        self.budgets = budgets

    def recommend_placement(self, part_sizes_mb: list[tuple[str, float, int]]) -> dict[str, str]:
        """
        Greedy fractional-knapsack heuristic: parts with the most hits per MB go to the
        fastest tier that still has room (VRAM -> RAM -> NVMe), the rest to HDD.
        Input: list of (part_id, size_mb, hit_count).
        """
        ranked = sorted(part_sizes_mb, key=lambda x: x[2] / max(x[1], 1e-9), reverse=True)
        used = {"VRAM": 0.0, "RAM": 0.0, "NVME": 0.0}
        limits = {"VRAM": self.budgets.vram_mb, "RAM": self.budgets.ram_mb, "NVME": self.budgets.nvme_mb}
        plan: dict[str, str] = {}
        for part_id, sz, _hits in ranked:
            placed = "HDD"
            for tier in ("VRAM", "RAM", "NVME"):
                if used[tier] + sz <= limits[tier]:
                    used[tier] += sz
                    placed = tier
                    break
            plan[part_id] = placed
        return plan


# ---------------------------------------------------------------------------
# 4. DBSP-Style Incremental Delta OLAP Cube
# ---------------------------------------------------------------------------
class IncrementalCubeEngine:
    """
    Maintains a 2D cube (8 region bands x 8 time buckets) and a 64-bin region histogram
    incrementally. Time buckets start at `ts_origin` and are `bucket_width` days wide;
    rows before the origin go to bucket 0 and rows past the end to bucket 7 (clamped,
    counted in `clamped_rows` so it is visible).

    SUM/COUNT are invertible, so retractions are exact for counts. Sums are float64 and
    can drift by rounding after many insert/retract cycles; MIN/MAX/DISTINCT would need
    extra state and are not supported here.
    """

    def __init__(self, ts_origin: int = 10_000, bucket_width: int = 1_250):
        if bucket_width <= 0:
            raise ValueError("bucket_width must be positive")
        self.ts_origin = int(ts_origin)
        self.bucket_width = int(bucket_width)
        self.row_count = 0
        self.clamped_rows = 0
        self.reg_counts = np.zeros(64, dtype=np.int64)
        self.reg_sums = np.zeros(64, dtype=np.float64)
        self.cube_counts = np.zeros((8, 8), dtype=np.int64)
        self.cube_sums = np.zeros((8, 8), dtype=np.float64)

    @classmethod
    def for_range(cls, ts_min: int, ts_max: int) -> "IncrementalCubeEngine":
        span = int(ts_max) - int(ts_min) + 1
        return cls(ts_origin=int(ts_min), bucket_width=max(1, -(-span // 8)))

    def apply_delta(self, ts: np.ndarray, region: np.ndarray, val: np.ndarray, sign: int = 1):
        """Apply insert (sign=+1) or retract (sign=-1) delta batch.
        A retraction that would make any count negative is rejected and nothing changes."""
        if sign not in (1, -1):
            raise ValueError("sign must be +1 or -1")
        region = np.asarray(region)
        if len(region) and int(region.max()) >= 64:
            raise ValueError("region ids must be < 64 (would silently alias)")
        r = region.astype(np.int64)
        raw = (np.asarray(ts).astype(np.int64) - self.ts_origin) // self.bucket_width
        yb = np.clip(raw, 0, 7)
        cell = ((r >> 3) << 3) + yb

        d_reg_c = np.bincount(r, minlength=64).astype(np.int64) * sign
        d_cube_c = (np.bincount(cell, minlength=64).astype(np.int64) * sign).reshape(8, 8)
        if sign < 0 and (np.any(self.reg_counts + d_reg_c < 0) or np.any(self.cube_counts + d_cube_c < 0)):
            raise ValueError("retraction removes rows that were never inserted; cube unchanged")

        w_val = np.asarray(val).astype(np.float64) * sign
        self.reg_counts += d_reg_c
        self.reg_sums += np.bincount(r, weights=w_val, minlength=64)
        self.cube_counts += d_cube_c
        self.cube_sums += np.bincount(cell, weights=w_val, minlength=64).reshape(8, 8)
        self.row_count += sign * len(w_val)
        self.clamped_rows += sign * int(np.count_nonzero(raw != yb))


# ---------------------------------------------------------------------------
# 5. AI/ML Time-Series Features (per series) -> Apache Arrow
# ---------------------------------------------------------------------------
def build_ml_features_arrow(
    ts: np.ndarray,
    val: np.ndarray,
    series: np.ndarray | None = None,
    window: int = 24,
) -> pa.Table:
    """
    Computes lag-1, pct-change and a rolling mean PER SERIES, ordered by (series, ts), and
    returns an Arrow table in the original row order.

    v0.3 computed these over the raw interleaved rows, so every "lag" came from a different
    series. Rolling means ignore NaN values (mean of the valid values in the window; NaN only
    when the window has no valid value or is not yet full) instead of poisoning every later
    row. Pass `series=None` only for a single series.
    """
    if window < 1:
        raise ValueError("window must be >= 1")
    ts = np.asarray(ts)
    val = np.asarray(val)
    n = len(val)
    if len(ts) != n or (series is not None and len(series) != n):
        raise ValueError("ts, val and series must have the same length")

    def table(lag1, pct, roll):
        return pa.table({
            "ts": pa.array(ts),
            "val": pa.array(val),
            **({"series": pa.array(np.asarray(series))} if series is not None else {}),
            "lag1": pa.array(lag1, from_pandas=True),
            "pct_change": pa.array(pct, from_pandas=True),
            f"roll_mean_{window}": pa.array(roll, from_pandas=True),
        })

    if n == 0:
        e = np.empty(0, dtype=np.float32)
        return table(e, e, e)

    if series is None:
        order = np.argsort(ts, kind="stable")
        s_sorted = np.zeros(n, dtype=np.int64)
    else:
        series = np.asarray(series)
        order = np.lexsort((ts, series))  # primary: series, secondary: ts
        s_sorted = series[order]

    v = val[order].astype(np.float64)
    new_group = np.empty(n, dtype=bool)
    new_group[0] = True
    new_group[1:] = s_sorted[1:] != s_sorted[:-1]
    group_start = np.maximum.accumulate(np.where(new_group, np.arange(n), 0))
    pos_in_group = np.arange(n) - group_start

    lag = np.full(n, np.nan)
    lag[1:] = v[:-1]
    lag[new_group] = np.nan

    with np.errstate(divide="ignore", invalid="ignore"):
        pct = np.where(lag == 0.0, np.nan, (v - lag) / lag)

    valid = ~np.isnan(v)
    csum = np.concatenate([[0.0], np.cumsum(np.where(valid, v, 0.0))])
    ccnt = np.concatenate([[0], np.cumsum(valid)])
    idx = np.arange(n)
    lo = np.maximum(idx + 1 - window, group_start)  # window never crosses a series boundary
    wsum = csum[idx + 1] - csum[lo]
    wcnt = ccnt[idx + 1] - ccnt[lo]
    with np.errstate(divide="ignore", invalid="ignore"):
        roll = np.where((pos_in_group >= window - 1) & (wcnt > 0), wsum / wcnt, np.nan)

    inv = np.empty(n, dtype=np.int64)
    inv[order] = np.arange(n)
    return table(
        lag[inv].astype(np.float32),
        pct[inv].astype(np.float32),
        roll[inv].astype(np.float32),
    )
