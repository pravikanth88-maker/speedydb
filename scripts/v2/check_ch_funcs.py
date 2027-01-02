#!/usr/bin/env python3
"""Differential test: verify SpeedyDB's ClickHouse SQL functions (src/sql/ch_funcs.rs)
against a real ClickHouse server using synthetic inline rows (read-only, zero writes).

Usage:
    CH_PASSWORD=... python scripts/v2/check_ch_funcs.py --queries 40 --seed 7
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import subprocess
import sys


def ch_inline_rows(rng: random.Random, n: int) -> tuple[str, str]:
    """Returns (clickhouse_subquery, datafusion_subquery) with identical synthetic rows."""
    ch_parts, df_parts = [], []
    words = ["alpha", "beta", "gamma", "delta", "omega"]
    for i in range(n):
        g = rng.choice(["A", "B", "C", None])
        x = None if rng.random() < 0.15 else rng.randint(-50, 100)
        y = None if rng.random() < 0.15 else round(rng.uniform(-20.0, 80.0), 2)
        k = None if rng.random() < 0.15 else rng.randint(1, 1000)
        s = None if rng.random() < 0.15 else rng.choice(words)
        yr = rng.randint(2020, 2026)
        mo = rng.randint(1, 12)
        dy = rng.randint(1, 28)
        if mo == 1 and rng.random() < 0.3:
            dy = 31
        d = f"{yr:04d}-{mo:02d}-{dy:02d}"

        ch_g = "CAST(NULL AS Nullable(String))" if g is None else f"CAST('{g}' AS Nullable(String))"
        ch_x = "CAST(NULL AS Nullable(Int64))" if x is None else f"CAST({x} AS Nullable(Int64))"
        ch_y = "CAST(NULL AS Nullable(Float64))" if y is None else f"CAST({y} AS Nullable(Float64))"
        ch_k = "CAST(NULL AS Nullable(Int64))" if k is None else f"CAST({k} AS Nullable(Int64))"
        ch_s = "CAST(NULL AS Nullable(String))" if s is None else f"CAST('{s}' AS Nullable(String))"
        ch_parts.append(f"SELECT {ch_g} AS g, {ch_x} AS x, {ch_y} AS y, {ch_k} AS k, {ch_s} AS s, toDate32('{d}') AS d")

        df_g = "CAST(NULL AS VARCHAR)" if g is None else f"'{g}'"
        df_x = "CAST(NULL AS BIGINT)" if x is None else f"CAST({x} AS BIGINT)"
        df_y = "CAST(NULL AS DOUBLE)" if y is None else f"CAST({y} AS DOUBLE)"
        df_k = "CAST(NULL AS BIGINT)" if k is None else f"CAST({k} AS BIGINT)"
        df_s = "CAST(NULL AS VARCHAR)" if s is None else f"'{s}'"
        df_parts.append(f"SELECT {df_g} AS g, {df_x} AS x, {df_y} AS y, {df_k} AS k, {df_s} AS s, DATE '{d}' AS d")
    return " UNION ALL ".join(ch_parts), " UNION ALL ".join(df_parts)


def make_queries(rng: random.Random, count: int) -> list[tuple[str, str]]:
    """Returns list of (name, sql) pairs runnable identically on ClickHouse and SpeedyDB."""
    fixed = [
        ("sumIf_match", "SELECT sumIf(x, x > 0) FROM ({SRC}) t"),
        ("sumIf_empty", "SELECT sumIf(x, x > 9999) FROM ({SRC}) t"),
        ("sumIf_lit_empty", "SELECT sumIf(1, x > 9999) FROM ({SRC}) t"),
        ("countIf_match", "SELECT countIf(x >= 10) FROM ({SRC}) t"),
        ("countIf_empty", "SELECT countIf(x > 9999) FROM ({SRC}) t"),
        ("avgIf_match", "SELECT avgIf(y, x > 0) FROM ({SRC}) t"),
        ("avgIf_empty", "SELECT avgIf(y, x > 9999) FROM ({SRC}) t"),
        ("minIf_maxIf", "SELECT minIf(x, x > 0), maxIf(x, x < 50) FROM ({SRC}) t"),
        ("argMax_argMin_unique", "SELECT argMax(s, k + 0.001 * COALESCE(x, 0)), argMin(s, k + 0.001 * COALESCE(x, 0)) FROM ({SRC}) t WHERE s IS NOT NULL AND k IS NOT NULL"),
        ("uniqExact_x", "SELECT uniqExact(x) FROM ({SRC}) t"),
        ("uniqExactIf", "SELECT uniqExactIf(s, x > 0) FROM ({SRC}) t"),
        ("median_y", "SELECT median(y) FROM ({SRC}) t"),
        ("quantile_25", "SELECT quantileExact(0.25)(y) FROM ({SRC}) t"),
        ("quantile_90", "SELECT quantile(0.9)(y) FROM ({SRC}) t"),
        ("toYear_Month_Day", "SELECT SUM(toYear(d)), SUM(toMonth(d)), SUM(toDayOfMonth(d)) FROM ({SRC}) t"),
        ("toStartOfMonth", "SELECT CAST(MIN(toStartOfMonth(d)) AS VARCHAR), CAST(MAX(toStartOfMonth(d)) AS VARCHAR) FROM ({SRC}) t"),
        ("toStartOfYear", "SELECT CAST(MIN(toStartOfYear(d)) AS VARCHAR), CAST(MAX(toStartOfYear(d)) AS VARCHAR) FROM ({SRC}) t"),
        ("addMonths_pos", "SELECT CAST(MIN(addMonths(d, 1)) AS VARCHAR), CAST(MAX(addMonths(d, 1)) AS VARCHAR) FROM ({SRC}) t"),
        ("addMonths_neg", "SELECT CAST(MIN(addMonths(d, -1)) AS VARCHAR), CAST(MAX(addMonths(d, -1)) AS VARCHAR) FROM ({SRC}) t"),
        ("addYears", "SELECT CAST(MIN(addYears(d, 2)) AS VARCHAR) FROM ({SRC}) t"),
        ("addDays", "SELECT CAST(MIN(addDays(d, 10)) AS VARCHAR) FROM ({SRC}) t"),
        ("match_re", "SELECT countIf(match(s, 'a$')) FROM ({SRC}) t"),
        ("match_prefix", "SELECT countIf(match(s, '^al|^om')) FROM ({SRC}) t"),
        ("multiIf", "SELECT SUM(multiIf(x < 0, -1, x < 50, 1, 2)) FROM ({SRC}) t"),
        ("if_ternary", "SELECT SUM(if(x > 0, x, 0)) FROM ({SRC}) t"),
        ("has_arr", "SELECT countIf(has(['alpha', 'omega'], s)) FROM ({SRC}) t"),
        ("hasAny_arr", "SELECT countIf(hasAny(['alpha', 'omega'], ['beta', s])) FROM ({SRC}) t WHERE s IS NOT NULL"),
        ("argMaxIf", "SELECT argMaxIf(s, k + 0.001 * COALESCE(x, 0), x > 0) FROM ({SRC}) t WHERE s IS NOT NULL AND k IS NOT NULL"),
        ("argMinIf", "SELECT argMinIf(s, k + 0.001 * COALESCE(x, 0), x > 0) FROM ({SRC}) t WHERE s IS NOT NULL AND k IS NOT NULL"),
        ("any_nonnull", "SELECT countIf(isNotNull(s)), countIf(isNull(s)) FROM ({SRC}) t"),
        ("toString_x", "SELECT MIN(toString(x)), MAX(toString(x)) FROM ({SRC}) t WHERE x IS NOT NULL"),
        ("position_cs", "SELECT SUM(position(s, 'a')) FROM ({SRC}) t WHERE s IS NOT NULL"),
        ("position_ci", "SELECT SUM(positionCaseInsensitive(s, 'AL')) FROM ({SRC}) t WHERE s IS NOT NULL"),
        ("splitByChar", "SELECT SUM(CASE WHEN has(splitByChar('-', 'a-b-c'), 'b') THEN 1 ELSE 0 END) FROM ({SRC}) t"),
        ("replaceAll", "SELECT countIf(replaceAll(s, 'a', 'z') <> s) FROM ({SRC}) t WHERE s IS NOT NULL"),
        ("replaceRegexpAll", "SELECT countIf(replaceRegexpAll(s, '[aeiou]', '_') <> s) FROM ({SRC}) t WHERE s IS NOT NULL"),
        ("ifNull", "SELECT SUM(ifNull(x, 0)) FROM ({SRC}) t"),
        ("empty_notEmpty", "SELECT countIf(empty(s)), countIf(notEmpty(s)) FROM ({SRC}) t WHERE s IS NOT NULL"),
        ("dateDiff_day", "SELECT dateDiff('day', toDate32('2025-01-01'), toDate32('2025-03-01')) FROM ({SRC}) t LIMIT 1"),
        ("dateDiff_month", "SELECT dateDiff('month', toDate32('2024-02-10'), toDate32('2025-07-01')) FROM ({SRC}) t LIMIT 1"),
        ("dateDiff_year", "SELECT dateDiff('year', toDate32('2020-01-01'), toDate32('2026-12-31')) FROM ({SRC}) t LIMIT 1"),
        ("casts_int", "SELECT SUM(toUInt16(10) + toUInt8(2) + toInt64(3)) FROM ({SRC}) t LIMIT 1"),
        ("groupUniqArray_len", "SELECT uniqExact(g) FROM ({SRC}) t"),
        ("interval_add", "SELECT CAST(toDate32('2025-01-01') + toIntervalDay(10) AS VARCHAR) FROM ({SRC}) t LIMIT 1"),
    ]
    out = list(fixed)
    while len(out) < count:
        thr = rng.randint(-20, 60)
        dm = rng.randint(-15, 15)
        kind = rng.choice(["sumIf", "countIf", "avgIf", "uniqExactIf", "addMonths", "multiIf", "median", "match"])
        if kind == "sumIf":
            out.append((f"rand_sumIf_{len(out)}", f"SELECT sumIf(x, x > {thr}) FROM ({{SRC}}) t"))
        elif kind == "countIf":
            out.append((f"rand_countIf_{len(out)}", f"SELECT countIf(y > {thr}) FROM ({{SRC}}) t"))
        elif kind == "avgIf":
            out.append((f"rand_avgIf_{len(out)}", f"SELECT avgIf(y, x >= {thr}) FROM ({{SRC}}) t"))
        elif kind == "uniqExactIf":
            out.append((f"rand_uqIf_{len(out)}", f"SELECT uniqExactIf(x, x > {thr}) FROM ({{SRC}}) t"))
        elif kind == "addMonths":
            out.append((f"rand_addM_{len(out)}", f"SELECT CAST(MIN(addMonths(d, {dm})) AS VARCHAR) FROM ({{SRC}}) t"))
        elif kind == "multiIf":
            out.append((f"rand_multiIf_{len(out)}", f"SELECT SUM(multiIf(x < {thr}, 1, x < {thr + 20}, 2, 3)) FROM ({{SRC}}) t"))
        elif kind == "median":
            out.append((f"rand_med_{len(out)}", f"SELECT median(x) FROM ({{SRC}}) t WHERE x > {thr}"))
        elif kind == "match":
            pat = rng.choice(["^a", "a$", "el", "ga", "x"])
            out.append((f"rand_match_{len(out)}", f"SELECT countIf(match(s, '{pat}')) FROM ({{SRC}}) t"))
    return out[:count]


def equal(a, b) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    if isinstance(a, bool):
        a = int(a)
    if isinstance(b, bool):
        b = int(b)
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return math.isclose(float(a), float(b), rel_tol=1e-6, abs_tol=1e-6)
    return str(a) == str(b)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--queries", type=int, default=40)
    ap.add_argument("--rows", type=int, default=40)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--distro", required=True, help="the WSL distro whose ClickHouse answers the queries")
    ap.add_argument("--port", type=int, default=8123)
    ap.add_argument("--bin", default="/target/fast/release/speedydb")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    ch_src, df_src = ch_inline_rows(rng, args.rows)
    qs = make_queries(rng, args.queries)

    # Query ClickHouse read-only in one WSL call
    ch_sqls = [sql.replace("{SRC}", ch_src) + " FORMAT JSONCompact" for _, sql in qs]
    helper = r'''
import json, os, socket, sys, time, urllib.request
for _ in range(25):
    try:
        with socket.create_connection(("127.0.0.1", int(os.environ["CH_PORT"])), timeout=1): break
    except OSError: time.sleep(1)
sqls = json.loads(sys.stdin.read())
out = []
for s in sqls:
    req = urllib.request.Request(
        f"http://127.0.0.1:{os.environ['CH_PORT']}/?readonly=1",
        data=s.encode("utf-8"),
        headers={"X-ClickHouse-User": os.environ.get("CH_USER", "default"), "X-ClickHouse-Key": os.environ.get("CH_PASSWORD", "")},
    )
    try:
        obj = json.loads(urllib.request.urlopen(req, timeout=30).read().decode("utf-8"))
        out.append({"ok": True, "row": obj["data"][0] if obj["data"] else []})
    except Exception as e:
        out.append({"ok": False, "err": str(e)[:200]})
print(json.dumps(out))
'''
    env = os.environ.copy()
    env["CH_PORT"] = str(args.port)
    env["WSLENV"] = (env.get("WSLENV", "") + ":CH_PORT:CH_USER:CH_PASSWORD").lstrip(":")
    ch_proc = subprocess.run(
        ["wsl", "-d", args.distro, "--", "python3", "-c", helper],
        input=json.dumps(ch_sqls), capture_output=True, text=True, env=env, timeout=180,
    )
    if ch_proc.returncode != 0:
        sys.exit(f"CH failed: {ch_proc.stderr}")
    ch_res = json.loads(ch_proc.stdout.strip().splitlines()[-1])

    # Query SpeedyDB inside Docker via sql-batch
    df_sqls = [sql.replace("{SRC}", df_src) for _, sql in qs]
    sp_proc = subprocess.run(
        ["docker", "run", "--rm", "-i", "-v", "speedydb-target:/target", "speedydb-test:vortex",
         args.bin, "sql-batch", "-", "--repeat", "1"],
        input="\n".join(df_sqls) + "\n", capture_output=True, text=True, timeout=180,
    )
    sp_lines = [json.loads(l) for l in sp_proc.stdout.splitlines() if l.strip().startswith("{")]
    assert len(sp_lines) == len(qs), f"expected {len(qs)} lines, got {len(sp_lines)}: {sp_proc.stderr}"

    passed = failed = 0
    for (name, _), c, s in zip(qs, ch_res, sp_lines):
        if not c["ok"]:
            print(f"SKIP {name}: CH error {c['err']}")
            continue
        if s.get("error"):
            failed += 1
            print(f"FAIL {name}: SpeedyDB error: {s['error'][:200]}")
            continue
        srow = s["rows"][0] if s.get("rows") else []
        crow = c["row"]
        ok = len(srow) == len(crow) and all(equal(a, b) for a, b in zip(crow, srow))
        if ok:
            passed += 1
        else:
            failed += 1
            print(f"DIFF {name}: CH={crow}  SpeedyDB={srow}")
    print(f"SUMMARY: {passed} passed, {failed} failed (of {len(qs)} queries, seed={args.seed})")
    raise SystemExit(bool(failed))


if __name__ == "__main__":
    main()
