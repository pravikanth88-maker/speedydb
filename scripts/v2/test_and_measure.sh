#!/bin/bash
# tests:   all suites, side by side. measure: V2 against V1, then against DuckDB (run it alone,
# plugged in). spb: SPB against V2 on Vortex and DuckDB, warm, then cold first runs (the
# Vortex retire bar, docs/PLAN_PHASE2_STORAGE.md). Results go to bench_results/v2/<computer name>/.
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
SRC=$(pwd -W 2>/dev/null || pwd)
OUT=bench_results/v2/$(hostname); mkdir -p "$OUT"
# SPEEDYDB_SETTINGS (a path inside the container, e.g. /work/tuned/settings.conf from `speedydb tune`)
# is passed through to measure; unset, the engine looks in the container's home and finds nothing.
D=(docker run --rm -v "$SRC":/src -v speedydb-target:/target -v speedydb-cargo:/usr/local/cargo/registry -v speedydb-bench:/work -w /src -e SPEEDYDB_BIN=/target/live/release/speedydb -e SPEEDYDB_SETTINGS)
what=${1:-tests}
"${D[@]}" -e CARGO_TARGET_DIR=/target/live speedydb-test:vortex cargo build --release 2>&1 | tail -1
if [ "$what" = tests ]; then
  bad=0; pids=()
  t() { n=$1; shift; "${D[@]}" --tmpfs /full:size=48m -e SPEEDYDB_FUZZ_QUERIES=2000 -e SPEEDYDB_SETTINGS=off speedydb-test:dbg "$@" > "$OUT/test_$n.log" 2>&1; r=$?; echo "$n: exit $r: $(grep -E "passed|failed|PASS|FAIL" "$OUT/test_$n.log" | tail -1)"; return $r; }
  t unit bash -c "CARGO_TARGET_DIR=/target/fast CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 CARGO_PROFILE_RELEASE_OPT_LEVEL=2 cargo test --release -- --test-threads 4" & pids+=($!)
  t pytest python3 -m pytest -q -p no:cacheprovider tests & pids+=($!)
  t kill20 python3 tests/gtable_crash_test.py --iters 20 & pids+=($!)
  t kill8x100 python3 tests/gtable_crash_test.py --iters 8 --scale 100 & pids+=($!)
  for p in "${pids[@]}"; do wait $p || bad=1; done
  # alone: its waits (30 s) are too short beside the others
  t fault python3 tests/fault_test.py --full-dir /full || bad=1
  exit $bad
fi
if [ "$what" = spb ]; then
  "${D[@]}" speedydb-test:vortex python3 scripts/v2/prepare_hits.py || exit 1
  bash scripts/v2/fair_run.sh "$OUT/spb_warm" | tee "$OUT/spb_warm.txt"
  # cold: a fresh process per query, page cache dropped (needs --privileged), taking turns
  "${D[@]}" --privileged speedydb-test:vortex python3 scripts/v2/cold_pair.py /target/live/release/speedydb /src/$OUT/spb_cold.json spb=/work/hits_spb vortex=/work/hits_codes | tee "$OUT/spb_cold.txt"
  exit 0
fi
# Windows: a scheduled defrag of the data disk makes reads and fsync many times slower
if command -v powershell.exe >/dev/null && powershell.exe -NoProfile -Command "(Get-ScheduledTask -TaskPath '\\Microsoft\\Windows\\Defrag\\').State" 2>/dev/null | grep -q Running; then
  echo "WARNING: Windows defrag is running; timings will be off. Wait for it, or stop it in Optimize Drives." | tee "$OUT/WARNING_defrag.txt"
fi
"${D[@]}" speedydb-test:vortex bash -c 'echo "# SPEEDYDB_SETTINGS=${SPEEDYDB_SETTINGS:-unset}"; [ -f "${SPEEDYDB_SETTINGS:-/nonexistent}" ] && cat "$SPEEDYDB_SETTINGS" || echo "# defaults"' > "$OUT/settings_used.conf"
"${D[@]}" speedydb-test:vortex python3 scripts/v2/compare_builds.py 3 | tee "$OUT/v1_v2.txt"
# in halves: DuckDB and SpeedyDB together need the memory
for half in a b; do
  [ $half = a ] && Q=$(seq -s, 1 32) || Q=$(seq -s, 33 43)
  "${D[@]}" speedydb-test:vortex python3 bench/clickbench.py --bin /target/live/release/speedydb --vortex /work/hits_codes --parquet /work/parquet/hits.parquet --duckdb-sorted-db /work/hits_sorted.duckdb --only $Q --no-explain --out "$OUT/duckdb_$half.json"
done
