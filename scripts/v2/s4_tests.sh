#!/bin/bash
# The suites with live tables writing Vortex parts, which tables with column types SPB lacks
# still use (test_and_measure.sh tests covers SPB, the default): Python tests and
# the fuzzer, crash runs side by side, then the fault suite alone (its timeouts are tight).
# Usage: bash scripts/v2/s4_tests.sh [outdir] [crash iterations]
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
SRC=$(pwd -W 2>/dev/null || pwd)
OUT=${1:-bench_results/v2/$(hostname)/s4}; ITERS=${2:-300}; mkdir -p "$OUT"
t() { n=$1; shift; docker run --rm -v "$SRC":/src -v speedydb-target:/target -v speedydb-bench:/work -w /src --tmpfs /full:size=48m -e SPEEDYDB_BIN=/target/live/release/speedydb -e SPEEDYDB_SETTINGS=off -e SPEEDYDB_PART_FORMAT=${FORMAT:-vortex} -e SPEEDYDB_FUZZ_QUERIES=2000 speedydb-test:dbg "$@" > "$OUT/$n.log" 2>&1; r=$?; echo "$n: exit $r: $(grep -E "passed|failed|PASS|FAIL" "$OUT/$n.log" | tail -1)"; return $r; }
bad=0; pids=()
t pytest python3 -m pytest -q -p no:cacheprovider tests & pids+=($!)
t kill20 python3 tests/gtable_crash_test.py --iters 20 --seed 21 & pids+=($!)
t kill$ITERS python3 tests/gtable_crash_test.py --iters "$ITERS" --seed 31 & pids+=($!)
t kill8x100 python3 tests/gtable_crash_test.py --iters 8 --scale 100 --seed 41 & pids+=($!)
for p in "${pids[@]}"; do wait $p || bad=1; done
t fault python3 tests/fault_test.py --full-dir /full || bad=1
exit $bad
