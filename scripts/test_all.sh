#!/usr/bin/env bash
# Full SpeedyDB test suite. Used by docker/Dockerfile.test.
set -euo pipefail
cd "$(dirname "$0")/.."
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/tmp}"

echo "== cargo test =="
cargo test --release

echo "== cargo build --release =="
cargo build --release

echo "== pytest (core, shader sync, differential and SQL fuzz vs DuckDB) =="
python -m pytest -q tests

echo "== general tables (server SIGKILLed during /t/<name>/ingest; folds and merges) =="
python tests/gtable_crash_test.py --iters "${SPEEDYDB_CRASH_ITERS:-20}"

echo "== default table of a .spdb (server SIGKILLed during /ingest; acknowledged batches survive, SQL sees them) =="
python tests/live_crash_test.py --iters "${SPEEDYDB_LIVE_CRASH_ITERS:-15}"
python tests/live_crash_test.py --iters 5 --scale 100
