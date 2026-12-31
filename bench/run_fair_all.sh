#!/usr/bin/env bash
# Real-data dashboard benchmarks: the same SQL through SpeedyDB and DuckDB (bench/fair_sql.py).
# Run inside the speedydb-test image with data/raw mounted, e.g.:
#   docker run --rm -v "$PWD:/src" -v speedydb-target:/target -v speedydb-bench:/work \
#     speedydb-test bash bench/run_fair_all.sh <machine-name> [datasets...]
set -euo pipefail
cd "$(dirname "$0")/.."
MACHINE="${1:-$(hostname)}"; shift || true
DATASETS=("${@:-nyc_taxi ghcn bls hits}")
read -r -a DATASETS <<< "${DATASETS[*]}"
export DATA_DIR="${WORK:-/work}" OUT_DIR="bench_results/fair_sql" RUNS="${RUNS:-9}"
mkdir -p "$DATA_DIR" "$OUT_DIR"
cargo build --release
for key in "${DATASETS[@]}"; do
  if [[ ! -f "$DATA_DIR/${key}_M.spdb" || ! -f "$DATA_DIR/${key}_M.duckdb" ]]; then
    echo "== import $key =="
    python tools/import_dataset.py --dataset "$key" --src "data/raw/$key" --out "$DATA_DIR/${key}_M.spdb" --temp-dir "$DATA_DIR"
  fi
done
# The same SQL through SpeedyDB (the .spdb served as a general table) and DuckDB, answers checked.
python bench/fair_sql.py --bin "${CARGO_TARGET_DIR:-target}/release/speedydb" --data "$DATA_DIR" --machine "$MACHINE" \
  --datasets "$(IFS=,; echo "${DATASETS[*]}")" --runs "$RUNS" --out "$OUT_DIR"
