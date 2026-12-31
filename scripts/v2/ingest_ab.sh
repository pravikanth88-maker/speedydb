#!/bin/bash
# Live ingest with SPB parts against Vortex parts, taking turns (this disk's fsync times swing).
# Usage: bash scripts/v2/ingest_ab.sh [outdir] [rows] [pairs]
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
SRC=$(pwd -W 2>/dev/null || pwd)
OUT=${1:-bench_results/v2/$(hostname)/s4/ingest}; ROWS=${2:-20000000}; PAIRS=${3:-2}; mkdir -p "$OUT"
for i in $(seq 1 "$PAIRS"); do
  for fmt in spb vortex; do
    docker run --rm -v "$SRC":/src -v speedydb-target:/target -v speedydb-bench:/work -w /src -e SPEEDYDB_BIN=/target/live/release/speedydb -e SPEEDYDB_SETTINGS=off -e SPEEDYDB_PART_FORMAT=$fmt speedydb-test:dbg \
      python3 bench/gtable_ingest_compare.py --modes speedydb --speedydb-format arrow --rows "$ROWS" --out "$OUT/${fmt}_$i.json" > "$OUT/${fmt}_$i.log" 2>&1
    python -c "import json,sys; r=json.load(open(sys.argv[1]))['runs'][0]; print(sys.argv[2], r['rows_per_s'], 'rows/s, p99', r['insert_p99_ms'], 'ms, folds', r.get('folds'), 'merges', r.get('merges'), 'disk', r.get('disk_bytes'), 'answers', r.get('answers'))" "$OUT/${fmt}_$i.json" "$fmt $i" 2>&1 | tail -1
  done
done
