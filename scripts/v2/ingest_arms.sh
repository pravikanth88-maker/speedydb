#!/bin/bash
# Live ingest A/B: two or more arms taking turns (this disk's fsync times swing), each arm a
# name and the switches it sets.
# Usage: bash scripts/v2/ingest_arms.sh <outdir> <rows> <pairs> <binary> name:ENV=V[,ENV=V...] ...
# Example: bash scripts/v2/ingest_arms.sh out 20000000 3 /target/live/release/speedydb \
#            plain:SPEEDYDB_WAL_PREALLOC_MB=0 ahead:SPEEDYDB_WAL_PREALLOC_MB=64
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
SRC=$(pwd -W 2>/dev/null || pwd)
OUT=$1; ROWS=$2; PAIRS=$3; BIN=$4; shift 4
mkdir -p "$OUT"
for i in $(seq 1 "$PAIRS"); do
  for arm in "$@"; do
    name=${arm%%:*}; envs=()
    IFS=',' read -ra kv <<< "${arm#*:}"
    for e in "${kv[@]}"; do [ -n "$e" ] && envs+=(-e "$e"); done
    docker run --rm -v "$SRC":/src -v speedydb-target:/target -v speedydb-bench:/work -w /src -e SPEEDYDB_BIN="$BIN" -e SPEEDYDB_SETTINGS=off -e SPEEDYDB_PART_FORMAT=spb "${envs[@]}" speedydb-test:dbg \
      python3 bench/gtable_ingest_compare.py --modes speedydb --speedydb-format arrow --rows "$ROWS" --out "$OUT/${name}_$i.json" > "$OUT/${name}_$i.log" 2>&1
    python -c "import json,sys; r=json.load(open(sys.argv[1]))['runs'][0]; print(sys.argv[2], r['rows_per_s'], 'rows/s, p50', r.get('insert_p50_ms'), 'p99', r['insert_p99_ms'], 'ms, folds', r.get('folds'), 'merges', r.get('merges'), 'answers', r.get('answers'))" "$OUT/${name}_$i.json" "$name $i" 2>&1 | tail -1
  done
done
