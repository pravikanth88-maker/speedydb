#!/usr/bin/env bash
# SPB against Vortex under the same conditions, then SPB against DuckDB (answers and DuckDB's
# times). Each format runs without DuckDB in between, taking turns by half, so neither's pages
# are pushed out by the other engine. Then compare_spb.py prints both views.
#   bash scripts/v2/fair_run.sh <outdir> [binary] [SPB table, default /work/hits_spb]
set -euo pipefail
export MSYS_NO_PATHCONV=1
O=${1:?outdir}; B=${2:-/target/live/release/speedydb}; S=${3:-/work/hits_spb}
P="$(pwd -W 2>/dev/null || pwd)"
mkdir -p "$O"
run() { docker run --rm -v "$P":/src -v speedydb-target:/target -v speedydb-bench:/work -w /src speedydb-test:vortex python3 bench/clickbench.py --bin "$B" --parquet /work/parquet/hits.parquet --no-explain "$@"; }
A=$(seq -s, 1 21); Z=$(seq -s, 22 43)
# The program's own pages read in once, so the first format to run does not pay for them
docker run --rm -v speedydb-target:/target speedydb-test:vortex bash -c "cat $B > /dev/null"
alone() { run --vortex "$2" --skip-duckdb --only "$3" --out "/src/$O/${1}_alone_$4.json" > "$O/${1}_alone_$4.log" 2>&1; }
# taking turns, and which goes first changes with the half (the first of a half reads what the
# other format's run pushed out of the cache)
alone spb $S "$A" a; alone vortex /work/hits_codes "$A" a
alone vortex /work/hits_codes "$Z" b; alone spb $S "$Z" b
for h in a:$A b:$Z; do
  n=${h%%:*}; q=${h#*:}
  run --vortex $S --duckdb-sorted-db /work/hits_sorted.duckdb --only "$q" --out "/src/$O/spb_duckdb_$n.json" > "$O/spb_duckdb_$n.log" 2>&1
done
# vortex.json for the classic view: Vortex alone's results, both halves
docker run --rm -v "$P":/src -w /src speedydb-test:vortex python3 -c '
import json, sys
from pathlib import Path
d = Path(sys.argv[1]); rs = []
for h in "ab":
    rs += json.loads((d / f"vortex_alone_{h}.json").read_text())["results"]
(d / "vortex.json").write_text(json.dumps({"results": rs}))' "$O"
docker run --rm -v "$P":/src -w /src speedydb-test:vortex python3 scripts/v2/compare_spb.py "$O" > "$O/compare.txt" 2>&1
tail -12 "$O/compare.txt"
