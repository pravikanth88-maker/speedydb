#!/bin/bash
# One measurement round, with a progress line per step (tqdm-style): step k/N, percent of the
# expected time done, elapsed, and an ETA from each step's expected duration (seconds, from the
# laptop runs; the ETA adjusts as steps finish early or late).
#
# Inside the speedydb-test:vortex container, source mounted at /src, bench volume at /work:
#   bash /src/bench/round.sh run [step ...]   # all steps, or only the named ones
#   bash /src/bench/round.sh status           # the progress bar of the running round
#
# Results go to $OUT (default /work/round); progress to $OUT/progress.log.
set -u
OUT=${OUT:-/work/round}
B=${SPEEDYDB_BIN:-/target/live/release/speedydb}
export SPEEDYDB_BIN=$B
SRC=${SRC:-/src}

# name:expected_seconds
STEPS=(
  build:400
  kill20:30
  kill8x100:15
  dash:90
  taq:60
  ingest_csv:200
  ingest_arrow:200
  disk:30
  clickbench:500
  clickbench_sorted:2400
)

bar() { # done_s total_s width
  local d=$1 t=$2 w=${3:-30} n
  n=$(( t > 0 ? d * w / t : 0 )); (( n > w )) && n=$w
  local i out=""
  for ((i = 0; i < w; i++)); do if ((i < n)); then out+="#"; else out+="."; fi; done
  printf '%s' "$out"
}
fmt() { printf '%d:%02d' $(( $1 / 60 )) $(( $1 % 60 )); }

status() {
  [ -f "$OUT/progress.log" ] || { echo "no round in $OUT"; return; }
  # progress.log lines: "<start_epoch> <name> <expected_s> [<end_epoch>]"
  local total=0 done_exp=0 started="" now cur="" cur_start=0 cur_exp=0 k=0 n=0 late=0 s name exp end
  now=$(date +%s)
  while read -r s name exp end; do
    n=$((n + 1)); total=$((total + exp)); [ -z "$started" ] && started=$s
    if [ -n "${end:-}" ]; then
      k=$((k + 1)); done_exp=$((done_exp + exp)); late=$((late + (end - s) - exp))
    else
      cur=$name; cur_start=$s; cur_exp=$exp
    fi
  done < "$OUT/progress.log"
  local planned; planned=$(awk '{s += $3} END {print s + 0}' "$OUT/plan" 2>/dev/null)
  [ -n "$planned" ] && [ "$planned" -gt 0 ] && total=$planned
  local in_cur=0; [ -n "$cur" ] && in_cur=$(( now - cur_start < cur_exp ? now - cur_start : cur_exp ))
  local d=$((done_exp + in_cur)) el=$((now - started)) eta
  eta=$(( total - d )); (( eta < 0 )) && eta=0
  local steps_total; steps_total=$(wc -l < "$OUT/plan" 2>/dev/null || echo "$n")
  local at=$k; [ -n "$cur" ] && at=$((k + 1))
  printf '[%s] %3d%%  step %d/%d %-18s elapsed %s  eta ~%s\n' "$(bar $d $total)" $(( total > 0 ? 100 * d / total : 0 )) \
    "$at" "$steps_total" "${cur:-done}" "$(fmt $el)" "$(fmt $eta)"
}

run_step() {
  local name=$1
  case $name in
    build) (cd $SRC && CARGO_TARGET_DIR=/target/live cargo build --release 2>&1 | grep -E '^error|Finished') ;;
    kill20) (cd $SRC && python3 tests/gtable_crash_test.py --iters 20 2>&1 | tail -1) ;;
    kill8x100) (cd $SRC && python3 tests/gtable_crash_test.py --iters 8 --scale 100 2>&1 | tail -1) ;;
    dash)
      (cd /work/hits_g && rm -rf parts MANIFEST table.spec schema.arrow dict-* wal)
      (cd $SRC && python3 bench/gtable_dash_bench.py --bin $B --spdb /work/hits_M.spdb --vortex /work/hits_g --runs 5 --out $OUT/dash.json 2>&1 | grep 'OK\|FAIL\|Error' | cut -c1-200) ;;
    taq) (cd $SRC && python3 bench/taq_bench.py --bin $B --runs 5 --out $OUT/taq.json 2>&1 | tail -3) ;;
    ingest_csv) (cd $SRC && python3 bench/gtable_ingest_compare.py --modes speedydb --rows 500000000 --limit 2400 --out $OUT/ingest_csv.json 2>&1 | tail -2 | cut -c1-300) ;;
    ingest_arrow) (cd $SRC && python3 bench/gtable_ingest_compare.py --modes speedydb --rows 500000000 --limit 2400 --speedydb-format arrow --out $OUT/ingest_arrow.json 2>&1 | tail -2 | cut -c1-300) ;;
    disk) (cd $SRC && python3 bench/disk_probe.py $B 2>&1 | grep rows) ;;
    clickbench) (cd $SRC && python3 bench/clickbench.py --bin $B --vortex /work/hits_vx --parquet /work/parquet/hits.parquet --out $OUT/clickbench.json 2>&1 | tail -4) ;;
    clickbench_sorted)
      rm -rf /work/hits_vx_sorted
      (cd $SRC && SPEEDYDB_IMPORT_MEMORY_MB=8192 SPEEDYDB_IMPORT_PARTITIONS=4 python3 bench/clickbench.py --bin $B --vortex /work/hits_vx_sorted \
         --parquet /work/parquet/hits.parquet --import --order-by '"CounterID", "EventDate", "UserID", "EventTime", "WatchID"' \
         --out $OUT/clickbench_sorted.json 2>&1 | grep -E 'import|geomean|faster' | cut -c1-300) ;;
    *) echo "unknown step $name" ;;
  esac
}

case ${1:-run} in
  status) status ;;
  run)
    shift || true
    mkdir -p "$OUT"; : > "$OUT/progress.log"; : > "$OUT/plan"
    want=("$@")
    for e in "${STEPS[@]}"; do
      name=${e%%:*}
      if [ ${#want[@]} -eq 0 ] || printf '%s\n' "${want[@]}" | grep -qx "$name"; then echo "$name 0 ${e##*:}" >> "$OUT/plan"; fi
    done
    while read -r -u 3 name _ exp; do
      s=$(date +%s)
      echo "$s $name $exp" >> "$OUT/progress.log"
      status
      run_step "$name" < /dev/null 2>&1 | sed "s/^/  $name: /" | tee -a "$OUT/results.log"
      sed -i "\$ s/\$/ $(date +%s)/" "$OUT/progress.log"
    done 3< "$OUT/plan"
    status
    ;;
esac
