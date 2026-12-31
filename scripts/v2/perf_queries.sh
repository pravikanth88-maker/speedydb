#!/bin/bash
# CPU profile of ClickBench queries with Linux perf: where each query's CPU time goes, by function.
# Our own operators report nothing to EXPLAIN, so this is the way to see inside them.
#
#   docker run --rm --privileged -v "$(pwd -W)":/src -v speedydb-target:/target -v speedydb-bench:/work \
#     -w /src speedydb-test:perf bash scripts/v2/perf_queries.sh BIN TABLE OUTDIR 9,10,26
#
# (image speedydb-test:perf = speedydb-test:vortex plus Debian's linux-perf.) For each query: one
# warm-up run, then `perf record` over 3 more runs (REPEAT=n for more); OUTDIR/qNN.txt gets the top functions by
# self time and the time of each run.
set -uo pipefail
BIN=$1; TABLE=$2; OUT=$3; QS=$4
mkdir -p "$OUT"
for q in ${QS//,/ }; do
  sed -n "${q}p" bench/queries/clickbench/datafusion.sql > /tmp/q.sql
  "$BIN" sql-batch - --table hits="$TABLE" --repeat 1 < /tmp/q.sql > /dev/null 2>&1
  perf record -q -F 1999 -o /tmp/perf.data -- "$BIN" sql-batch - --table hits="$TABLE" --repeat ${REPEAT:-3} < /tmp/q.sql > /tmp/out.json 2>/dev/null
  {
    echo "-- Q$q: $(cat /tmp/q.sql)"
    echo "-- runs (ms): $(grep -o '"ms":[0-9.]*' /tmp/out.json | cut -d: -f2 | tr '\n' ' ')"
    perf report -i /tmp/perf.data --no-children --sort symbol --percent-limit 0.7 --stdio 2>/dev/null | grep -v '^#' | grep -v '^$' | head -40
  } > "$OUT/q$(printf %02d "$q").txt"
  echo "Q$q: $(sed -n 2p "$OUT/q$(printf %02d "$q").txt")"
done
