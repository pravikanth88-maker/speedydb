cd "$(dirname "$0")/.."; T=$(cygpath "$TEMP"); export SPEEDYDB_BIN=$(cd ../.. && pwd -W)/target/a1/debug/speedydb.exe
(timeout 100 python programs/run.py ef sp > $T/ef 2>&1) & (timeout 100 python programs/run.py sa.py sp > $T/sa 2>&1) & (timeout 100 python programs/run.py dj.py sp > $T/dj 2>&1) & (timeout 100 python compare_pg.py > $T/cmp 2>&1) & wait
grep -v "^  ok\|Deprec\|assert c.scal" $T/sa | cut -c1-${1:-420}; grep -v "^  ok" $T/dj | cut -c1-${1:-420}; tail -1 $T/cmp
grep -v "^  ok" $T/ef | cut -c1-${1:-420}
timeout 100 python programs/run.py hib sp 2>/dev/null | grep -v "^  ok" | cut -c1-${1:-420}
