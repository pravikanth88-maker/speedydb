# ea.sh <set> <query no.> : EXPLAIN ANALYZE; env passes switches
D=/work/$1; T=""; for f in $D/spb/*.done; do t=$(basename $f .done); T="$T --table $t=$D/spb/$t"; done
q=$(sed -n "$2p" $D/queries.sql)
printf '%s\n%s\nEXPLAIN ANALYZE %s\n' "$q" "$q" "$q" | ${BIN:-/target/step9_trials/speedydb} sql-batch - $T 2>/dev/null | tail -1 | python3 -c 'import json,sys; r=json.loads(sys.stdin.readline()); print(r.get("ms"), r.get("error","")); [print("\n".join(l[:int(__import__("os").environ.get("W","420"))] for l in str(list(x.values())[-1] if isinstance(x,dict) else x[-1]).split("\n"))) for x in r.get("rows",[])]'
