# all quick checks of the application tables, side by side (Git Bash on Windows). Needs a debug build:
#   CARGO_TARGET_DIR=target/a1 cargo build --offline && CARGO_TARGET_DIR=target/a1 cargo test --offline --no-run
cd "$(dirname "$0")/../.."; T=$(cygpath "$TEMP"); A=$(pwd -W)/target/a1/debug; export SPEEDYDB_BIN=$A/speedydb.exe
U=$(ls -t $A/deps/speedydb-*.exe | head -1)
p() { n=$1; shift; timeout 400 python -m pytest -q -p no:cacheprovider "$@" > $T/s_$n 2>&1; echo "$n: $(tail -1 $T/s_$n)"; }
(p programs tests/test_programs.py; p prepared tests/test_prepared.py) &
(p pgwire tests/test_pgwire.py) &
R=tests/test_rights_standby.py
(p rights $R --deselect $R::test_killed_during_a_backup --deselect $R::test_standby_takes_over --deselect $R::test_standby_does_not_skip) &
(p standby $R::test_standby_takes_over $R::test_standby_does_not_skip tests/test_standby.py) &
(p killed $R::test_killed_during_a_backup) &
(p misc tests/test_functions.py tests/test_moment.py tests/test_remote.py tests/test_mcp.py) &
(timeout 400 $U rows:: pgwire:: sql:: plpg:: copy:: --skip dash_codec_roundtrip_edge_cases > $T/s_unit 2>&1; echo "unit: $(grep 'test result' $T/s_unit)") &
wait
grep -h "^FAILED\|^ERROR\|^test .*FAILED" $T/s_* | sort -u | head -30
