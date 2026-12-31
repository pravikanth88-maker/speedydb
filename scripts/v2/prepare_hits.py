# The ClickBench table in ClickBench's sort order: a DuckDB file, SpeedyDB parts without text
# codes (what V1 reads), with them, and in SpeedyDB's own format SPB. Finished ones are kept.
import duckdb, os, subprocess, sys, time
KEY = '"CounterID", "EventDate", "UserID", "EventTime", "WatchID"'
P, DB, V1, V2, S = '/work/parquet/hits.parquet', '/work/hits_sorted.duckdb', '/work/hits_vx_sorted', '/work/hits_codes', '/work/hits_spb'
BIN = '/target/live/release/speedydb'
def run(*a, **e):
    t = time.time(); r = subprocess.run(a, env={**os.environ, **e})
    if r.returncode: sys.exit(f'failed: {a}')
    print(f'{time.time() - t:.0f} s', flush=True)
if not os.path.exists(DB):
    print('sorting in DuckDB', flush=True)
    tmp = DB + '.new'
    if os.path.exists(tmp): os.remove(tmp)
    c = duckdb.connect(tmp)
    c.execute("SET memory_limit='8GB'; SET temp_directory='/work/tmp_sort'")
    # the column types ClickBench gives DuckDB
    c.execute(f"""CREATE TABLE hits AS SELECT * REPLACE (make_date("EventDate") AS "EventDate")
      FROM read_parquet('{P}', binary_as_string=True) ORDER BY {KEY}""")
    c.close(); os.rename(tmp, DB)
if not os.path.exists(V1 + '/_sort_key'):
    print('importing without codes', flush=True)
    subprocess.run(['rm', '-rf', V1])
    run('python3', '/src/bench/clickbench.py', '--bin', BIN, '--vortex', V1, '--parquet', P, '--import', '--order-by', KEY, '--only', '1', '--no-explain', '--out', '/tmp/import.json',
        SPEEDYDB_IMPORT_MEMORY_MB='8192', SPEEDYDB_IMPORT_PARTITIONS='4', SPEEDYDB_IMPORT_CODES='off', SPEEDYDB_IMPORT_FORMAT='vortex')
if not os.path.exists(V2 + '/_text_codes'):
    print('adding text codes', flush=True)
    subprocess.run(['rm', '-rf', V2])
    run(BIN, 'import', V1, V2, '--format', 'vortex')
if not os.path.exists(S + '/_text_codes'):
    print('importing in SPB', flush=True)
    subprocess.run(['rm', '-rf', S])
    run(BIN, 'import', V1, S, '--format', 'spb')
for d in (V1, V2, S): subprocess.run(['du', '-sh', d])
