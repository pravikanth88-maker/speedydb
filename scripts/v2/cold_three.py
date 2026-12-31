# Cold first runs on SpeedyDB (SPB), ClickHouse and DuckDB, taking turns on each query (twice each,
# best kept). Each engine has its table open first (SpeedyDB and DuckDB: a fresh process that has run
# SELECT 1; ClickHouse: its running server, with its mark, uncompressed and query-condition caches
# dropped), then the OS page cache is dropped and the query runs once. Needs --privileged.
#   CH_URL=.. CH_USER=.. CH_PASSWORD=.. python3 scripts/v2/cold_three.py <speedydb> <spb table> <duckdb file> <out.json>
import json, math, os, subprocess, sys, time
sys.path.insert(0, '/src/bench')
from ch_client import ClickHouse
B, SPB, DDB, out = sys.argv[1:5]
QD = '/src/bench/queries/clickbench/'
def lines(f): return [l for l in open(QD + f, encoding='utf-8').read().splitlines() if l.strip()]
Q = {'spb': lines('datafusion.sql'), 'clickhouse': lines('clickhouse.sql'), 'duckdb': lines('duckdb.sql')}
ch = ClickHouse(os.environ['CH_URL'], os.environ['CH_USER'], os.environ['CH_PASSWORD'])
NOCACHE = 'use_query_condition_cache=0'
DUCK = r'''
import duckdb, sys, time
c = duckdb.connect(sys.argv[1], read_only=True); c.execute("SET enable_progress_bar = false"); c.execute("CREATE TEMP MACRO toDateTime(t) AS epoch_ms(t * 1000)"); c.execute("SELECT 1").fetchall(); print("ready", flush=True)
q = sys.stdin.readline(); t = time.perf_counter()
try: c.execute(q).fetchall(); print((time.perf_counter() - t) * 1e3, flush=True)
except Exception as e: print("error " + str(e)[:200], flush=True)
'''
def drop():
    os.sync(); open('/proc/sys/vm/drop_caches', 'w').write('3\n')
def run(engine, q):
    sql = Q[engine][q - 1].rstrip().rstrip(';')
    if engine == 'spb':
        p = subprocess.Popen([B, 'sql-batch', '-', '--table', f'hits={SPB}', '--repeat', '1'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        p.stdin.write('SELECT 1\n'); p.stdin.flush(); p.stdout.readline()
        drop(); p.stdin.write(sql + '\n'); p.stdin.flush(); r = json.loads(p.stdout.readline()); p.stdin.close(); p.wait()
        return r.get('ms'), r.get('error')
    if engine == 'duckdb':
        p = subprocess.Popen(['python3', '-c', DUCK, DDB], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        p.stdout.readline(); drop(); p.stdin.write(sql + '\n'); p.stdin.flush(); r = p.stdout.readline().strip(); rc = p.wait()
        if not r: return None, f'duckdb exited with {rc}'
        return (None, r) if r.startswith('error') else (float(r), None)
    for c in ('MARK CACHE', 'UNCOMPRESSED CACHE', 'QUERY CONDITION CACHE', 'PAGE CACHE', 'MMAP CACHE'):
        try: ch.query(f'SYSTEM DROP {c}', fmt=False)
        except Exception: pass
    drop()
    try: return ch.query(sql, settings=NOCACHE)['statistics']['elapsed'] * 1e3, None
    except Exception as e: return None, str(e)[:200]
engines = ['spb', 'clickhouse', 'duckdb']
res = {e: {} for e in engines}
for q in [int(x) for x in os.environ.get('QUERIES', ','.join(map(str, range(1, 44)))).split(',')]:
    order = engines[q % 3:] + engines[:q % 3]
    for e in order + order[::-1]:
        ms, err = run(e, q)
        res[e].setdefault(q, []).append({'ms': ms, 'error': err})
    best = {e: min((x['ms'] for x in res[e][q] if x['ms'] is not None), default=None) for e in engines}
    print(f'Q{q:<3}', '  '.join(f'{e}: {best[e]:9.0f} ms' if best[e] is not None else f'{e}: error' for e in engines), flush=True)
if os.environ.get('MERGE') and os.path.exists(out):
    old = json.load(open(out)); [old[e].update({str(q): v for q, v in res[e].items()}) for e in engines]
    res = {e: {int(q): v for q, v in old[e].items()} for e in engines}
json.dump(res, open(out, 'w'), indent=1)
ok = [q for q in res['spb'] if all(any(x['ms'] is not None for x in res[e][q]) for e in engines)]
b = lambda e, q: min(x['ms'] for x in res[e][q] if x['ms'] is not None)
g = lambda e: math.exp(sum(math.log(max(b(e, q), 0.05)) for q in ok) / len(ok))
print(f'queries all three ran: {len(ok)} of {len(res["spb"])}')
for e in engines: print(f'{e} geomean of best cold run {g(e):.1f} ms, fastest on', sum(min(engines, key=lambda x: b(x, q)) == e for q in ok))
