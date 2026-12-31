# Cold first runs, two or more arms taking turns on each query (twice each): fresh process, page cache dropped.
# An arm is name=table[,ENV=value...] (switches for that arm only); the first two are compared.
import subprocess, json, os, sys, math
B, out, arms = sys.argv[1], sys.argv[2], [a.split('=', 1) for a in sys.argv[3:]]
settings = {n: dict(kv.split('=', 1) for kv in t.split(',')[1:]) for n, t in arms}
arms = [(n, t.split(',')[0]) for n, t in arms]
Q = open('/src/bench/queries/clickbench/datafusion.sql').read().splitlines()
def pg(): return [int(l.split()[1]) for l in open('/proc/vmstat') if l.startswith('pgpgin ')][0]
res = {}
for q in [int(x) for x in os.environ.get('QUERIES', ','.join(map(str, range(1, 44)))).split(',')]:
    for name, table in arms + arms:
        p = subprocess.Popen([B, 'sql-batch', '-', '--table', f'hits={table}', '--repeat', '1'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env={**os.environ, **settings[name]})
        p.stdin.write('SELECT 1\n'); p.stdin.flush(); p.stdout.readline()
        os.sync(); open('/proc/sys/vm/drop_caches', 'w').write('3\n'); a = pg()
        p.stdin.write(Q[q-1] + '\n'); p.stdin.flush(); r = json.loads(p.stdout.readline())
        mb = (pg() - a) / 1024; p.stdin.close(); p.wait()
        res.setdefault(name, {}).setdefault(q, []).append({'ms': r.get('ms'), 'mb': round(mb, 1), 'error': r.get('error')})
    print(f'Q{q:<3}', '  '.join(f"{n}: {min(x['ms'] for x in res[n][q]):8.0f} ms {min(x['mb'] for x in res[n][q]):7.0f} MB" for n, _ in arms), flush=True)
json.dump(res, open(out, 'w'), indent=1)
g = lambda v: math.exp(sum(math.log(max(x, 0.05)) for x in v) / len(v))
for n, _ in arms: print(n, 'geomean of best cold run', round(g([min(x['ms'] for x in res[n][q]) for q in res[n]]), 1), 'ms')
a, b = arms[0][0], arms[1][0]
print(f'{a} faster on', sum(min(x['ms'] for x in res[a][q]) < min(x['ms'] for x in res[b][q]) for q in res[a]), 'of', len(res[a]))
print(f'{a} more than 20% slower on', [q for q in res[a] if min(x['ms'] for x in res[a][q]) > 1.2 * min(x['ms'] for x in res[b][q])])
