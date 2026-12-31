# Queries that looked slower on SPB than on Vortex: many short turns, a fresh process each, to
# tell real slowdowns from noise. Prints the median of each turn's best repeat and the spread.
#   python3 scripts/v2/slower_check.py 10,13,26 [rounds=6]     (run it alone on the machine)
# BASE=/path/to/older/speedydb: that build on SPB takes turns too, and its answers must match.
import subprocess, json, os, sys, statistics as st
B = '/target/live/release/speedydb'
ARMS = {'spb': (B, '/work/hits_spb'), 'vortex': (B, '/work/hits_codes')}
if os.environ.get('BASE'):
    ARMS['base'] = (os.environ['BASE'], '/work/hits_spb')
Q = open('/src/bench/queries/clickbench/datafusion.sql').read().splitlines()
qs = [int(x) for x in sys.argv[1].split(',')]; rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 6
R, A = {}, {}
for r in range(rounds):
    for q in qs:
        names = list(ARMS); k = (r + q) % len(names); names = names[k:] + names[:k]
        for f in (names if (r // len(names)) % 2 else names[::-1]):
            b, t = ARMS[f]
            p = subprocess.run([b, 'sql-batch', '-', '--table', 'hits=' + t, '--repeat', '1'], input='SELECT 1\n' + (Q[q - 1] + '\n') * 4,
                               capture_output=True, text=True, env={**os.environ, 'SPEEDYDB_SETTINGS': 'off'})
            L = [json.loads(l) for l in p.stdout.splitlines() if l.startswith('{') and '"ms"' in l][1:]
            assert len(L) == 4, p.stdout[-300:] + p.stderr[-300:]
            R.setdefault((q, f), []).append(min(x['ms'] for x in L[1:]))
            A.setdefault((q, f), json.dumps(sorted(json.dumps(x) for x in L[0].get('rows', []))))
G = []
for q in qs:
    a = R[q, 'spb']; s = f'Q{q:<3} spb {st.median(a):7.1f} ({min(a):.0f}-{max(a):.0f})'
    for f in [f for f in ARMS if f != 'spb']:
        b = R[q, f]
        s += f'  {f} {st.median(b):7.1f} ({min(b):.0f}-{max(b):.0f}) spb/{f} {st.median(a)/st.median(b):.2f}, slower in {sum(x > y for x, y in zip(a, b))} of {rounds}'
        if f == 'base':
            s += '' if A[q, 'spb'] == A[q, f] else '  ANSWERS DIFFER (ties?)'
    print(s, flush=True)
if 'base' in ARMS:
    print('geomean spb/base %.3f' % st.geometric_mean(st.median(R[q, 'spb']) / st.median(R[q, 'base']) for q in qs))
