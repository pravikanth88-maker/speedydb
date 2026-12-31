# Two builds on the 43 ClickBench queries, taking turns, a fresh process each time: first run and
# best repeat, and whether their answers are the same. Run it alone on the machine:
#   python3 scripts/v2/compare_builds.py [rounds=3] [new table=/work/hits_codes]
# The first build is V1 on /work/hits_vx_sorted.
import subprocess,re,os,math,json,statistics as st,sys
Q=[q for q in open('/src/bench/queries/clickbench/datafusion.sql').read().splitlines() if q.strip()]
TABLE={'V1':'/work/hits_vx_sorted','new':sys.argv[2] if len(sys.argv)>2 else '/work/hits_codes'}
ROUNDS=int(sys.argv[1]) if len(sys.argv)>1 else 3
B={'V1':'/target/v1/speedydb','new':'/target/live/release/speedydb'}
def run(b,q):
    p=subprocess.run([B[b],'sql-batch','-','--table','hits='+TABLE[b]],input='SELECT 1\n'+(q+'\n')*3,capture_output=True,text=True,env={**os.environ,'SPEEDYDB_SETTINGS':os.environ.get('SPEEDYDB_SETTINGS','off')})
    L=[l for l in p.stdout.splitlines() if '"ms":' in l][1:]
    assert len(L)==3,(q,p.stdout[-300:],p.stderr[-300:])
    ms=[float(re.search(r'"ms":([0-9.]+)',l)[1]) for l in L]
    m=re.search(r'"rows":(\[.*\])',L[0]); return ms,(m[1] if m else re.sub(r'"ms":[0-9.]+','',L[0]))
R={}; D=[]
for r in range(ROUNDS):
    for i,q in enumerate(Q,1):
        a={}
        for b in (('V1','new') if (r+i)%2 else ('new','V1')):
            ms,a[b]=run(b,q); R.setdefault((i,b),[]).append(ms)
        if r==0 and a['V1']!=a['new']: D.append(i)
g=lambda v: math.exp(sum(map(math.log,v))/len(v))
T={}
for i in range(1,len(Q)+1):
    T[i]=[f(R[i,b]) for b in ('V1','new') for f in (lambda x:st.median(m[0] for m in x),lambda x:min(min(m[1:]) for m in x))]
    f1,r1,f2,r2=T[i]
    if max(r1,r2)/min(r1,r2)>1.1 or max(f1,f2)/min(f1,f2)>1.12 or i in (13,15,19,34,35): print(f'Q{i:2} first {f1:6.0f} -> {f2:6.0f}  repeat {r1:6.0f} -> {r2:6.0f}  first/repeat {f1/r1:.2f} -> {f2/r2:.2f}')
print('geomean first %.0f -> %.0f, repeat %.0f -> %.0f'%tuple(g([T[i][k] for i in T]) for k in (0,2,1,3)))
print('raw answers differ (ties?) in',D)
