"""Where the time of the TPC-C-like load goes, statement by statement, and 16 clients on few and many warehouses.

python scripts/apptables/load_profile.py sp|pg
"""
import sys,pathlib,tempfile,time,collections,threading,types,re
sys.path[:0]=[str(pathlib.Path(__file__).parents[2]/'tests'),str(pathlib.Path(__file__).parent)]
import psycopg, tpcc
from test_rights_standby import Server
T=collections.defaultdict(list); real=psycopg.Connection.execute
def timed(self,q,*a,**k):
    t=time.perf_counter()
    try: return real(self,q,*a,**k)
    finally: T[q[:62]].append((time.perf_counter()-t)*1000)
def rate(dsn,w,n,sec,prof=False):
    o=types.SimpleNamespace(dsn=dsn,warehouses=w,seed=1); outs,bad=[[] for _ in range(n)],[]
    T.clear(); psycopg.Connection.execute=timed if prof else real
    t0=time.perf_counter(); ts=[threading.Thread(target=tpcc.client,args=(o,k,t0+sec,outs[k],bad)) for k in range(n)]
    [t.start() for t in ts];[t.join() for t in ts]; took=time.perf_counter()-t0
    psycopg.Connection.execute=real
    x=[i for z in outs for i in z]; no=[t for f,t in x if f=='new_order']
    if bad: print('BAD',bad[:2])
    return len(no)/took*60, sum(f!='again' for f,_ in x)
def go(name,dsn):
    with psycopg.connect(dsn,autocommit=True) as c: tpcc.load(c,16,False)
    print('==',name,flush=True)
    r,tx=rate(dsn,2,1,10,True); rows=sorted(T.items(),key=lambda x:-sum(x[1]))[:12]
    print(f'1 client {r:.0f}; statements (share of ms):'); tot=sum(map(sum,T.values()))
    for q,v in rows: print(f'  {sum(v)/tot*100:5.1f}%  n {len(v):6}  mid {sorted(v)[len(v)//2]:.3f} ms  {q}')
    for w in (2,16):
        print(f'16 clients, {w} warehouses:',[round(rate(dsn,w,16,6)[0]) for _ in range(3)],flush=True)
    print('4 clients, 16 warehouses:',round(rate(dsn,16,4,6)[0]),flush=True)
if sys.argv[1]=='sp':
    s=Server(pathlib.Path(tempfile.mkdtemp())/'a')
    try:
        i=s.connect().info; go('SpeedyDB',f"host=127.0.0.1 port={s.pg} user={i.user} password={i.password} dbname={i.dbname}")
    finally: s.kill()
if sys.argv[1]=='pg':
    from pg16 import Pg
    with Pg(wal_sync_method='fsync_writethrough') as p: go('PostgreSQL',p.dsn)
