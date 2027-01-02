"""Many users at once: N users compute totals over 1M made-up positions while 4 others look up single rows.

python scripts/apptables/many_users.py sp|pg     # SpeedyDB ($SPEEDYDB_BIN; application and column table) or PostgreSQL 16
"""
import sys,pathlib,tempfile,time,threading,random
sys.path[:0]=[str(pathlib.Path(__file__).parents[2]/'tests'),str(pathlib.Path(__file__).parent)]
import psycopg
from test_rights_standby import Server
N=1_000_000
CALC=["SELECT desk, ccy, sum(amount*rate) AS mtm, sum(CASE WHEN days<=30 THEN amount ELSE 0 END) AS m1, sum(amount*rate*days)/nullif(sum(amount),0) AS dur FROM {t} WHERE book=%s GROUP BY desk, ccy",
 "SELECT days/30 AS bucket, sum(amount*rate), sum(abs(amount)), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
 "SELECT book, sum(amount*rate) AS v FROM {t} WHERE ccy=%s GROUP BY book ORDER BY v DESC LIMIT 20"]
def load(c,t,extra):
    c.execute(f"CREATE TABLE {t} (id BIGINT {'PRIMARY KEY' if not extra else ''}, {'ts TIMESTAMP,' if extra else ''} book INT, desk INT, ccy TEXT, amount DOUBLE PRECISION, rate DOUBLE PRECISION, days INT) {extra}")
    e="timestamp '2026-01-01 00:00:00'," if extra else ""
    for a in range(0,N,100000):
        c.execute(f"INSERT INTO {t} SELECT v, {e} (v*7919)%200, (v*31)%12, 'C'||((v*17)%8), ((v*104729)%2000000-1000000)::float8, ((v*13)%900)/100.0, (v*37)%3600 FROM generate_series({a}::bigint,{a+99999}::bigint) g(v)")
def run(dsn,heavy,light,users,sec=5):
    H,L,end,bad=[],[],time.perf_counter()+sec,[]
    def calc(k):
        r=random.Random(k)
        try:
            with psycopg.connect(dsn,autocommit=True) as c:
                while time.perf_counter()<end:
                    i=r.randrange(3); q=CALC[i].format(t=heavy); a=[(r.randrange(200),),None,(f"C{r.randrange(8)}",)][i]
                    t=time.perf_counter(); c.execute(q,a).fetchall(); H.append((time.perf_counter()-t)*1000)
        except Exception as e: bad.append(str(e)[:150])
    def look(k):
        r=random.Random(k)
        try:
            with psycopg.connect(dsn,autocommit=True) as c:
                while time.perf_counter()<end:
                    t=time.perf_counter(); c.execute(f"SELECT * FROM {light} WHERE id=%s",(r.randrange(N),)).fetchall(); L.append((time.perf_counter()-t)*1000); time.sleep(.01)
        except Exception as e: bad.append(str(e)[:150])
    ts=[threading.Thread(target=calc,args=(k,)) for k in range(users)]+[threading.Thread(target=look,args=(k,)) for k in range(4)]
    [t.start() for t in ts];[t.join() for t in ts]
    p=lambda x,q: sorted(x)[min(len(x)-1,int(len(x)*q))] if x else 0
    print(f"  {users:3} users: calc {len(H)/sec:6.1f}/s, middle {p(H,.5):7.1f} ms, 95% {p(H,.95):7.1f};  lookups middle {p(L,.5):6.2f} ms, 99% {p(L,.99):7.2f}",bad[:1] or '',flush=True)
def go(name,dsn,tables):
    with psycopg.connect(dsn,autocommit=True) as c:
        for t,x in tables: load(c,t,x)
        if name.startswith('Post'): c.execute("VACUUM ANALYZE pos")
    for t,_ in tables:
        print(name,t,flush=True)
        for u in (0,1,4,16): run(dsn,t,'pos',u)
if sys.argv[1]=='sp':
    s=Server(pathlib.Path(tempfile.mkdtemp())/'a')
    try:
        i=s.connect().info; go('SpeedyDB',f"host=127.0.0.1 port={s.pg} user={i.user} password={i.password} dbname={i.dbname}",[('pos',''),('pos_col',"WITH (time='ts')")])
    finally: s.kill()
else:
    from pg16 import Pg
    with Pg(shared_buffers='2GB',work_mem='64MB') as p: go('PostgreSQL',p.dsn,[('pos','')])
