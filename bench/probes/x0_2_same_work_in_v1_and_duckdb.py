import subprocess,re,duckdb,time,sys
k=sys.argv[1]
Q=[('sum 2-byte','SELECT SUM("ResolutionWidth") FROM hits'),('count <> 0','SELECT COUNT(*) FROM hits WHERE "AdvEngineID"<>0'),
('group few numbers','SELECT "RegionID",COUNT(*) c FROM hits GROUP BY "RegionID" ORDER BY c DESC LIMIT 10'),('avg 8-byte','SELECT AVG("UserID") FROM hits'),
('find one value',f'SELECT COUNT(*) FROM hits WHERE "UserID"={k}'),('group many numbers','SELECT "UserID",COUNT(*) c FROM hits GROUP BY "UserID" ORDER BY c DESC LIMIT 10'),
('group number+text','SELECT "UserID","SearchPhrase",COUNT(*) c FROM hits GROUP BY "UserID","SearchPhrase" ORDER BY c DESC LIMIT 10'),
('group text 6M filtered','SELECT "SearchPhrase",COUNT(*) c FROM hits WHERE "SearchPhrase"<>\'\' GROUP BY "SearchPhrase" ORDER BY c DESC LIMIT 10'),
('count distinct text','SELECT COUNT(DISTINCT "SearchPhrase") FROM hits'),('search short text','SELECT COUNT(*) FROM hits WHERE "SearchPhrase" LIKE \'%market%\''),
('group text 18M','SELECT "URL",COUNT(*) c FROM hits GROUP BY "URL" ORDER BY c DESC LIMIT 10'),('search long text','SELECT COUNT(*) FROM hits WHERE "URL" LIKE \'%market%\''),
('ten smallest','SELECT "EventTime" FROM hits ORDER BY "EventTime" LIMIT 10')]
R=4
p=subprocess.run(['/target/v1/speedydb','sql-batch','-','--table','hits=/work/hits_vx_sorted'],input=''.join((q+'\n')*R for _,q in Q),capture_output=True,text=True)
L=[l for l in p.stdout.splitlines() if '"ms"' in l]; assert len(L)==R*len(Q),p.stderr[-500:]
c=duckdb.connect('/work/hits_sorted.duckdb',read_only=True)
print(f"{'':24}{'V1 first':>9}{'V1 best':>9}{'DuckDB':>9}")
for i,(n,q) in enumerate(Q):
    ms=[float(re.search(r'"ms":([0-9.]+)',l)[1]) for l in L[i*R:i*R+R]]; d=[]
    for _ in range(3): a=time.perf_counter(); r=c.execute(q).fetchall(); d.append((time.perf_counter()-a)*1e3)
    print(f"{n:24}{ms[0]:9.1f}{min(ms[1:]):9.1f}{min(d[1:]):9.1f}  {re.search(r'.rows.:(.{0,70})',L[i*R])[1]}",flush=True)
