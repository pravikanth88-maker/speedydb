import duckdb,numpy as np,os,time
D='/work/x0'; os.makedirs(D+'/tmp',exist_ok=True); a=time.time()
c=duckdb.connect(); c.execute(f"SET memory_limit='10GB'; SET temp_directory='{D}/tmp'; ATTACH '/work/hits_sorted.duckdb' AS s (READ_ONLY)")
def dump(sql,name,t):
    r=c.execute(sql); n=0
    r=r.to_arrow_reader(1_000_000) if hasattr(r,'to_arrow_reader') else r.fetch_record_batch(1_000_000)
    with open(f'{D}/{name}.{t}','wb') as f:
        for b in r: x=b.column(0).to_numpy(zero_copy_only=False).astype(t); x.tofile(f); n+=len(x)
    print(name,t,f'{n:,}',f'{time.time()-a:.0f}s',flush=True)
dump('SELECT "ResolutionWidth" FROM s.hits','width','i2'); dump('SELECT "AdvEngineID" FROM s.hits','adv','i2')
dump('SELECT "RegionID" FROM s.hits','region','i4'); dump('SELECT "UserID" FROM s.hits','user','i8')
dump('SELECT epoch_us("EventTime"::TIMESTAMP) FROM s.hits' if 'TIMESTAMP' in c.execute('SELECT typeof("EventTime") FROM s.hits LIMIT 1').fetchone()[0] else 'SELECT "EventTime"::BIGINT FROM s.hits','time','i8')
def text(sql,name):
    r=c.execute(sql); r=r.to_arrow_reader(500_000) if hasattr(r,'to_arrow_reader') else r.fetch_record_batch(500_000)
    import pyarrow as pa; off=0; n=0
    with open(f'{D}/{name}.txt','wb') as f, open(f'{D}/{name}.off','wb') as o:
        np.array([0],'u8').tofile(o)
        for b in r:
            col=b.column(0).cast(pa.large_binary()); of=np.frombuffer(col.buffers()[1],'i8')[col.offset:col.offset+len(col)+1]; d=col.buffers()[2]
            f.write(memoryview(d)[of[0]:of[-1]]) if d is not None else None; (of[1:]-of[0]+off).astype('u8').tofile(o); off+=int(of[-1]-of[0]); n+=len(col)
    print(name,f'{n:,} texts {off/1e9:.2f} GB {time.time()-a:.0f}s',flush=True)
text('SELECT "SearchPhrase" FROM s.hits','phrase')
for col,n in (('SearchPhrase','phrase'),('URL','url')):
    c.execute(f'CREATE OR REPLACE TEMP TABLE d AS SELECT (row_number() OVER ())::INTEGER-1 code, x FROM (SELECT DISTINCT "{col}" x FROM s.hits)')
    if n=='url': text('SELECT x FROM d ORDER BY code','urldict')
    dump(f'SELECT d.code FROM s.hits h JOIN d ON d.x=h."{col}" ORDER BY h.rowid',n+'_code','i4')
os.system(f'rm -rf {D}/tmp; ls -lh {D}')
