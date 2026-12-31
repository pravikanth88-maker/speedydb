import duckdb,time,os
os.makedirs('/work/x4probe/tmp',exist_ok=True)
c=duckdb.connect('/work/x4probe/b.duckdb'); c.execute("SET memory_limit='10GB'; SET temp_directory='/work/x4probe/tmp'; SET preserve_insertion_order=false; ATTACH '/work/hits_sorted.duckdb' AS s (READ_ONLY)")
t=c.execute("select table_name from duckdb_tables() where database_name='s'").fetchone()[0]; print('table',t,flush=True)
for col,d in (('SearchPhrase','dp'),('URL','du')):
    a=time.time(); c.execute(f'CREATE OR REPLACE TABLE {d} AS SELECT (row_number() OVER ())::INTEGER-1 AS code, x AS txt FROM (SELECT DISTINCT "{col}" AS x FROM s.{t})')
    n,b,m=c.execute(f"select count(*), sum(strlen(txt)), max(strlen(txt)) from {d}").fetchone(); tot=c.execute(f'select sum(strlen("{col}")) from s.{t}').fetchone()[0]
    print(f"{col}: {n:,} distinct, dictionary text {b/1e9:.2f} GB (all rows {tot/1e9:.2f} GB), longest {m}, built in {time.time()-a:.0f}s",flush=True)
a=time.time()
c.execute(f"""COPY (SELECT h."UserID", h."SearchPhrase", p.code AS phrase_code, h."URL", u.code AS url_code FROM s.{t} h JOIN dp p ON p.txt=h."SearchPhrase" JOIN du u ON u.txt=h."URL") TO '/work/x4probe/t.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000)""")
for d in ('dp','du'): c.execute(f"COPY {d} TO '/work/x4probe/{d}.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000)")
print(f"written in {time.time()-a:.0f}s", c.execute("select count(*) from '/work/x4probe/t.parquet'").fetchone(),flush=True)
