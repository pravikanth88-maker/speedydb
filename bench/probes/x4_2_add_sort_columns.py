import duckdb,re
k=open('/work/hits_vx_sorted/_sort_key').read(); print('sort key file:',k)
cols=[x for x in re.findall(r'[A-Z][A-Za-z]+',k) if x not in('ASC','DESC','NULLS','FIRST','LAST')]
c=duckdb.connect('/work/x4probe/b.duckdb',read_only=True); c.execute("SET memory_limit='10GB'; SET temp_directory='/work/x4probe/tmp'; SET preserve_insertion_order=false; ATTACH '/work/hits_sorted.duckdb' AS s (READ_ONLY)")
extra=''.join(f', h."{x}"' for x in cols if x not in('UserID','URL','SearchPhrase'))
c.execute(f"""COPY (SELECT h."UserID", h."SearchPhrase", p.code AS phrase_code, h."URL", u.code AS url_code{extra} FROM s.hits h JOIN dp p ON p.txt=h."SearchPhrase" JOIN du u ON u.txt=h."URL") TO '/work/x4probe/t2.parquet' (FORMAT parquet, COMPRESSION lz4, ROW_GROUP_SIZE 500000)""")
open('/work/x4probe/order.txt','w').write(', '.join(f'"{x}"' for x in cols))
