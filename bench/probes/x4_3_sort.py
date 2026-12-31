import duckdb,time
a=time.time(); c=duckdb.connect(); c.execute("SET memory_limit='10GB'; SET temp_directory='/work/x4probe/tmp'")
c.execute("COPY (SELECT * FROM '/work/x4probe/t2.parquet' ORDER BY \"CounterID\",\"EventDate\",\"UserID\",\"EventTime\",\"WatchID\") TO '/work/x4probe/t3.parquet' (FORMAT parquet, COMPRESSION lz4, ROW_GROUP_SIZE 500000)")
print(f'sorted in {time.time()-a:.0f}s',c.execute("select count(*) from '/work/x4probe/t3.parquet'").fetchone())
