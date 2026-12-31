import subprocess,re,json
B='/target/v1/speedydb'; P='/work/x4probe'
Q=[('text GROUP BY, 18M+ values (URL)','SELECT "URL",COUNT(*) c FROM t GROUP BY "URL" ORDER BY c DESC, "URL" LIMIT 10',
    'SELECT u.txt,g.c FROM (SELECT url_code,COUNT(*) c FROM t GROUP BY url_code ORDER BY c DESC LIMIT 10) g JOIN du u ON u.code=g.url_code ORDER BY c DESC, txt',
    'SELECT url_code,COUNT(*) c FROM t GROUP BY url_code ORDER BY c DESC LIMIT 10'),
 ('text GROUP BY with filter (SearchPhrase)','SELECT "SearchPhrase",COUNT(*) c FROM t WHERE "SearchPhrase"<>\'\' GROUP BY "SearchPhrase" ORDER BY c DESC, "SearchPhrase" LIMIT 10',None,
    'SELECT phrase_code,COUNT(*) c FROM t WHERE phrase_code<>{e} GROUP BY phrase_code ORDER BY c DESC LIMIT 10'),
 ('COUNT(DISTINCT SearchPhrase)','SELECT COUNT(DISTINCT "SearchPhrase") FROM t',None,'SELECT COUNT(DISTINCT phrase_code) FROM t'),
 ('number + text GROUP BY','SELECT "UserID","SearchPhrase",COUNT(*) c FROM t GROUP BY "UserID","SearchPhrase" ORDER BY c DESC LIMIT 10',None,'SELECT "UserID",phrase_code,COUNT(*) c FROM t GROUP BY "UserID",phrase_code ORDER BY c DESC LIMIT 10'),
 ('LIKE count on URL','SELECT COUNT(*) FROM t WHERE "URL" LIKE \'%market%\'','SELECT COUNT(*) FROM t WHERE url_code IN (SELECT code FROM du WHERE txt LIKE \'%market%\')','SELECT COUNT(*) FROM du WHERE txt LIKE \'%market%\''),
 ('LIKE count on SearchPhrase','SELECT COUNT(*) FROM t WHERE "SearchPhrase" LIKE \'%market%\'','SELECT COUNT(*) FROM t WHERE phrase_code IN (SELECT code FROM dp WHERE txt LIKE \'%market%\')','SELECT COUNT(*) FROM dp WHERE txt LIKE \'%market%\'')]
def run(qs,env={}):
    import os
    p=subprocess.run([B,'sql-batch','-','--table',f't={P}/t2_vx','--table',f'du={P}/du_vx','--table',f'dp={P}/dp_vx'],input='\n'.join(qs)+'\n',capture_output=True,text=True,env={**os.environ,**env})
    L=[l for l in p.stdout.splitlines() if '"ms"' in l]
    if len(L)!=len(qs): print('ERR',len(L),p.stdout[-400:],p.stderr[-400:])
    return [round(float(re.search(r'"ms":([0-9.]+)',l)[1])) for l in L],L
_,L=run(["SELECT code FROM dp WHERE txt=''"]); e=re.search(r'\[\[?"?(\d+)',L[0]); print(L[0][:200]); e=e[1] if e else '0'
for n,a,b,c in Q:
    print('\n'+n)
    for k,q in (('text',a),('codes incl. text back',b),('codes only' if not n.startswith('LIKE') else 'LIKE over dictionary only',c)):
        if q:
            ms,L=run([q.replace('{e}',e)]*3); print(f"  {k:26} first {ms[0]:6} | repeats {ms[1:]} | {re.sub(r'.ms.:[0-9.]+','',L[-1])[:150]}",flush=True)
