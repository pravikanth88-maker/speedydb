# Cold run of one query per table, in a fresh process, with the reads it made (from /proc/<pid>/io).
# Usage (root, in the test image, from the repository): python3 scripts/v2/cold_io.py <speedydb> <query 1-43> <table[,VAR=value...]>...
import subprocess, json, os, sys
B = sys.argv[1]; q = int(sys.argv[2]); tables = sys.argv[3:]
Q = open('bench/queries/clickbench/datafusion.sql').read().splitlines()
def io(pid): return dict(l.strip().split(': ') for l in open(f'/proc/{pid}/io'))
for r in range(2):
    for t in tables:
        name, env = t.split(',')[0], dict(kv.split('=') for kv in t.split(',')[1:])
        p = subprocess.Popen([B, 'sql-batch', '-', '--table', f'hits={name}'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env={**os.environ, **env})
        p.stdin.write('SELECT 1\n'); p.stdin.flush(); p.stdout.readline()
        a = io(p.pid)
        os.sync(); open('/proc/sys/vm/drop_caches', 'w').write('3\n')
        p.stdin.write(Q[q-1] + '\n'); p.stdin.flush(); ms = json.loads(p.stdout.readline())['ms']
        b = io(p.pid); p.stdin.close(); p.wait()
        d = {k: int(b[k]) - int(a[k]) for k in ('rchar', 'syscr', 'read_bytes')}
        print(f"{t:40} {ms:8.0f} ms  read syscalls {d['syscr']:7}  rchar {d['rchar']/1e6:8.1f} MB  disk {d['read_bytes']/1e6:7.1f} MB", flush=True)
