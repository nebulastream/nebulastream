# E163: which threads of the worker are busy with OUT_OF_PROCESS UDFs (NumPy version)
cd /data-ssd/lukas/kaggle-nfl
while pgrep -f "claude-2545/[q]11.sh" >/dev/null; do sleep 5; done
echo "== start $(date +%T)"
(sleep 130; W=$(pgrep -f "systest/[s]ystest" | while read p; do [ "$(basename $(readlink /proc/$p/exe))" = systest ] && echo $p; done | head -1)
python3 - $W <<'P'
import os,sys,time,collections
w=sys.argv[1]
def snap():
    d={}
    for t in os.listdir(f'/proc/{w}/task'):
        try:
            s=open(f'/proc/{w}/task/{t}/stat').read(); f=s.rsplit(')',1)[1].split(); d[t]=(s[s.index('(')+1:s.rindex(')')],int(f[11]),int(f[12]))
        except OSError: pass
    return d
a=snap(); time.sleep(20); b=snap()
r=sorted(((b[t][0],(b[t][1]-a[t][1])/2000,(b[t][2]-a[t][2])/2000,t) for t in b if t in a),key=lambda x:-x[1]-x[2])
print('busiest threads of the worker over 20 s (name, user CPU, kernel CPU):')
for n,u,s,t in r[:26]: print('  %-16s %.2f %.2f'%(n,u,s))
k=sum(x[1]+x[2] for x in r if x[0].startswith('WorkerThread')); print('all worker threads: %.1f CPUs; all others: %.1f'%(k,sum(x[1]+x[2] for x in r)-k))
P
W2=$W; timeout 30 perf record -F 199 -g -p $W -o /tmp/claude-2545/oop_perf.data -- sleep 10 >/dev/null 2>&1; echo perf rc $?
) > /tmp/claude-2545/e163_threads.txt 2>&1 &
/tmp/claude-2545/mode.sh E163_24_npoop NUMPY_OOP stitched_24 2>&1 | tail -1; wait; cat /tmp/claude-2545/e163_threads.txt
