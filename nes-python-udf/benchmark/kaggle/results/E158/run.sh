cd /data-ssd/lukas/kaggle-nfl
while pgrep -f "[q]5.sh|[q]6.sh" >/dev/null; do sleep 5; done
run() { n=$1; shift; echo "== $n $(date +%T) load $(cut -d' ' -f1 /proc/loadavg)"; timeout 1800 /tmp/claude-2545/mode.sh $n "$@" 2>&1 | tail -1; echo "   $(tail -2 m5/results/samples_$n.csv | head -1)"; grep -h "the query failed\|could not run" -A2 m4/m5_$n/stitched_all/systest.log | cut -c1-500 | head -3; }
pin() { echo "--worker.query_engine.cpu_pinning=true --worker.query_engine.performance_cpus=$1 --worker.query_engine.misc_cpus=$2 --worker.python_udf.process_cpus=$3 --worker.python_udf.processes=$4"; }
for m in "oop OUT_OF_PROCESS" "coop COMPILED_OOP"; do set -- $m
# unpinned: fewer workers, more processes per operator
THREADS=16 run E158_24_$1_w16p64 $2 stitched_24 --worker.python_udf.processes=64
# pinned: 8 workers on cores of their own, the other threads on 4 cores, processes on 20 cores: one per hardware thread, one per core
THREADS=8 run E158_24_$1_w8p40pin $2 stitched_24 $(pin 64,66,68,70,72,74,76,78 80-87 88-127 40)
THREADS=8 run E158_24_$1_w8p20pin $2 stitched_24 $(pin 64,66,68,70,72,74,76,78 80-87 88,90,92,94,96,98,100,102,104,106,108,110,112,114,116,118,120,122,124,126 20)
done
