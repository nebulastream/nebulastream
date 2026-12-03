# E163: OUT_OF_PROCESS over shared memory with the NumPy version and fewer processes
cd /data-ssd/lukas/kaggle-nfl
while pgrep -f "claude-2545/[q]1[12].sh" >/dev/null; do sleep 5; done
run() { n=$1; shift; echo "== $n $(date +%T) load $(cut -d' ' -f1 /proc/loadavg)"; timeout 1800 /tmp/claude-2545/mode.sh $n "$@" 2>&1 | tail -1; echo "   $(tail -2 m5/results/samples_$n.csv | head -1)"; grep -h "the query failed\|could not run" -A2 m4/m5_$n/stitched_all/systest.log | cut -c1-500 | head -3; }
for t in 8 16 32; do THREADS=$t run E163_24_npshm_w$t NUMPY_OOP stitched_24 --worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY --optimizer.udf_process_layout=HYBRID; done
