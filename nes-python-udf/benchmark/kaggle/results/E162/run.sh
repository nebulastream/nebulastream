# E162: free-threaded CPython with the NumPy-style UDFs and fewer worker threads
cd /data-ssd/lukas/kaggle-nfl
run() { n=$1; shift; echo "== $n $(date +%T) load $(cut -d' ' -f1 /proc/loadavg)"; timeout 1800 /tmp/claude-2545/mode.sh $n "$@" 2>&1 | tail -1; echo "   $(tail -2 m5/results/samples_$n.csv | head -1)"; grep -h "the query failed\|could not run" -A2 m4/m5_$n/stitched_all/systest.log | cut -c1-500 | head -3; }
for t in 16 14 12 10 8 6; do THREADS=$t run E162_24_npft_w$t NUMPY_FREE_THREADED stitched_24; done
THREADS=64 run E162_24_npft_w64 NUMPY_FREE_THREADED stitched_24
