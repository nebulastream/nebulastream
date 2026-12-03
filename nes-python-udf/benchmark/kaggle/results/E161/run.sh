# E161: CPython with the NumPy-style UDFs
R=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23
while pgrep -f "claude-2545/[q][89].sh" >/dev/null; do sleep 5; done
$R/nes-python-udf/benchmark/kaggle/build_free_threaded.sh $R/cmake-build-relwithdebinfo-libstdcxx-none $R/cmake-build-relwithdebinfo-libstdcxx-none/systest-free-threaded > /dev/null || exit 1
cd /data-ssd/lukas/kaggle-nfl
run() { n=$1; shift; echo "== $n $(date +%T) load $(cut -d' ' -f1 /proc/loadavg)"; timeout 1800 /tmp/claude-2545/mode.sh $n "$@" 2>&1 | tail -1; echo "   $(tail -2 m5/results/samples_$n.csv | head -1)"; grep -h "the query failed\|could not run" -A2 m4/m5_$n/stitched_all/systest.log | cut -c1-500 | head -3; }
for r in 1 2; do
run E161_24_npoop_r$r NUMPY_OOP stitched_24
run E161_24_npft_r$r NUMPY_FREE_THREADED stitched_24
done
for t in 24 16 12 8; do THREADS=$t run E161_24_npoop_w$t NUMPY_OOP stitched_24; done
