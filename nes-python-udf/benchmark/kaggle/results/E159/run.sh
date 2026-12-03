R=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23; cd $R; B=$R/cmake-build-relwithdebinfo-libstdcxx-none
while pgrep -f "[q]5.sh|[q]6.sh|[q]7.sh" >/dev/null; do sleep 5; done
echo "== build $(date +%T)"; cmake --build --preset nes-relwithdebinfo-libstdcxx-none > /tmp/claude-2545/build_q8.log 2>&1 || { echo "BUILD FAILED"; grep -E "error:|mold: error" -A3 /tmp/claude-2545/build_q8.log | head -30; exit 1; }
ctest --test-dir $B -R "PythonProcessChannel|BatchesInFlight|BackpressureHandler" --output-on-failure > /tmp/claude-2545/ctest_q8.log 2>&1 || { echo "UNIT TESTS FAILED"; tail -30 /tmp/claude-2545/ctest_q8.log; exit 1; }
tail -4 /tmp/claude-2545/ctest_q8.log | head -2
bad=0
for p in ARROW_IPC RAW_BUFFERS SHARED_MEMORY SHARED_MEMORY_ZERO_COPY; do for t in $(grep -rl "OUT_OF_PROCESS" nes-systests/udf nes-systests/function --include=*.test | grep -v -i "StreamUDFBench\|Large"); do
 o=$(timeout 600 $B/nes-systests/systest/systest -t $R/$t --workingDir /tmp/claude-2545/q8st -- --worker.python_udf.venv=$B/nes-systests/systest/udf-process-venv --worker.python_udf.process_protocol=$p 2>&1); r=$(echo "$o" | grep "queries passed"); echo "$p $t: $r"; echo "$r" | grep -q " 0 failed" || { bad=1; echo "$o" | grep -A2 "FAIL" | cut -c1-300 | head -6; }
done; done
[ $bad = 0 ] || echo "SOME SYSTESTS FAILED (see above); the measurements run anyway, judge them with care"
cd /data-ssd/lukas/kaggle-nfl
run() { n=$1; shift; echo "== $n $(date +%T) load $(cut -d' ' -f1 /proc/loadavg)"; timeout 1800 /tmp/claude-2545/mode.sh $n "$@" 2>&1 | tail -1; echo "   $(tail -2 m5/results/samples_$n.csv | head -1)"; grep -h "the query failed\|could not run" -A2 m4/m5_$n/stitched_all/systest.log | cut -c1-500 | head -3; }
for r in 1 2; do
run E159_24_oop_r$r OUT_OF_PROCESS stitched_24
run E159_24_coop_r$r COMPILED_OOP stitched_24
run E159_24_oopshm_r$r OUT_OF_PROCESS stitched_24 --worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY
run E159_24_coopshm_r$r COMPILED_OOP stitched_24 --worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY
done
export NES_UDF_SHARED_PROCESSES=1
run E159_24_oopshared OUT_OF_PROCESS stitched_24 --worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY
run E159_24_coopshared COMPILED_OOP stitched_24 --worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY
