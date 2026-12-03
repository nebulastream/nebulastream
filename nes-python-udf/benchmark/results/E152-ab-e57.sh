#!/bin/bash
# A/B of two checkouts on queries without UDF calls, interleaved. ab.sh OLD_TREE NAME REPS
OLD=$1; NAME=$2; REPS=${3:-3}
NEW=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23
L=/data-ssd/lukas/udf-regression-E151
for rep in $(seq $REPS); do for tree in $OLD $NEW; do
  cd $tree; label=$([ $tree = $NEW ] && echo new || echo $NAME); B=$tree/cmake-build-relwithdebinfo-libstdcxx-none
  probe() { n=$1; shift; rm -f $tree/nes-python-udf/benchmark/results/AB.jsonl
    python3 nes-python-udf/benchmark/harness/run_experiment.py --build $B --experiment AB --input 480m --layouts "T w2 p16" --environment NES_UDF_SHARED_PROCESSES=1 --environment UDF_BENCH_POOL_NODE=0 "$@" > /dev/null 2>&1
    python3 - "$label" "$rep" "$n" $tree/nes-python-udf/benchmark/results/AB.jsonl <<'P'
import json,sys
try: d=json.loads(open(sys.argv[4]).readlines()[-1]); print("\t".join([sys.argv[1],sys.argv[2],sys.argv[3],f"{1e3/d['mrows_per_s']:.2f}"]),flush=True)
except Exception as e: print(sys.argv[1:4],"failed",e,flush=True)
P
  }
  for m in 8 1; do probe "native_inc pool${m}G" --udfs native_inc --memory $((m<<30)); done
  probe "native_inc unused9 pool8G" --udfs native_inc --unused 9 --memory $((8<<30))
  probe "break only pool8G" --udfs inc --no-calls --memory $((8<<30))
  for q in 1 2 3; do for m in 8 1; do for w in 16 1; do
    rm -rf /tmp/nes-ab; mkdir -p /tmp/nes-ab/work
    $B/nes-systests/systest/systest -t $tree/nes-systests/benchmark/PythonUdf.test:$q --data /dev/shm/nes-udf-bench --workingDir /tmp/nes-ab/work --log-path /tmp/nes-ab/log.txt -b --benchmark-rounds 3 -c nes-python-udf/benchmark/harness/single-node.yaml -- --worker.query_engine.number_of_worker_threads=$w --worker.total_memory_in_bytes=$((m<<30)) --worker.query_engine.cpu_pinning=true --worker.query_engine.performance_cpus=0,2,4,6,8,10,12,14,16,18,20,22,24,26,28,30,32,34,36,38 --worker.query_engine.misc_cpus=40 > /tmp/nes-ab/out.txt 2>&1
    s=$(grep -oE "PythonUdf:$q +[0-9.]+ s" /tmp/nes-ab/out.txt | awk '{print $2}' | sort -n | head -1)
    printf "%s\t%s\tcsv q%s w%s pool%sG\t%s\n" $label $rep $q $w $m $(awk -v s=$s 'BEGIN{printf "%.2f", s*1e9/30e6}')
  done; done; done
done; done
