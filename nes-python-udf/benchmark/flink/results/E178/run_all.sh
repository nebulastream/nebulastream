#!/bin/bash
# E178: UDFBench scalar UDFs, cost per row, on CPUs 8-15, one after another: PyFlink thread and process mode, then NES INLINE (Codon),
# IN_PROCESS and OUT_OF_PROCESS (CPython 3.14), 2 rounds each (best of). Waits for a quiet machine before each part.
set -u
E=$(cd "$(dirname "$0")" && pwd); REPO=$(git -C "$E" rev-parse --show-toplevel); F=$REPO/nes-python-udf/benchmark/flink; H=$REPO/nes-python-udf/benchmark/harness
quiet() { until [ "$(awk '{print int($1)}' /proc/loadavg)" -lt 6 ]; do sleep 30; done; }
for mode in thread process; do
    quiet; echo "$(date +%T) flink $mode $(cat /proc/loadavg)"
    taskset -c 8-15 /data-ssd/lukas/flink-baseline/venv/bin/python $F/udfbench_flink.py --mode $mode --rounds 2 --out $E/flink.jsonl > $E/flink_$mode.log 2>&1
done
for test in UdfBenchCodonNumba UdfBenchInProcess UdfBenchOutOfProcess; do
    quiet; echo "$(date +%T) nes $test $(cat /proc/loadavg)"
    python3 $H/udfbench_codon_bench.py --experiment E178-$test --scratch /tmp/claude-2545/E178-nes --rounds 2 --cpus 8-15 --test $REPO/nes-systests/benchmark/$test.test > $E/nes_$test.log 2>&1
    cp $REPO/nes-python-udf/benchmark/results/E178-$test.jsonl $E/nes_$test.jsonl
done
echo "$(date +%T) done $(cat /proc/loadavg)"
