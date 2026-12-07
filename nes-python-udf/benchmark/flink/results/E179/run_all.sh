#!/bin/bash
# E179: four UDFBench UDFs (lowerize, extractyear, extractmonth, extractday), per row and vectorized (pandas), in NES and PyFlink, on
# CPUs 8-15, one after another, 2 rounds each (best of). NES with the venv udf-pandas (pandas 3.1.1); PANDAS runs with 320 KB operator
# buffers (about 1,000 rows per call, as Flink's default Arrow batch of 1,000 rows), the per-row runs with 4 KB (default) and 320 KB.
set -u
E=$(cd "$(dirname "$0")" && pwd); REPO=$(git -C "$E" rev-parse --show-toplevel); F=$REPO/nes-python-udf/benchmark/flink; H=$REPO/nes-python-udf/benchmark/harness
B=$REPO/cmake-build-relwithdebinfo-libstdcxx-none; VENV=$B/nes-systests/systest/udf-test-venvs/udf-pandas; UDFS=lowerize,extractyear,extractmonth,extractday
quiet() { until [ "$(awk '{print int($1)}' /proc/loadavg)" -lt 6 ]; do sleep 30; done; }
nes() { # NAME TEST BUFFER
    quiet; echo "$(date +%T) nes $1 $(cat /proc/loadavg)"
    python3 $H/udfbench_codon_bench.py --experiment E179-$1 --scratch /tmp/claude-2545/E179-nes --rounds 2 --cpus 8-15 --test $REPO/nes-systests/benchmark/$2.test \
        --udfs $UDFS --option=worker.python_udf.venv=$VENV --option=worker.default_query_execution.operator_buffer_size=$3 > $E/nes_$1.log 2>&1
    cp $REPO/nes-python-udf/benchmark/results/E179-$1.jsonl $E/nes_$1.jsonl
}
nes pandas_ip_320k UdfBenchPandasInProcess 327680
nes pandas_oop_320k UdfBenchPandasOutOfProcess 327680
nes row_ip_4k UdfBenchInProcess 4096
nes row_oop_4k UdfBenchOutOfProcess 4096
nes row_ip_320k UdfBenchInProcess 327680
nes row_oop_320k UdfBenchOutOfProcess 327680
for mode in thread process; do
    for pandas in "" "--pandas"; do
        quiet; echo "$(date +%T) flink $mode $pandas $(cat /proc/loadavg)"
        taskset -c 8-15 /data-ssd/lukas/flink-baseline/venv/bin/python $F/udfbench_flink.py --mode $mode $pandas --rounds 2 --udfs $UDFS --out $E/flink.jsonl \
            > $E/flink_${mode}${pandas:+_pandas}.log 2>&1
    done
done
echo "$(date +%T) done $(cat /proc/loadavg)"
