#!/bin/bash
# E180: the numeric UDFBench UDFs log_10 and converttoeuro on charges_big (44,800 rows tiny, 448,000 x10), per row and vectorized
# (pandas), in NES and PyFlink, on CPUs 8-15, one after another, 2 rounds each (best of). NES with the venv udf-pandas; the PANDAS
# runs with 72 KB operator buffers (about 1,000 rows of charges_big per call, as Flink's Arrow batch of 1,000 rows), the per-row runs
# with 4 KB (default) and 72 KB, Codon with 4 KB.
set -u
E=$(cd "$(dirname "$0")" && pwd); REPO=$(git -C "$E" rev-parse --show-toplevel); F=$REPO/nes-python-udf/benchmark/flink; H=$REPO/nes-python-udf/benchmark/harness
B=$REPO/cmake-build-relwithdebinfo-libstdcxx-none; VENV=$B/nes-systests/systest/udf-test-venvs/udf-pandas; T=$REPO/nes-systests/benchmark
[ -f /dev/shm/streamudfbench-data/x10/streamudfbench/artifact_charges_x100.csv ] || $H/make_udfbench_charges_large.sh
quiet() { until [ "$(awk '{print int($1)}' /proc/loadavg)" -lt 6 ]; do sleep 30; done; }
nes() { # NAME TEST BUFFER
    quiet; echo "$(date +%T) nes $1 $(cat /proc/loadavg)"
    python3 $H/udfbench_codon_bench.py --experiment E180-$1 --scratch /tmp/claude-2545/E180-nes --rounds 2 --cpus 8-15 --test $T/$2.test \
        --option=worker.python_udf.venv=$VENV --option=worker.default_query_execution.operator_buffer_size=$3 > $E/nes_$1.log 2>&1
    cp $REPO/nes-python-udf/benchmark/results/E180-$1.jsonl $E/nes_$1.jsonl
}
nes codon_4k UdfBenchNumericCodon 4096
nes row_ip_4k UdfBenchNumericInProcess 4096
nes row_oop_4k UdfBenchNumericOutOfProcess 4096
nes row_ip_72k UdfBenchNumericInProcess 73728
nes row_oop_72k UdfBenchNumericOutOfProcess 73728
nes pandas_ip_72k UdfBenchNumericPandasInProcess 73728
nes pandas_oop_72k UdfBenchNumericPandasOutOfProcess 73728
for mode in thread process; do
    for pandas in "" "--pandas"; do
        quiet; echo "$(date +%T) flink $mode $pandas $(cat /proc/loadavg)"
        taskset -c 8-15 /data-ssd/lukas/flink-baseline/venv/bin/python $F/udfbench_flink.py --mode $mode $pandas --rounds 2 \
            --test $T/UdfBenchNumericInProcess.test --out $E/flink.jsonl > $E/flink_${mode}${pandas:+_pandas}.log 2>&1
    done
done
echo "$(date +%T) done $(cat /proc/loadavg)"
