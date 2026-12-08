#!/bin/bash
# E180 repeat: the NES variants with 5 rounds instead of 2 (their x10 minus tiny difference is only tenths of a second), and the
# baseline without a UDF. Same settings as run_all.sh.
set -u
E=$(cd "$(dirname "$0")" && pwd); REPO=$(git -C "$E" rev-parse --show-toplevel); H=$REPO/nes-python-udf/benchmark/harness
B=$REPO/cmake-build-relwithdebinfo-libstdcxx-none; VENV=$B/nes-systests/systest/udf-test-venvs/udf-pandas; T=$REPO/nes-systests/benchmark
quiet() { until [ "$(awk '{print int($1)}' /proc/loadavg)" -lt 6 ]; do sleep 30; done; }
nes() { # NAME TEST BUFFER
    quiet; echo "$(date +%T) nes $1 $(cat /proc/loadavg)"
    python3 $H/udfbench_codon_bench.py --experiment E180r-$1 --scratch /tmp/claude-2545/E180r-nes --rounds 5 --cpus 8-15 --test $T/$2.test \
        --option=worker.python_udf.venv=$VENV --option=worker.default_query_execution.operator_buffer_size=$3 > $E/repeat_$1.log 2>&1
    cp $REPO/nes-python-udf/benchmark/results/E180r-$1.jsonl $E/repeat_$1.jsonl
}
for round in 1 2; do
    nes baseline_4k_$round UdfBenchNumericBaseline 4096
    nes baseline_72k_$round UdfBenchNumericBaseline 73728
    nes codon_4k_$round UdfBenchNumericCodon 4096
    nes row_ip_4k_$round UdfBenchNumericInProcess 4096
    nes row_oop_4k_$round UdfBenchNumericOutOfProcess 4096
    nes row_ip_72k_$round UdfBenchNumericInProcess 73728
    nes row_oop_72k_$round UdfBenchNumericOutOfProcess 73728
    nes pandas_ip_72k_$round UdfBenchNumericPandasInProcess 73728
    nes pandas_oop_72k_$round UdfBenchNumericPandasOutOfProcess 73728
done
echo "$(date +%T) done $(cat /proc/loadavg)"
