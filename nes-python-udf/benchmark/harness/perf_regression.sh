#!/bin/bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and

# The performance part of the regression, next to fuzz/regression.sh and ml/run.sh (which compare results with CPython). It
# repeats the experiments that cover the product as it is now, one after the other, on an otherwise idle machine:
#   runner   UDFBench with Codon without the query engine, C numerics and PYTHON_COMPAT (E87), and the arithmetic kernels (E87)
#   nes      UDFBench with Codon in NES queries, one worker thread (E76, E77)
#   inline   benchmark/PythonUdfInline.test with 1 and 16 worker threads (E61, E60)
#   process  benchmark/PythonUdf.test (all three executions, E58) and PythonUdfProcess.test (300M rows, E59)
#   shared   UDF processes with the paired layouts: worker side (E57) and 16 and 64 PyPy processes (E52)
#   ml       the pre and post UDFs of the ML suite with Codon (E138)
# Compare the results with compare_experiments.py. The inputs are on a RAM disk: get_udfbench_data.sh, make_native_inputs.sh and
# generate_udf_bench_input.py (nes-systests/benchmark).
#
# Usage, from the repository root, with a clean working tree:
#     nes-python-udf/benchmark/harness/perf_regression.sh BUILD_DIR EXPERIMENT PART...
set -uo pipefail
BUILD=$(realpath "$1")
EXPERIMENT=$2
shift 2
BENCHMARK=$PWD/nes-python-udf/benchmark
HARNESS=$BENCHMARK/harness
SCRATCH=${TMPDIR:-/tmp}/nes-perf-regression/$EXPERIMENT
mkdir -p "$SCRATCH"

# Waits until the other processes use fewer than 2 CPUs (over 5 s): a build next to a run makes its times useless.
wait_until_idle() {
    local before after
    while :; do
        before=$(awk '/^cpu /{print $2+$3+$4+$7+$8}' /proc/stat)
        sleep 5
        after=$(awk '/^cpu /{print $2+$3+$4+$7+$8}' /proc/stat)
        [ $(( (after - before) / 5 )) -lt $(( 2 * $(getconf CLK_TCK) )) ] && return
        echo "   $(date -u +%T): other processes use $(( (after - before) / 5 / $(getconf CLK_TCK) )) CPUs, waiting"
        sleep 25
    done
}

for part in "$@"; do
    wait_until_idle
    echo "== $part, load $(cut -d' ' -f1 /proc/loadavg), $(date -u +%T)"
    case $part in
    runner)
        python3 "$HARNESS/udfbench_runner.py" --build "$BUILD" --experiment "$EXPERIMENT-udfbench-py" --compilers Codon \
            --python-compat --scratch "$SCRATCH/py"
        python3 "$HARNESS/udfbench_runner.py" --build "$BUILD" --experiment "$EXPERIMENT-udfbench-c" --compilers Codon \
            --scratch "$SCRATCH/c"
        python3 "$BENCHMARK/numerics/numerics_bench.py" --build "$BUILD" --experiment "$EXPERIMENT-numerics" --scratch "$SCRATCH"
        ;;
    nes)
        python3 "$HARNESS/udfbench_codon_bench.py" --build "$BUILD" --experiment "$EXPERIMENT-nes-codon" --rounds 1 --scratch "$SCRATCH"
        ;;
    inline)
        for layout in "B w1 p6" "T w16 p16"; do
            python3 "$HARNESS/udf_bench_sweep.py" --build "$BUILD" --experiment "$EXPERIMENT-inline" --layout "$layout" \
                --test "$PWD/nes-systests/benchmark/PythonUdfInline.test" --note "INLINE, $layout"
        done
        ;;
    process)
        python3 "$HARNESS/udf_bench_sweep.py" --build "$BUILD" --experiment "$EXPERIMENT-python-udf" --hybrid \
            --environment NES_UDF_SHARED_PROCESSES=1 --note "PythonUdf.test"
        python3 "$HARNESS/udf_bench_sweep.py" --build "$BUILD" --experiment "$EXPERIMENT-python-udf-process" --hybrid \
            --test "$PWD/nes-systests/benchmark/PythonUdfProcess.test" --environment NES_UDF_SHARED_PROCESSES=1 --note "PythonUdfProcess.test"
        ;;
    shared)
        common=(--build "$BUILD" --experiment "$EXPERIMENT-shared" --memory 8589934592
                --worker-argument=--worker.python_udf.process_nursery=1M --environment NES_UDF_SHARED_PROCESSES=1
                --environment UDF_BENCH_POOL_NODE=0)
        for unused in 0 9 21; do
            python3 "$HARNESS/run_experiment.py" "${common[@]}" --input 480m --layouts "T w2 p16" --udfs native_inc --unused $unused \
                --note "no UDF, $unused unused fields"
            for hybrid in "" --hybrid; do
                python3 "$HARNESS/run_experiment.py" "${common[@]}" --input 480m --layouts "T w2 p16" --udfs inc --unused $unused \
                    --no-calls $hybrid --note "pipeline break only ${hybrid:-arrow}, $unused unused fields"
                python3 "$HARNESS/run_experiment.py" "${common[@]}" --input 480m --layouts "T w2 p16" --udfs inc --unused $unused \
                    $hybrid --note "UDF process ${hybrid:-arrow}, $unused unused fields"
            done
        done
        python3 "$HARNESS/run_experiment.py" "${common[@]}" --input 480m --layouts "S w6 n4 smt" --udfs lcg --reps 2 --note "shared, pool on node 0"
        python3 "$HARNESS/run_experiment.py" "${common[@]}" --input 1920m --layouts "S w6 n4-7 smt" --udfs lcg --note "shared, pool on node 0"
        ;;
    ml)
        source "$BENCHMARK/ml/env.sh"
        python3 "$BENCHMARK/ml/bench.py" --codon-only "$BUILD" "$BENCHMARK/results/$EXPERIMENT-ml-bench.jsonl"
        ;;
    *)
        echo "unknown part $part" >&2
        exit 2
        ;;
    esac
done
