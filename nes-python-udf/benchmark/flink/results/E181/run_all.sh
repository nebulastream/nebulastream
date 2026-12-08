#!/bin/bash
# E181: ML suite (port level) in PyFlink thread and process mode and in NES (e2e_bench.py), CPUs 8-15, one thread / parallelism 1.
# Usage: results/E181/run_all.sh flink|nes   (from nes-python-udf/benchmark/flink, after the commit that this records)
set -u
F=$(cd "$(dirname "$0")/../.." && pwd)
E=$F/results/E181
CASES="$F/../ml/cases/tabular_titanic $F/../ml/cases/text_sst2 $F/../ml/cases/text_minilm $F/../ml/cases/vision_mobilenet"
source $F/../ml/env.sh
cd $F
case $1 in
flink)
    for mode in thread process; do
        taskset -c 8-15 /data-ssd/lukas/flink-ml/venv/bin/python $F/ml_flink.py --experiment E181 --mode $mode --rounds 2 \
            --out $E/flink.jsonl $CASES > $E/flink_$mode.log 2>&1
    done ;;
nes)
    taskset -c 8-15 python3 $F/../ml/e2e_bench.py --experiment E181 $CASES > $E/nes.log 2>&1 ;;
esac
