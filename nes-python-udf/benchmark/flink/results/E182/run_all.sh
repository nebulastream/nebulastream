#!/bin/bash
# E182: breakdown of pre + model + post. Flink e2e with --profile (pre, model and post timed inside the UDF, same run), thread
# and process mode; NES e2e_bench.py all shapes (model = e2e - pre - post). Both after quiet CPUs 8-15, sources in whole
# multiples of the input rows. Usage: results/E182/run_all.sh (from nes-python-udf/benchmark/flink, after the commit it records)
set -u
E=$(cd "$(dirname "$0")" && pwd)
F=$E/../..
source $F/../ml/env.sh
CASES="$F/../ml/cases/tabular_titanic $F/../ml/cases/text_sst2 $F/../ml/cases/text_minilm $F/../ml/cases/vision_mobilenet"
cd $F
for mode in thread process; do
    python3 $E/wait_quiet.py
    taskset -c 8-15 /data-ssd/lukas/flink-ml/venv/bin/python $F/ml_flink.py --experiment E182 --mode $mode --shapes e2e --profile \
        --rounds 2 --out $E/flink.jsonl $CASES > $E/flink_$mode.log 2>&1
done
python3 $E/wait_quiet.py
taskset -c 8-15 python3 $F/../ml/e2e_bench.py --experiment E182 $CASES > $E/nes.log 2>&1
