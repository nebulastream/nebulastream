#!/bin/bash
# E181 breakdown: the model alone, and e2e again in Flink thread mode and NES, after CPUs 8-15 are quiet (wait_quiet.py).
set -u
E=$(cd "$(dirname "$0")" && pwd)
F=$E/../..
source $F/../ml/env.sh
CASES="$F/../ml/cases/tabular_titanic $F/../ml/cases/text_sst2 $F/../ml/cases/text_minilm $F/../ml/cases/vision_mobilenet"
cd $F
python3 $E/wait_quiet.py
taskset -c 8-15 /data-ssd/lukas/flink-ml/venv/bin/python $E/model_only.py --out $E/model_only.jsonl $CASES
taskset -c 8-15 /data-ssd/lukas/flink-ml/venv/bin/python $F/ml_flink.py --experiment E181b --mode thread --shapes e2e --out $E/breakdown_flink.jsonl $CASES > $E/breakdown_flink.log 2>&1
python3 $E/wait_quiet.py
taskset -c 8-15 python3 $F/../ml/e2e_bench.py --experiment E181b --shapes e2e $CASES > $E/breakdown_nes.log 2>&1
taskset -c 8-15 /data-ssd/lukas/flink-ml/venv/bin/python $E/model_only.py --out $E/model_only.jsonl $CASES
