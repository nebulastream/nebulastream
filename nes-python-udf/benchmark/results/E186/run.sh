#!/bin/bash
# E186: the 25 UDFBench scalar UDFs in Babelfish (udfbench_babelfish/run.py, no Graal plugins) and in plain GraalPy
# (graalpy_bench.py: the same GraalPy 25.5.5 jars, no Babelfish), with CPython as a reference, on CPUs 24-31, one after
# another, each after CPUs 24-31 were quiet for 60 s. Warm-up 10 s (CPython 1 s), 3 timed rounds, best round.
# Run from the repository root: nes-python-udf/benchmark/results/E186/run.sh [PARTS]
# PARTS: which parts to run, default "babelfish graalpy cpython" (each part starts by removing its own results).
set -euo pipefail
B=nes-python-udf/benchmark
OUT=$B/results/E186
SCRATCH=${SCRATCH:-/dev/shm/e186}
BABELFISH=/data-ssd/lukas/babelfish
JAVA=/home/lukas-ldap.linux/tools/graalvm/bin/java
git rev-parse --short HEAD > "$OUT/commit.txt"
PARTS=${1:-babelfish graalpy cpython}
if [[ " $PARTS " == *" babelfish "* ]]; then
    rm -f "$B/results/E186-babelfish.jsonl"
    python3 "$OUT/wait_quiet.py" 24 31; uptime > "$OUT/uptime_babelfish.txt"
    taskset -c 24-31 python3 $B/udfbench_babelfish/run.py --experiment E186-babelfish --babelfish $BABELFISH --java $JAVA \
    --scratch "$SCRATCH/babelfish" --warmup-seconds 10 > "$OUT/babelfish.log" 2>&1
fi
if [[ " $PARTS " == *" graalpy "* ]]; then
    rm -f "$B/results/E186-graalpy.jsonl"
    python3 "$OUT/wait_quiet.py" 24 31; uptime > "$OUT/uptime_graalpy.txt"
    taskset -c 24-31 python3 $B/udfbench_babelfish/graalpy_bench.py --experiment E186-graalpy --babelfish $BABELFISH --java $JAVA \
    --scratch "$SCRATCH/graalpy" --warmup-seconds 10 > "$OUT/graalpy.log" 2>&1
fi
if [[ " $PARTS " == *" cpython "* ]]; then
    rm -f "$B/results/E186-cpython.jsonl"
    python3 "$OUT/wait_quiet.py" 24 31; uptime > "$OUT/uptime_cpython.txt"
    taskset -c 24-31 python3 $B/udfbench_babelfish/graalpy_bench.py --experiment E186-cpython --babelfish $BABELFISH --java $JAVA \
    --python /usr/bin/python3 --scratch "$SCRATCH/cpython" --warmup-seconds 1 > "$OUT/cpython.log" 2>&1
fi
uptime > "$OUT/uptime_end.txt"
