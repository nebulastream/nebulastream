#!/bin/bash
# E185: the 25 UDFBench scalar UDFs in Babelfish (udfbench_babelfish/run.py, no Graal plugins) and in plain GraalPy
# (graalpy_bench.py: the same GraalPy 25.5.5 jars, no Babelfish), with CPython as a reference, on CPUs 8-15, one after
# another, each after CPUs 8-15 were quiet for 60 s. Warm-up 10 s (CPython 1 s), 3 timed rounds, best round.
# Run from the repository root: nes-python-udf/benchmark/results/E185/run.sh
set -euo pipefail
B=nes-python-udf/benchmark
OUT=$B/results/E185
SCRATCH=${SCRATCH:-/dev/shm/e185}
BABELFISH=/data-ssd/lukas/babelfish
JAVA=/home/lukas-ldap.linux/tools/graalvm/bin/java
git rev-parse --short HEAD > "$OUT/commit.txt"
rm -f "$B/results/E185-babelfish.jsonl" "$B/results/E185-graalpy.jsonl" "$B/results/E185-cpython.jsonl"
python3 "$OUT/wait_quiet.py"; uptime > "$OUT/uptime_babelfish.txt"
taskset -c 8-15 python3 $B/udfbench_babelfish/run.py --experiment E185-babelfish --babelfish $BABELFISH --java $JAVA \
    --scratch "$SCRATCH/babelfish" --warmup-seconds 10 > "$OUT/babelfish.log" 2>&1
python3 "$OUT/wait_quiet.py"; uptime > "$OUT/uptime_graalpy.txt"
taskset -c 8-15 python3 $B/udfbench_babelfish/graalpy_bench.py --experiment E185-graalpy --babelfish $BABELFISH --java $JAVA \
    --scratch "$SCRATCH/graalpy" --warmup-seconds 10 > "$OUT/graalpy.log" 2>&1
python3 "$OUT/wait_quiet.py"; uptime > "$OUT/uptime_cpython.txt"
taskset -c 8-15 python3 $B/udfbench_babelfish/graalpy_bench.py --experiment E185-cpython --babelfish $BABELFISH --java $JAVA \
    --python /usr/bin/python3 --scratch "$SCRATCH/cpython" --warmup-seconds 1 > "$OUT/cpython.log" 2>&1
uptime > "$OUT/uptime_end.txt"
