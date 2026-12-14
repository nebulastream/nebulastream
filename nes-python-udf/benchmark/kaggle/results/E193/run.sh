#!/bin/bash
# E193: cold Codon compiles of the 18 Python UDFs of the Kaggle M5 query. Each test file is a fresh systest process, compile cache off,
# CPUs $CPUS (default 36-39, NUMA node 2, memory bound there), one warm-up run and 2 measured runs. isolated/: one UDF per process; all_in_order.test: all in the order of the query.
set -euo pipefail
CPUS=${CPUS:-36-39}
NODE=${NODE:-2}
HERE=$(cd "$(dirname "$0")" && pwd)
KAGGLE=$HERE/../..
BUILD=$(cd "$KAGGLE/../../../cmake-build-relwithdebinfo-libstdcxx-none" && pwd)
python3 "$HERE/make_tests.py"
QUIET_CPUS=$CPUS python3 "$HERE/wait_quiet.py"
uptime > "$HERE/uptime_start.txt"
cd "$KAGGLE"
numactl --membind=$NODE python3 ../harness/compile_order.py --build "$BUILD" --out "$HERE/compiles.jsonl" --runs 2 --cpus "$CPUS" --import-path udfs \
    "$HERE"/isolated/*.test "$HERE/all_in_order.test" > "$HERE/run.log" 2>&1
uptime > "$HERE/uptime_end.txt"
