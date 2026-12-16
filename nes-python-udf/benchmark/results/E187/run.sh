#!/usr/bin/env bash
# E187: the UDFBench scalar UDFs in CPython and PyPy, without the query engine, one process per UDF and interpreter,
# pinned to one CPU. Needs the tiny StreamUDFBench data in /dev/shm/streamudfbench-data (harness/get_udfbench_data.sh).
# Usage: results/E187/run.sh   (from nes-python-udf/benchmark)
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
bench=$(cd "$here/../.." && pwd)
out="$here/interpreters.jsonl"
commit=$(git -C "$bench" rev-parse HEAD)
udfs=$(python3 -c "import sys; sys.path.insert(0, '$bench/udfbench_numba'); import udfs; print(' '.join(udfs.UDFS))")
cpu=${CPU:-11}
uptime > "$here/uptime_start.txt"
for interpreter in /usr/bin/python3 /usr/bin/pypy3; do
    for udf in $udfs; do
        line=$(cd "$bench/udfbench_numba" && taskset -c "$cpu" "$interpreter" interpreters.py --budget 10 "$udf")
        echo "{\"experiment\": \"E187\", \"commit\": \"$commit\", \"cpu\": $cpu, \"python\": \"$interpreter\", ${line:1}" | tee -a "$out"
    done
done
uptime > "$here/uptime_end.txt"
