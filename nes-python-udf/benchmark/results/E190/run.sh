#!/usr/bin/env bash
# E190: the UDFBench scalar UDFs in HiPy without a LingoDB query: HiPy's MLIR lowered with LingoDB's passes to an object
# file, called in a loop over rows in memory as nes-python-udf-runner calls Codon and Numba (udfbench_hipy/hipy_runner.py).
# Same rows as E187 and E188. Round 0, then 3 timed rounds or more until they take 0.2 s. One process per UDF, one LingoDB worker, pinned to one CPU.
# Needs the tiny StreamUDFBench data in /dev/shm/streamudfbench-data and the HiPy setup in /data-ssd/lukas/lingodb-hipy.
# Usage: results/E190/run.sh [UDF ...]   (from nes-python-udf/benchmark)
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
bench=$(cd "$here/../.." && pwd)
D=/data-ssd/lukas/lingodb-hipy
work=$D/harness/hipy-runner
mkdir -p "$work"
cpu=${CPU:-11}
uptime > "$here/uptime_start.txt"
rm -f "$work/E190.jsonl"
docker run --rm -i --cpuset-cpus "$cpu" -v $D:$D -v /data-ssd/lukas/claude-worktrees:/data-ssd/lukas/claude-worktrees:ro \
  -v /dev/shm/streamudfbench-data:/dev/shm/streamudfbench-data:ro \
  -e PYTHONPATH=$D/lingo-db/tools/python -e HOME=/tmp -e ROUNDS=${ROUNDS:-3} -e MIN_SECONDS=${MIN_SECONDS:-0.2} -u "$(id -u):$(id -g)" \
  ghcr.io/lingo-db/lingodb-dev:43a0f11f34e945c0a2217046ba1cf978126dd2e2 \
  $D/hipy-venv/bin/python3 "$bench/udfbench_hipy/hipy_runner.py" "$work" "$work/E190.jsonl" "$@" > "$here/run.log" 2>&1
commit=$(git -C "$bench" rev-parse HEAD)
python3 -c "
import json
for line in open('$work/E190.jsonl'):
    print(json.dumps({'experiment': 'E190', 'commit': '$commit', 'cpu': $cpu, **json.loads(line)}))
" > "$here/hipy_runner.jsonl"
uptime > "$here/uptime_end.txt"
