#!/usr/bin/env bash
# E188: the UDFBench scalar UDFs in HiPy (LingoDB, LANGUAGE hipy), one process per UDF, one LingoDB thread, pinned to one CPU.
# Same rows as E187 (interpreters.py). Needs the tiny StreamUDFBench data in /dev/shm/streamudfbench-data and the HiPy setup
# in /data-ssd/lukas/lingodb-hipy (lingodb-dev image, hipy venv).
# Usage: results/E188/run.sh [UDF ...]   (from nes-python-udf/benchmark)
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
bench=$(cd "$here/../.." && pwd)
D=/data-ssd/lukas/lingodb-hipy
work=$D/harness/udfbench
mkdir -p "$work"
cpu=${CPU:-11}
uptime > "$here/uptime_start.txt"
rm -f "$work/E188.jsonl"
docker run --rm -i --cpuset-cpus "$cpu" -v $D:$D -v /data-ssd/lukas/claude-worktrees:/data-ssd/lukas/claude-worktrees:ro \
  -v /dev/shm/streamudfbench-data:/dev/shm/streamudfbench-data:ro \
  -e LINGODB_HIPY_PYTHON_BINARY=$D/hipy-venv/bin/python3 -e LINGODB_HIPY_HIPY_DIR=$D/lingo-db/vendored/hipy \
  -e PYTHONPATH=$D/lingo-db/tools/python -e HOME=/tmp -e LINGODB_PARALLELISM=1 -u "$(id -u):$(id -g)" \
  -w $D/lingo-db ghcr.io/lingo-db/lingodb-dev:43a0f11f34e945c0a2217046ba1cf978126dd2e2 \
  $D/hipy-venv/bin/python3 "$bench/udfbench_numba/hipy_udfbench.py" "$work" "$work/E188.jsonl" "$@" > "$here/run.log" 2>&1
commit=$(git -C "$bench" rev-parse HEAD)
python3 -c "
import json, sys
for line in open('$work/E188.jsonl'):
    print(json.dumps({'experiment': 'E188', 'commit': '$commit', 'cpu': $cpu, **json.loads(line)}))
" > "$here/hipy.jsonl"
uptime > "$here/uptime_end.txt"
