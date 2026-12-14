#!/bin/bash
# E184: compile time of LPython, Babelfish and HiPy on the synthetic differential cases they compile. One case at a time,
# CPUs 8-15, after they were quiet for 60 s. Usage: run_all.sh LPYTHON_BINARY
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
FUZZ=$HERE/../../fuzz
D=/data-ssd/lukas/lingodb-hipy
LPYTHON=${1:?lpython binary}
WORK=/tmp/E184-work
mkdir -p "$WORK" /tmp/E184-builtins
python3 -I "$FUZZ/gen_builtins.py" /tmp/E184-builtins > /dev/null
python3 "$HERE/make_cases.py" /tmp/E184-builtins
uptime > "$HERE/uptime_start.txt"

python3 "$HERE/wait_quiet.py"
taskset -c 8-15 python3 "$FUZZ/codon_diff.py" --compiler LPython --lpython "$LPYTHON" --jobs 1 --work "$WORK" \
  --results "$HERE/lpython.jsonl" $(cat "$HERE/lpython.cases") > "$HERE/lpython.log" 2>&1

python3 "$HERE/wait_quiet.py"
rm -f "$D/harness/difftests/E184-hipy.jsonl"
docker run --rm -i --cpuset-cpus 8-15 -v $D:$D -v /data-ssd/lukas/claude-worktrees:/data-ssd/lukas/claude-worktrees:ro \
  -e LINGODB_HIPY_PYTHON_BINARY=$D/hipy-venv/bin/python3 -e LINGODB_HIPY_HIPY_DIR=$D/lingo-db/vendored/hipy \
  -e PYTHONPATH=$D/lingo-db/tools/python -e HOME=/tmp -e LINGODB_PARALLELISM=2 -u "$(id -u):$(id -g)" \
  -w $D/lingo-db ghcr.io/lingo-db/lingodb-dev:43a0f11f34e945c0a2217046ba1cf978126dd2e2 \
  $D/hipy-venv/bin/python3 "$FUZZ/hipy_compile_time.py" $D/harness/difftests/work $D/harness/difftests/E184-hipy.jsonl \
  $(cat "$HERE/hipy.ids") > "$HERE/hipy.log" 2>&1
cp "$D/harness/difftests/E184-hipy.jsonl" "$HERE/hipy.jsonl"

python3 "$HERE/wait_quiet.py"
taskset -c 8-15 python3 "$FUZZ/codon_diff.py" --compiler Babelfish --babelfish-timing 3 --jobs 1 --work "$WORK" \
  --results "$HERE/babelfish.jsonl" $(cat "$HERE/babelfish.cases") > "$HERE/babelfish.log" 2>&1
uptime > "$HERE/uptime_end.txt"
