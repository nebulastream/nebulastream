#!/bin/sh
# E183: the titanic case in eKuiper 2.4.5 (patched onnx, onnxruntime 1.32.0 on one thread), all shapes.
# Needs kuiperd from ../../setup/start_kuiperd_onnx.sh. Starts after CPUs 8-15 were quiet for 60 s.
set -e
HERE=$(cd "$(dirname "$0")" && pwd)
PY=/data-ssd/lukas/ekuiper/venv/bin/python
"$PY" "$HERE/wait_quiet.py"
uptime | tee "$HERE/uptime_start.txt"
"$PY" "$HERE/../../ekuiper_bench.py" --experiment E183 --out "$HERE/ekuiper.jsonl" --shapes sql,ident,pre,post,model,e2e \
  --large 34000 --rounds 2 2>&1 | tee "$HERE/run.log"
uptime | tee "$HERE/uptime_end.txt"
