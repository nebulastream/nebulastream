#!/bin/bash
# E185 addendum: the same 347 differential cases in PyPy (/usr/bin/pypy3, codon_diff.py --compiler PyPy), pinned to
# CPUs 40-47 so that it does not disturb timing runs on other CPUs. Run from the repository root:
#     nes-python-udf/benchmark/results/E185/run_pypy.sh [JOBS]
set -euo pipefail
JOBS=${1:-4}
FUZZ=nes-python-udf/benchmark/fuzz
OUT=nes-python-udf/benchmark/results/E185
BUILTINS=$(mktemp -d)
trap 'rm -rf "$BUILTINS"' EXIT
python3 -I "$FUZZ/gen_builtins.py" "$BUILTINS" > /dev/null
mapfile -t diff < <(sed "s#^\$BUILTINS#$BUILTINS#" "$FUZZ/cases/diff-compat.cases")
git rev-parse --short HEAD > "$OUT/commit_pypy.txt"
/usr/bin/pypy3 --version > "$OUT/pypy_version.txt" 2>&1
rm -f "$OUT/diff-PyPy.jsonl"
taskset -c 40-47 python3 "$FUZZ/codon_diff.py" --compiler PyPy --jobs "$JOBS" --results "$OUT/diff-PyPy.jsonl" "${diff[@]}" \
    > "$OUT/run-PyPy.log" 2>&1
tail -n 1 "$OUT/run-PyPy.log" | sed "s/^/PyPy: /"
