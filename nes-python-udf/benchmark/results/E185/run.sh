#!/bin/bash
# E185: the differential cases (cases/diff-compat.cases, 347) in Babelfish and in plain GraalPy (codon_diff.py
# --compiler GraalPy: the same GraalPy 25.5.5 jars, no Babelfish), at one commit, to see which differences to CPython
# come from GraalPy and which from Babelfish. Run from the repository root:
#     nes-python-udf/benchmark/results/E185/run.sh [JOBS]
set -euo pipefail
JOBS=${1:-4}
FUZZ=nes-python-udf/benchmark/fuzz
OUT=nes-python-udf/benchmark/results/E185
BUILTINS=$(mktemp -d)
trap 'rm -rf "$BUILTINS"' EXIT
python3 -I "$FUZZ/gen_builtins.py" "$BUILTINS" > /dev/null
mapfile -t diff < <(sed "s#^\$BUILTINS#$BUILTINS#" "$FUZZ/cases/diff-compat.cases")
git rev-parse --short HEAD > "$OUT/commit.txt"
for target in GraalPy Babelfish; do
    rm -f "$OUT/diff-$target.jsonl"
    python3 "$FUZZ/codon_diff.py" --compiler "$target" --jobs "$JOBS" --results "$OUT/diff-$target.jsonl" "${diff[@]}" \
        > "$OUT/run-$target.log" 2>&1
    tail -n 1 "$OUT/run-$target.log" | sed "s/^/$target: /"
done
