#!/bin/bash
# Runs each cases/<name>.py `f(text)` on the rows of a TSV with the runner and with python3, prints ok or DIFF.
# Usage: run_cases.sh RUNNER CASE_DIR ROWS WORK_DIR [PREFIX]
# The environment variable RUNNER_ARGS adds runner options (e.g. --library-path, --overlay-path).
set -u
RUNNER=$1; CASES=$2; ROWS=$3; WORK=$4; PREFIX=${5:-case}
mkdir -p "$WORK"
for f in "$CASES"/*.py; do
  n=$(basename "$f" .py); m="${PREFIX}_$n"
  cp "$f" "$WORK/$m.py"
  want=$(python3 -c "
import sys; sys.path.insert(0, '$CASES'); import $n
print('|'.join($n.f(l) for l in open('$ROWS').read().split('\n')[:-1]))")
  rm -f "$WORK/$m.out"
  "$RUNNER" --compiler Codon --entrypoint "$m.f" --import-path "$WORK" --returns VARSIZED --input "$ROWS" --rounds 0 \
    --escaped 1 --output "$WORK/$m.out" --compile-cache 0 --arg column:0:VARSIZED --python-compat 1 ${RUNNER_ARGS:-} > "$WORK/$m.log" 2>&1
  if [ -s "$WORK/$m.out" ] || grep -q '"rows"' "$WORK/$m.log"; then
    got=$(paste -sd'|' "$WORK/$m.out")
    [ "$got" = "$want" ] && echo "$n ok" || echo "$n DIFF cpython=$want codon=$got"
  else
    echo "$n reject $(grep -o 'Could not parse.*' "$WORK/$m.log" | cut -c28-200)"
  fi
done
