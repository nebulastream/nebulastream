#!/bin/bash
# E204: perf profile of nes-python-udf-runner (Codon, PYTHON_COMPAT) on one Tuplex benchmark UDF, rows of E203.
# Usage: profile.sh NAME (tuplex_NAME.py: its rows and entry). ENTRYPOINT, IMPORT, RETURNS_OVERRIDE and TAG profile another
# function (variants/e204_parts.py) on the rows of that case. Writes TAG or NAME.report.txt next to this script.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$HERE/../../../..
RUNNER=${RUNNER:-$REPO/cmake-build-relwithdebinfo-libstdcxx-none/nes-python-udf/benchmark/runner/nes-python-udf-runner}
CASES=${CASES:-$REPO/nes-systests/udf/pyudfs/real_udfs/literature}
MODULE=${MODULE:-real_udfs.literature}
IMPORT=${IMPORT:-$REPO/nes-systests/udf/pyudfs}
NAME=$1
WORK=/tmp/E204-work; mkdir -p $WORK
read -r ENTRY ARGS RETURNS < <(python3 -I - "$CASES/tuplex_$NAME.py" "$WORK/$NAME.tsv" "$REPO/nes-python-udf/benchmark/fuzz" <<'PY'
import sys; sys.path.insert(0, sys.argv[3]); import codon_diff
h = codon_diff.parse_case(sys.argv[1]); rows = [r for r in h["inputs"] if None not in r]
rows = rows * -(-200000 // len(rows))
with open(sys.argv[2], "w") as f:
    for r in rows: f.write("\t".join(codon_diff.format_input(v, k) for v, k in zip(r, h["args"])) + "\n")
print(h["entry"], ",".join(h["args"]), h["returns"])
PY
)
ARGV=(); i=0; for k in ${ARGS//,/ }; do ARGV+=(--arg "column:$i:$k"); i=$((i+1)); done
numactl --membind=2 taskset -c 36-39 perf record -q -g --delay ${DELAY_MS:-7000} -o $WORK/$NAME.data -- "$RUNNER" --compiler Codon \
  --entrypoint "${ENTRYPOINT:-$MODULE.tuplex_$NAME.$ENTRY}" --import-path "$IMPORT" --returns ${RETURNS_OVERRIDE:-$RETURNS} --input $WORK/$NAME.tsv \
  --rounds ${ROUNDS:-60} --escaped 1 --compile-cache 0 --python-compat 1 "${ARGV[@]}" > $WORK/$NAME.json
cat $WORK/$NAME.json
perf report -i $WORK/$NAME.data --no-children --addr2line ~/.cargo/bin/addr2line --percent-limit 1 --stdio -g none \
  --sort dso,symbol 2>/dev/null | grep -v "^#" | grep -v "^$" | tr -s " " | sed "s/ - - *$//" > "$HERE/${TAG:-$NAME}.report.txt"
