#!/bin/bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The Codon regression of the FINDINGS experiments: the real UDFs, the differential cases (PYTHON_COMPAT), the repros,
# the urllib.parse trial (CPython's library from /usr/lib/python3.14 with the overlays) and the UDFs of the benchmark
# suite (UDFBench and the micro UDFs of benchmark/PythonUdf*.test, cases/benchmark.json, with sampled input rows).
#
# Usage, from the repository root:
#     nes-python-udf/benchmark/fuzz/regression.sh BUILD_DIR EXPERIMENT [RESULTS_DIR]
# writes RESULTS_DIR/EXPERIMENT-{real-udfs-codon,diff-codon-compat,repros-codon,urllib-codon,benchmark-codon}.jsonl
# (default RESULTS_DIR:
# nes-python-udf/benchmark/results) and prints the counts of each set.
#
# cases/diff-compat.cases names the generated builtin cases as $BUILTINS/<name>: gen_builtins.py writes them again into a
# temporary directory for each run.
set -euo pipefail

if [ $# -lt 2 ]; then
    echo "usage: $0 BUILD_DIR EXPERIMENT [RESULTS_DIR]" >&2
    exit 2
fi
BUILD=$1
EXPERIMENT=$2
RESULTS=${3:-nes-python-udf/benchmark/results}
FUZZ=nes-python-udf/benchmark/fuzz
mkdir -p "$RESULTS"

BUILTINS=$(mktemp -d)
trap 'rm -rf "$BUILTINS"' EXIT
python3 -I "$FUZZ/gen_builtins.py" "$BUILTINS" > /dev/null
BENCHMARK=$(mktemp -d)
trap 'rm -rf "$BUILTINS" "$BENCHMARK"' EXIT
python3 -I "$FUZZ/gen_benchmark_cases.py" "$BENCHMARK" > /dev/null

run() {
    local name=$1
    shift
    rm -f "$RESULTS/$EXPERIMENT-$name.jsonl"
    python3 "$FUZZ/codon_diff.py" --build "$BUILD" --results "$RESULTS/$EXPERIMENT-$name.jsonl" "$@" | tail -n 1 \
        | sed "s/^/$name: /"
}

mapfile -t real < "$FUZZ/cases/real-udfs.cases"
mapfile -t diff < <(sed "s#^\$BUILTINS#$BUILTINS#" "$FUZZ/cases/diff-compat.cases")
mapfile -t urllib < "$FUZZ/cases/urllib.cases"

run real-udfs-codon "${real[@]}"
run diff-codon-compat "${diff[@]}"
run repros-codon "$FUZZ"/repros/*.py
NES_CODON_PYTHON_PATH="$PWD/$FUZZ/pylib:/usr/lib/python3.14" \
    NES_CODON_PYTHON_OVERLAYS="$PWD/nes-python-udf/codon-overlays/cpython-3.14" run urllib-codon "${urllib[@]}"
run benchmark-codon "$BENCHMARK"/*.py
