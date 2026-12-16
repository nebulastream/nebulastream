#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Model-checks a sequence queue implementation with GenMC for all scenarios of SeqQueueGenMC.cpp.
# Usage: run_genmc.sh <genmc binary> <new|pad|early|comb> [genmc options]
#   new: nes-common/include/Sequencing/NonBlockingMonotonicSeqQueue.hpp
#   pad, early, comb: VarSeqQueue variants in nes-common/benchmarks/old/Sequencing/VarSeqQueue.hpp
# Default genmc options: -disable-estimation -unroll=8 -nthreads=32. A run that completes no execution counts as a failure
# (the loop bound cut off every execution). Each run stops after GENMC_TIMEOUT seconds (default 1800).
# SCENARIOS and CAPACITIES select runs (default: all).
set -uo pipefail

genmc=$1
queue=$2
shift 2
if [[ $# -eq 0 ]]; then set -- -disable-estimation -unroll=8 -nthreads=32; fi
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)

# GenMC's <atomic> only knows the memory_order_x spelling: respell copies of the headers under test.
include=$(mktemp -d)
trap 'rm -rf "$include"' EXIT
mkdir -p "$include/Sequencing"
for header in "$repo/nes-common/include/Sequencing/NonBlockingMonotonicSeqQueue.hpp" "$repo/nes-common/benchmarks/old/Sequencing/VarSeqQueue.hpp"; do
    if [[ -f $header ]]; then
        sed -E 's/std::memory_order::(relaxed|acquire|release|acq_rel|seq_cst)/std::memory_order_\1/g' "$header" >"$include/Sequencing/$(basename "$header")"
    fi
done

status=0
for scenario in ${SCENARIOS:-1 2 3 4 5 6}; do
    for capacity in ${CAPACITIES:-1 2}; do
        output=$(timeout "${GENMC_TIMEOUT:-1800}" "$genmc" "$@" -- -std=c++20 -I"$here/stub-std" -I"$here/stub" -I"$include" \
            -DQUEUE_$queue -DSCENARIO=$scenario -DCAPACITY=$capacity "$here/SeqQueueGenMC.cpp" 2>&1)
        result=$?
        summary=$(grep -E "complete executions|blocked executions|Error|error:|violation|Assertion|Unfreed|race" <<<"$output" | head -4 | tr '\n' ' ')
        time=$(grep -oE "wall-clock time: [0-9.]+s" <<<"$output")
        echo "$queue scenario $scenario capacity $capacity: exit $result $summary$time"
        if [[ $result -ne 0 ]]; then status=1; fi
        if grep -q "complete executions explored: 0$" <<<"$output"; then
            echo "  -> no execution completed: the loop bound cut off every execution, nothing was checked"
            status=1
        fi
    done
done
exit $status
