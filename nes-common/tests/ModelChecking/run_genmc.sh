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

# Model-checks NonBlockingMonotonicSeqQueue with GenMC for all scenarios of SeqQueueGenMC.cpp.
# Usage: run_genmc.sh <genmc binary> [queue include dir (default: this repository's nes-common/include)] [genmc options]
# Default genmc options: -disable-estimation -unroll=8 -nthreads=32. Loops must be bounded (the CAS retry loops are not),
# and a bound below 8 cuts off every execution of scenario 4. A run that completes no execution counts as a failure.
# Each run stops after GENMC_TIMEOUT seconds (default 1800, exit 124). SCENARIOS and CAPACITIES select runs (default: all).
set -uo pipefail

genmc=$1
here=$(cd "$(dirname "$0")" && pwd)
include=${2:-$here/../../include}
shift $(( $# >= 2 ? 2 : 1 ))
if [[ $# -eq 0 ]]; then set -- -disable-estimation -unroll=8 -nthreads=32; fi
summary_time() { grep -E "wall-clock" <<<"$1" | grep -oE "[0-9.]+s"; }
status=0
for scenario in ${SCENARIOS:-1 2 3 4 5 6}; do
    for capacity in ${CAPACITIES:-1 2}; do
        output=$(timeout "${GENMC_TIMEOUT:-1800}" "$genmc" "$@" -- -std=c++20 -I"$here/stub-std" -I"$here/stub" -I"$include" -DSCENARIO=$scenario -DCAPACITY=$capacity "$here/SeqQueueGenMC.cpp" 2>&1)
        result=$?
        summary=$(grep -E "complete executions|blocked executions|Error|error:|violation|Assertion|Unfreed|race" <<<"$output" | head -4 | tr '\n' ' ')
        echo "scenario $scenario capacity $capacity: exit $result $summary$(summary_time "$output")"
        if [[ $result -ne 0 ]]; then status=1; fi
        if grep -q "complete executions explored: 0$" <<<"$output"; then
            echo "  -> no execution completed: the loop bound cut off every execution, nothing was checked"
            status=1
        fi
    done
done
exit $status
