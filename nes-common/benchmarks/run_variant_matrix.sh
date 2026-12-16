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

# Runs seq-queue-benchmark for all queue variants in the thread placements of the 2-socket, 8-node test machine
# (CPU n and n+1 are SMT siblings, CPUs 0-7 share one L3, node k = CPUs 16k..16k+15, nodes 0-3 = socket 0).
# Usage: run_variant_matrix.sh <seq-queue-benchmark binary> <output csv> [seconds per run] [runs]
set -euo pipefail

binary=$1
out=$2
seconds=${3:-0.5}
runs=${4:-3}
repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
if [[ -n $(git -C "$repo" status --porcelain --untracked-files=no) ]]; then
    echo "uncommitted changes in $repo; commit first so that the results name a commit" >&2
    exit 1
fi

interleave() { paste -d, <(tr , '\n' <<<"$1") <(tr , '\n' <<<"$2") | tr '\n' , | sed 's/,$//'; }
node=$(interleave 0,2,4,6 8,10,12,14)
socket=$(interleave "$(seq -s, 0 2 14)" "$(seq -s, 16 2 30)")
cross=$(interleave "$(seq -s, 0 2 14)" "$(seq -s, 64 2 78)")
allnodes=$(for i in 0 2; do for n in 0 1 2 3 4 5 6 7; do echo $((16 * n + i)); done; done | paste -sd,)

# name | thread counts | CPU list (empty = unpinned)
placements=(
    "smt|2|0,1"
    "ccx|1 2 4|0,2,4,6"
    "node|2 4 8|$node"
    "socket|2 8 16|$socket"
    "cross-socket|2 8 16|$cross"
    "all-nodes|8 16|$allnodes"
    "unpinned|2 8|"
)
# work | chunks
loads=("0|1" "0|4" "200|1")
impls=(old new pad early padearly comb none)

{
    echo "# commit=$(git -C "$repo" rev-parse HEAD) date=$(date -Is) binary=$binary seconds=$seconds runs=$runs"
    echo "# load=$(cut -d' ' -f1-3 /proc/loadavg) numa_balancing=$(cat /proc/sys/kernel/numa_balancing) memory: numactl --membind=0 when pinned"
    echo "placement,impl,work,chunks,threads,run,mops,maxAhead,status"
} >"$out"
for entry in "${placements[@]}"; do
    IFS='|' read -r name threadCounts cpus <<<"$entry"
    for load in "${loads[@]}"; do
        IFS='|' read -r work chunks <<<"$load"
        for threads in $threadCounts; do
            for run in $(seq 1 "$runs"); do
                for impl in "${impls[@]}"; do
                    if [[ -n $cpus ]]; then
                        line=$(numactl --membind=0 "$binary" "$impl" "$threads" "$work" "$seconds" "$chunks" "$cpus" || true)
                    else
                        line=$("$binary" "$impl" "$threads" "$work" "$seconds" "$chunks" || true)
                    fi
                    mops=$(grep -oP 'Mops/s=\K[0-9.]+' <<<"$line")
                    ahead=$(grep -oP 'maxAhead=\K[0-9]+' <<<"$line" || echo "")
                    status=$(grep -oE 'OK|MISMATCH|no queue' <<<"$line" || echo "FAILED")
                    echo "$name,$impl,$work,$chunks,$threads,$run,$mops,$ahead,$status" >>"$out"
                done
            done
        done
    done
    echo "$name done"
done
echo "# load_after=$(cut -d' ' -f1-3 /proc/loadavg)" >>"$out"
