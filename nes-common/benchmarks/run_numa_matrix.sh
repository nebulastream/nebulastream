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

# Runs monotonic-seq-queue-benchmark for all thread placements of the 2-socket, 8-node test machine
# (CPU n and n+1 are SMT siblings, CPUs 0-7 share one L3, node k = CPUs 16k..16k+15, nodes 0-3 = socket 0).
# Usage: run_numa_matrix.sh <benchmark binary> <output dir> [sequences] [runs]
set -euo pipefail

binary=$1
out=$2
sequences=${3:-500000}
runs=${4:-5}
repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)

if [[ -n $(git -C "$repo" status --porcelain --untracked-files=no) ]]; then
    echo "uncommitted changes in $repo; commit first so that the results name a commit" >&2
    exit 1
fi
mkdir -p "$out"

# every n-th CPU from a list
seq_list() { seq -s, "$@"; }
interleave() { paste -d, <(tr , '\n' <<<"$1") <(tr , '\n' <<<"$2") | tr '\n' , | sed 's/,$//'; }

ccx=0,2,4,6
node=$(interleave 0,2,4,6 8,10,12,14)
socket=$(interleave "$(seq_list 0 2 14)" "$(seq_list 16 2 30)")
cross=$(interleave "$(seq_list 0 2 14)" "$(seq_list 64 2 78)")
allnodes=$(for i in 0 2; do for n in 0 1 2 3 4 5 6 7; do echo $((16 * n + i)); done; done | paste -sd,)

# name | thread counts | CPU list (empty = unpinned) | numactl memory policy
scenarios=(
    "smt|2|0,1|--membind=0"
    "ccx|1,2,4|$ccx|--membind=0"
    "node|2,4,8|$node|--membind=0"
    "node-smt|16|$(seq_list 0 15)|--membind=0"
    "socket|2,4,8,16|$socket|--membind=0"
    "cross-socket|2,4,8,16|$cross|--membind=0"
    "all-nodes|8,16|$allnodes|--membind=0"
    "unpinned|1,2,4,8,16||"
)

hint_faults() { awk '/^numa_hint_faults /{print $2}' /proc/vmstat; }

for entry in "${scenarios[@]}"; do
    IFS='|' read -r name threads cpus membind <<<"$entry"
    file=$out/$name.csv
    {
        echo "# commit=$(git -C "$repo" rev-parse HEAD) date=$(date -Is) host=$(hostname)"
        echo "# binary=$binary sequences=$sequences runs=$runs threads=$threads cpus=${cpus:-none} numactl=${membind:-none}"
        echo "# load=$(cut -d' ' -f1-3 /proc/loadavg) numa_balancing=$(cat /proc/sys/kernel/numa_balancing) numa_hint_faults_before=$(hint_faults)"
    } >"$file"
    if [[ -n $membind ]]; then
        numactl "$membind" "$binary" "$sequences" "$runs" "$threads" "$cpus" | sed "s/^/$name,/" >>"$file"
    else
        "$binary" "$sequences" "$runs" "$threads" | sed "s/^/$name,/" >>"$file"
    fi
    echo "# numa_hint_faults_after=$(hint_faults) load_after=$(cut -d' ' -f1-3 /proc/loadavg)" >>"$file"
    echo "$name done"
done
