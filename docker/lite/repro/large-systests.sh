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

# Runs the large systests in compiled mode in the build of FLAVOR (lite or standard) and writes the output to a log.
# Build first: lite.sh build systest nes-single-node-worker test-data (test-data downloads several GB once).
# Usage: large-systests.sh <log file>
# Memory: systest starts two workers (source node and sink node), each with its own 16 GiB budget, so the resident set
# reaches about twice the budget; the hash-join Nexmark queries need the full budget. Never run this next to a build.
# DATA overrides the test data directory (default: the build's own), e.g. to give the standard build the lite build's data.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
log=${1:?usage: large-systests.sh <log file>}
export MEMORY=${MEMORY:-44g}
"$HERE/lite.sh" exec env "DATA=${DATA:-}" bash -c '
    cd "$BUILD_DIR"
    rm -rf /tmp/large
    nes-systests/systest/systest -n 1 --workingDir=/tmp/large --data "${DATA:-nes-systests/testdata}" --groups large \
        --query-timeout 1800 --optimizer join_strategy=HASH_JOIN -- \
        --worker.default_query_execution.execution_mode=COMPILER --worker.query_engine.number_of_worker_threads=4 \
        --worker.total_memory_in_bytes=17179869184 --worker.unpooled_memory_fraction=0.25 \
        --worker.default_query_execution.slice_cache.enable_slice_cache=true 2>&1 | grep -v "Skipping file"
    echo "systest exit ${PIPESTATUS[0]}"' > "$log" 2>&1
tr '\r' '\n' < "$log" | grep -E 'PASSED|FAILED|systest exit' | tail -3
