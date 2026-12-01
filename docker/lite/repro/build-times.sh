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

# Clean worker builds, standard (MLIR and OpenVINO) and lite, one after the other, without ccache and without tests:
# configure, build nes-single-node-worker, then rebuild after touching one source file.
# The build directories cmake-build-time-standard and cmake-build-time-lite are removed and recreated; logs stay in them.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
cd "$(git rev-parse --show-toplevel)"
now() { date +%s.%N; }
for flavor in standard lite; do
    export FLAVOR=$flavor BUILD_DIR=cmake-build-time-$flavor TESTS=OFF
    rm -rf "$BUILD_DIR"
    mkdir -p "$BUILD_DIR"
    t0=$(now)
    "$HERE/lite.sh" configure -DUSE_BUILD_CACHE=OFF -DNES_LOG_LEVEL=ERROR > "$BUILD_DIR/configure.log" 2>&1
    t1=$(now)
    "$HERE/lite.sh" build nes-single-node-worker > "$BUILD_DIR/build.log" 2>&1
    t2=$(now)
    touch nes-query-compiler/src/Phases/LowerToCompiledQueryPlanPhase.cpp
    "$HERE/lite.sh" build nes-single-node-worker > "$BUILD_DIR/rebuild.log" 2>&1
    t3=$(now)
    size=$(stat -c %s "$BUILD_DIR/nes-single-node-worker/nes-single-node-worker")
    awk -v n="$flavor" -v a="$t0" -v b="$t1" -v c="$t2" -v d="$t3" -v s="$size" \
        'BEGIN { printf "%-8s configure %.0f s, clean worker build %.0f s, one-file rebuild %.1f s, binary %.0f MB\n", n, b-a, c-b, d-c, s/1e6 }'
done
