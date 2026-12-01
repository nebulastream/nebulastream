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

# Measures the plugin edit cycle on the lite build and checks that the edit reaches the running container:
#   1. applies edit-cycle/tcp-marker.patch (the TCP sink sends a marker line when it connects),
#   2. times the worker rebuild (ccache off) and the image build,
#   3. runs a generator -> TCP sink query on the new image and on nebulastream/nes-worker:lite (the image without the edit),
#   4. reverts the patch and rebuilds,
#   5. with --touch, times a rebuild after touching each file in TOUCH_FILES.
# Run from the repository root after `lite.sh build nes-single-node-worker nes-cli` and `lite.sh image`.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(git rev-parse --show-toplevel)
cd "$REPO"
LITE="$HERE/lite.sh"
export FLAVOR=lite
BUILD_DIR=${BUILD_DIR:-cmake-build-lite}
export BUILD_DIR
LITE_DEV_IMAGE=$("$LITE" dev-image)
LOG=$(mktemp)
TOUCH_FILES=(
    nes-plugins/Sinks/MQTTSink/MQTTSink.cpp
    nes-plugins/Sources/MQTTSource/MQTTSource.cpp
    nes-input-formatters/src/CSVInputFormatIndexer.cpp
    nes-plugins/InputFormatters/JSONInputFormatter/SIMDJSONInputFormatIndexer.cpp
    nes-plugins/Sinks/TCPSink/TCPSink.hpp
    nes-sources/include/Sources/Source.hpp
)

now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN { printf "%.1f", b - a }'; }
timed_build() { CCACHE_DISABLE=1 "$LITE" build nes-single-node-worker > "$1" 2>&1; }

run_query() {  # run_query <worker image>: prints what the TCP listener received
    docker rm -f ec-worker ec-listener > /dev/null 2>&1 || true
    docker network create ec-net > /dev/null 2>&1 || true
    docker run -d --name ec-listener --network ec-net --network-alias listener -v "$HERE/edit-cycle:/h:ro" \
        python:3.12-alpine python -u /h/listener.py > /dev/null
    docker run -d --name ec-worker --network ec-net --network-alias nes-worker "$1" -- --grpc=0.0.0.0:8080 > /dev/null
    sleep 2
    docker run --rm --network ec-net -v "$REPO/$BUILD_DIR/nes-frontend/apps/nes-cli:/nes-cli:ro" \
        -v "$HERE/edit-cycle/topology.yaml:/topology.yaml:ro" "$LITE_DEV_IMAGE" /nes-cli -t /topology.yaml start \
        "SELECT ID, VALUE FROM STREAM INTO TCP('CSV' AS \"SINK\".\"OUTPUT_FORMAT\", 'nes-worker:8080' AS \"SINK\".\"HOST\", 'listener' AS \"SINK\".\"SOCKET_HOST\", '5000' AS \"SINK\".\"SOCKET_PORT\")" \
        > /dev/null
    sleep 3
    docker logs ec-listener 2>&1
    docker rm -f ec-worker ec-listener > /dev/null
    docker network rm ec-net > /dev/null
}

echo "catch-up build (not timed)"
"$LITE" build nes-single-node-worker nes-cli > /dev/null

patch -p1 -s < "$HERE/edit-cycle/tcp-marker.patch"
trap 'patch -p1 -R -s < "$HERE/edit-cycle/tcp-marker.patch"' EXIT
t=$(now); timed_build "$LOG"; build_seconds=$(since "$t")
t=$(now)
docker build -q --build-arg "LIB_IMAGE=$LITE_DEV_IMAGE" -t nebulastream/nes-worker:lite-edit-cycle \
    -f docker/lite/WorkerLite.dockerfile "$BUILD_DIR/nes-single-node-worker" > /dev/null
image_seconds=$(since "$t")
echo "TCPChannel.cpp edited: worker rebuild ${build_seconds} s ($(grep -c 'Building CXX' "$LOG") files compiled), image ${image_seconds} s"
echo "--- edited image (expect EDIT-CYCLE-MARKER before the rows):"
run_query nebulastream/nes-worker:lite-edit-cycle
if docker image inspect nebulastream/nes-worker:lite > /dev/null 2>&1; then
    echo "--- nebulastream/nes-worker:lite, built before the edit (expect no marker):"
    run_query nebulastream/nes-worker:lite
fi
docker rmi nebulastream/nes-worker:lite-edit-cycle > /dev/null

patch -p1 -R -s < "$HERE/edit-cycle/tcp-marker.patch"
trap - EXIT
echo "reverted the edit; rebuilding (not timed)"
"$LITE" build nes-single-node-worker > /dev/null

if [ "${1:-}" = --touch ]; then
    for file in "${TOUCH_FILES[@]}"; do
        touch "$file"
        t=$(now); timed_build "$LOG"
        echo "$file touched: worker rebuild $(since "$t") s ($(grep -c 'Building CXX' "$LOG") files compiled)"
    done
fi
rm -f "$LOG"
