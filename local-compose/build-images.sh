#!/usr/bin/env bash
# Rebuilds nes-worker-dev / nes-cli-dev images from the current
# cmake-build-debug-host binaries. Re-run after every rebuild.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

BUILD_DIR="${NES_BUILD_DIR:-/home/benni/Desktop/nebulastream/cmake-build-debug-host}"

cp "$BUILD_DIR/nes-single-node-worker/nes-single-node-worker" ./nes-single-node-worker
cp "$BUILD_DIR/nes-frontend/apps/nes-cli" ./nes-cli

docker build --pull=false --network=none -t nes-worker-dev -f - . <<'EOF'
FROM nebulastream/nes-runtime-base:latest
COPY nes-single-node-worker /usr/bin
ENTRYPOINT ["nes-single-node-worker"]
EOF

docker build --pull=false --network=none -t nes-cli-dev -f - . <<'EOF'
FROM nebulastream/nes-runtime-base:latest
COPY nes-cli /usr/bin
EOF

rm -f ./nes-single-node-worker ./nes-cli
echo "Built nes-worker-dev and nes-cli-dev"
