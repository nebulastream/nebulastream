#!/usr/bin/env bash
# Builds nes-single-node-worker / nes-cli inside the local development image and
# packages them as nes-worker-dev / nes-cli-dev (same images as build-images.sh,
# but self-contained: no host toolchain, no dependency on build-images.sh).
# The dev image (install-local-docker-environment.sh) and
# nebulastream/nes-runtime-base:latest must already exist locally.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEV_IMAGE="${NES_DEV_IMAGE:-nebulastream/nes-development:local}"
RUNTIME_BASE="${NES_RUNTIME_BASE_IMAGE:-nebulastream/nes-runtime-base:latest}"
BUILD_SUBDIR="${NES_BUILD_SUBDIR:-cmake-build-debug}"
BUILD_DIR="$ROOT/$BUILD_SUBDIR"

docker image inspect "$DEV_IMAGE" >/dev/null 2>&1 \
  || { echo "Missing $DEV_IMAGE; run scripts/install-local-docker-environment.sh" >&2; exit 1; }
docker image inspect "$RUNTIME_BASE" >/dev/null 2>&1 \
  || { echo "Missing $RUNTIME_BASE; docker pull it first" >&2; exit 1; }

# Run as the calling user so build artifacts in the bind mount are not root-owned.
run() {
  docker run --rm --user "$(id -u):$(id -g)" --workdir "$ROOT" -v "$ROOT:$ROOT" "$DEV_IMAGE" "$@"
}

[ -f "$BUILD_DIR/build.ninja" ] || run cmake -B "$BUILD_DIR" -G Ninja \
  -DCMAKE_BUILD_TYPE=Debug -DNES_ENABLE_FAULT_TESTING=ON

run cmake --build "$BUILD_DIR" -j --target nes-single-node-worker nes-cli

# Image build context containing only the two binaries.
CTX="$(mktemp -d)"
trap 'rm -rf "$CTX"' EXIT
cp "$BUILD_DIR/nes-single-node-worker/nes-single-node-worker" "$CTX/nes-single-node-worker"
cp "$BUILD_DIR/nes-frontend/apps/nes-cli" "$CTX/nes-cli"

docker build --pull=false --network=none -t nes-worker-dev -f - "$CTX" <<EOF
FROM $RUNTIME_BASE
COPY nes-single-node-worker /usr/bin
ENTRYPOINT ["nes-single-node-worker"]
EOF

docker build --pull=false --network=none -t nes-cli-dev -f - "$CTX" <<EOF
FROM $RUNTIME_BASE
COPY nes-cli /usr/bin
EOF

echo "Built nes-worker-dev and nes-cli-dev"
