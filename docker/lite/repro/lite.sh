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

# Builds the lite worker prototype from scratch. Run it from the repository root; README.md in this directory explains the steps.
#
# Usage: lite.sh <command> [args]
#   dev-images              build the lite development images from the standard one
#   nautilus                download the nautilus revision of the vcpkg port, apply its patches, build it without MLIR
#   configure [cmake args]  configure the build directory of FLAVOR
#   build [target...]       build targets (default: nes-single-node-worker); CCACHE_DISABLE=1 turns ccache off
#   image                   package the worker image: nebulastream/nes-worker:lite, or :lite-charite
#   exec <cmd...>           run a command in the development container of FLAVOR; the repository is at /tmp/nebulastream,
#                           the build directory in $BUILD_DIR
#   dev-image               print the development image of FLAVOR
#
# Environment:
#   FLAVOR      lite (default); charite, which needs a checkout of prototype/lite-worker-charite; or standard, the regular
#               MLIR and OpenVINO build, as a baseline
#   ARCH        x64 or arm64 (the vcpkg architecture names; default: the architecture of the Docker server)
#   DEV_IMAGE   the standard development image the lite images derive from
#   BUILD_DIR   build directory below the repository root (default: cmake-build-lite, -lite-charite or -standard)
#   TESTS       ON or OFF: configure tests, and for ON the large systests too (default: ON for lite and standard)
#   MEMORY      memory limit of the container (default: 48g)
#   CCACHE_DIR  host ccache directory (default: ~/.cache/ccache)
set -euo pipefail

REPO=$(git rev-parse --show-toplevel)
cd "$REPO"
FLAVOR=${FLAVOR:-lite}
case "$(docker version --format '{{.Server.Arch}}')" in
    amd64) default_arch=x64 ;;
    arm64) default_arch=arm64 ;;
    *) default_arch=unknown ;;
esac
ARCH=${ARCH:-$default_arch}
case "$ARCH" in
    x64|arm64) ;;
    *) echo "ARCH must be x64 or arm64, got '$ARCH'" >&2; exit 2 ;;
esac
DEV_IMAGE=${DEV_IMAGE:-nebulastream/nes-development:52245cedbf8ef5bebeee83a5e7107714a210a9ca39ae9bfbeb164559a2f34043-$ARCH-libcxx-none}
TAG=${DEV_IMAGE##*:}
TAG=${TAG:0:8}
LITE_DEV_IMAGE=nebulastream/nes-development:lite-$TAG
CHARITE_DEV_IMAGE=nebulastream/nes-development:lite-charite-$TAG
MEMORY=${MEMORY:-48g}
CCACHE_DIR=${CCACHE_DIR:-$HOME/.cache/ccache}
CONTAINER_REPO=/tmp/nebulastream
NAUTILUS=cmake-build-nautilus-lite
LITE_ARGS=(-DNES_ENABLE_INFERENCE=OFF -DNES_NAUTILUS_BACKEND=asmjit -DNES_ENABLE_NAUTILUS_INLINING=OFF
    -Dnautilus_DIR="$CONTAINER_REPO/$NAUTILUS/install/lib/cmake/nautilus"
    "-DCMAKE_EXE_LINKER_FLAGS=-Wl,-z,pack-relative-relocs -stdlib=libc++")

case "$FLAVOR" in
    lite) BUILD_DIR=${BUILD_DIR:-cmake-build-lite}; BUILD_IMAGE=$LITE_DEV_IMAGE; FLAVOR_ARGS=("${LITE_ARGS[@]}"); TESTS=${TESTS:-ON} ;;
    charite) BUILD_DIR=${BUILD_DIR:-cmake-build-lite-charite}; BUILD_IMAGE=$CHARITE_DEV_IMAGE; FLAVOR_ARGS=("${LITE_ARGS[@]}"); TESTS=${TESTS:-OFF} ;;
    standard) BUILD_DIR=${BUILD_DIR:-cmake-build-standard}; BUILD_IMAGE=$DEV_IMAGE; FLAVOR_ARGS=(); TESTS=${TESTS:-ON} ;;
    *) echo "FLAVOR must be lite, charite or standard" >&2; exit 2 ;;
esac

# Runs a command in a development container with the repository mounted where the lite build expects it.
in_container() {
    local image=$1; shift
    mkdir -p "$CCACHE_DIR"
    docker run --rm --memory "$MEMORY" --user "$(id -u):$(id -g)" -e HOME=/tmp \
        -v "$REPO:$CONTAINER_REPO" -v "$CCACHE_DIR:/ccache" -e CCACHE_DIR=/ccache -w "$CONTAINER_REPO" \
        -e "BUILD_DIR=$CONTAINER_REPO/$BUILD_DIR" \
        "$image" "$@"
}

command=${1:-}
[ $# -gt 0 ] && shift
case "$command" in
    dev-images)
        docker pull "$DEV_IMAGE"
        docker build --build-arg "DEV_IMAGE=$DEV_IMAGE" --build-arg "ARCH=$ARCH" -t "$LITE_DEV_IMAGE" -f docker/lite/DevelopmentLite.dockerfile docker/lite
        if [ "$FLAVOR" = charite ]; then
            docker build --build-arg "LITE_DEV_IMAGE=$LITE_DEV_IMAGE" -t "$CHARITE_DEV_IMAGE" \
                -f docker/lite/DevelopmentLiteCharite.dockerfile docker/lite
        fi
        ;;
    nautilus)
        portfile=vcpkg/vcpkg-registry/ports/nautilus/portfile.cmake
        ref=$(sed -n 's/^[[:space:]]*REF[[:space:]]\+\([0-9a-f]\{40\}\).*/\1/p' "$portfile")
        sha512=$(sed -n 's/^[[:space:]]*SHA512[[:space:]]\+\([0-9a-f]\{128\}\).*/\1/p' "$portfile")
        rm -rf "$NAUTILUS"
        mkdir -p "$NAUTILUS/src"
        curl -fsSL -o "$NAUTILUS/src.tar.gz" "https://github.com/nebulastream/nautilus/archive/$ref.tar.gz"
        echo "$sha512  $NAUTILUS/src.tar.gz" | sha512sum -c -
        tar -xzf "$NAUTILUS/src.tar.gz" -C "$NAUTILUS/src" --strip-components=1
        for patch in vcpkg/vcpkg-registry/ports/nautilus/*.patch; do
            patch -d "$NAUTILUS/src" -p1 -s < "$patch"
        done
        in_container "$DEV_IMAGE" env "ARCH=$ARCH" bash docker/lite/build-nautilus-lite.sh "$CONTAINER_REPO/$NAUTILUS" "$CONTAINER_REPO"
        ;;
    configure)
        # The large systests download several GB of test data when the test-data target is built.
        tests=(-DNES_ENABLES_TESTS=OFF)
        [ "$TESTS" = ON ] && tests=(-DNES_ENABLES_TESTS=ON -DENABLE_LARGE_TESTS=ON -DNES_SPLIT_TEST_BINARIES=OFF)
        # ccov_serial_pool (cmake/CodeCoverage.cmake) links one executable at a time; parallel links can exhaust memory.
        in_container "$BUILD_IMAGE" cmake -S "$CONTAINER_REPO" -B "$CONTAINER_REPO/$BUILD_DIR" -G Ninja \
            -DCMAKE_BUILD_TYPE=Release "${tests[@]}" -DCMAKE_JOB_POOL_LINK=ccov_serial_pool \
            ${FLAVOR_ARGS[@]+"${FLAVOR_ARGS[@]}"} "$@"
        ;;
    build)
        [ $# -gt 0 ] || set -- nes-single-node-worker
        no_cache=()
        [ -n "${CCACHE_DISABLE:-}" ] && no_cache=(env CCACHE_DISABLE=1)
        in_container "$BUILD_IMAGE" ${no_cache[@]+"${no_cache[@]}"} cmake --build "$CONTAINER_REPO/$BUILD_DIR" --target "$@"
        ;;
    image)
        case "$FLAVOR" in
            lite) dockerfile=docker/lite/WorkerLite.dockerfile; tag=nebulastream/nes-worker:lite ;;
            charite) dockerfile=docker/lite/WorkerLiteCharite.dockerfile; tag=nebulastream/nes-worker:lite-charite ;;
            *) echo "the standard flavor has no image here; CI publishes nebulastream/nes-worker:latest-$ARCH" >&2; exit 2 ;;
        esac
        docker build --build-arg "LIB_IMAGE=$BUILD_IMAGE" -t "$tag" -f "$dockerfile" "$BUILD_DIR/nes-single-node-worker"
        ;;
    exec)
        in_container "$BUILD_IMAGE" "$@"
        ;;
    dev-image)
        echo "$BUILD_IMAGE"
        ;;
    *)
        sed -n '14,34p' "$0" | sed 's/^# \{0,1\}//'
        exit 2
        ;;
esac
