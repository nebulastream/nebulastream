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

# Builds the lite Pong image (nautilus' asmjit backend, no LLVM/MLIR): nebulastream/pong:lite-dev. Run it from the
# repository, after step 1 of demo/pong/README.md ("Building the NES image") built nes-pong-development:local.
#
# Usage: docker/pong/build-lite.sh [all | dev-image | nautilus | configure | build | image]   (default: all)
#
#   dev-image  nes-pong-lite-development:local, the development image without vcpkg's nautilus package
#   nautilus   downloads, patches and builds nautilus without its MLIR backend
#   configure  configures NES with the asmjit backend against that nautilus
#   build      builds nes-single-node-worker and nes-cli
#   image      packages them with docker/pong/Pong.dockerfile
#
# Environment:
#   ARCH        x64 or arm64 (default: the architecture of the Docker server)
#   BUILD_DIR   the NES build directory, relative to the repository (default: cmake-build-pong-lite); nautilus is
#               built in $BUILD_DIR-nautilus
#   TAG         the image to build (default: nebulastream/pong:lite-dev)
#   DEV_IMAGE   the development image of README step 1 (default: nes-pong-development:local)
#   CMAKE_BUILD_PARALLEL_LEVEL   compile jobs, if the default (all cores) runs out of memory
set -euo pipefail

# NES's vcpkg port pins a nautilus whose asmjit backend miscompiles on arm64; 9b9ce3cd (nebulastream/nautilus#556)
# fixes that, and nautilus-patches/ fixes two more arm64 bugs (nebulastream/nautilus#602). Drop both, and build from
# the port's commit, once the port contains them.
NAUTILUS_REF=9b9ce3cd99ed817f26cf22235a50a5255578cf18
NAUTILUS_SHA512=581f0e7c7a63094bdeb93b978f9b4949d07b633afbc30b9d578eb5f4d927f677b3159469f569041881c3ad22492de3c0e7708b83f644d49fa7dc93332902eeee

REPO=$(git rev-parse --show-toplevel)
cd "$REPO"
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
BUILD_DIR=${BUILD_DIR:-cmake-build-pong-lite}
NAUTILUS=$BUILD_DIR-nautilus
TAG=${TAG:-nebulastream/pong:lite-dev}
# Local tags, deliberately outside the nebulastream/ namespace, so that they cannot be pushed to CI's repositories.
DEV_IMAGE=${DEV_IMAGE:-nes-pong-development:local}
LITE_DEV_IMAGE=nes-pong-lite-development:local
CONTAINER_REPO=/tmp/nebulastream
CCACHE_DIR=${CCACHE_DIR:-$HOME/.cache/ccache}

# Runs a command in the lite development image, with the repository mounted at $CONTAINER_REPO.
in_container() {
    local mounts=(-v "$REPO:$CONTAINER_REPO")
    # In a git worktree, .git points into the main repository's .git by absolute path. Configuring runs git
    # (scripts/hash_dependencies.sh), so that directory is mounted at the same path.
    local common
    common=$(cd "$(git rev-parse --git-common-dir)" && pwd)
    case "$common" in
        "$REPO"/*) ;;
        *) mounts+=(-v "$common:$common") ;;
    esac
    local env=(-e HOME=/tmp -e CCACHE_DIR=/ccache
        -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0='*')
    [ -n "${CMAKE_BUILD_PARALLEL_LEVEL:-}" ] && env+=(-e "CMAKE_BUILD_PARALLEL_LEVEL=$CMAKE_BUILD_PARALLEL_LEVEL")
    mkdir -p "$CCACHE_DIR"
    docker run --rm --user "$(id -u):$(id -g)" "${env[@]}" "${mounts[@]}" -v "$CCACHE_DIR:/ccache" \
        -w "$CONTAINER_REPO" "$LITE_DEV_IMAGE" "$@"
}

sha512_of() {
    if command -v sha512sum > /dev/null; then sha512sum "$1"; else shasum -a 512 "$1"; fi | cut -d' ' -f1
}

dev_image() {
    if ! docker image inspect "$DEV_IMAGE" > /dev/null 2>&1; then
        echo "$DEV_IMAGE does not exist: build it first (demo/pong/README.md, step 1)" >&2
        exit 1
    fi
    # Without vcpkg's nautilus package: its headers would be included next to those of the nautilus built here.
    docker build --build-arg "DEV_IMAGE=$DEV_IMAGE" --build-arg "ARCH=$ARCH" -t "$LITE_DEV_IMAGE" \
        -f docker/lite/DevelopmentLite.dockerfile docker/lite
}

build_nautilus() {
    mkdir -p "$NAUTILUS"
    curl -fsSL -o "$NAUTILUS/src.tar.gz" "https://github.com/nebulastream/nautilus/archive/$NAUTILUS_REF.tar.gz"
    if [ "$(sha512_of "$NAUTILUS/src.tar.gz")" != "$NAUTILUS_SHA512" ]; then
        echo "the nautilus sources ($NAUTILUS/src.tar.gz) do not have the expected SHA512" >&2
        exit 1
    fi
    rm -rf "$NAUTILUS/src"
    mkdir "$NAUTILUS/src"
    tar -xzf "$NAUTILUS/src.tar.gz" -C "$NAUTILUS/src" --strip-components=1
    for patch in vcpkg/vcpkg-registry/ports/nautilus/*.patch docker/pong/nautilus-patches/*.patch; do
        patch -d "$NAUTILUS/src" -p1 -s < "$patch"
    done
    in_container env "ARCH=$ARCH" bash docker/lite/build-nautilus-lite.sh "$CONTAINER_REPO/$NAUTILUS" "$CONTAINER_REPO"
}

configure() {
    in_container cmake -S "$CONTAINER_REPO" -B "$CONTAINER_REPO/$BUILD_DIR" -G Ninja -DCMAKE_BUILD_TYPE=Release \
        -DNES_ENABLES_TESTS=OFF -DENABLE_LARGE_TESTS=OFF -DNES_ENABLE_INFERENCE=OFF \
        -DNES_NAUTILUS_BACKEND=asmjit -DNES_ENABLE_NAUTILUS_INLINING=OFF \
        -Dnautilus_DIR="$CONTAINER_REPO/$NAUTILUS/install/lib/cmake/nautilus" \
        "-DCMAKE_EXE_LINKER_FLAGS=-Wl,-z,pack-relative-relocs -stdlib=libc++"
}

build() {
    in_container cmake --build "$CONTAINER_REPO/$BUILD_DIR" --target nes-single-node-worker nes-cli
}

image() {
    local context=$BUILD_DIR/pong-image
    mkdir -p "$context"
    cp "$BUILD_DIR/nes-single-node-worker/nes-single-node-worker" "$BUILD_DIR/nes-frontend/apps/nes-cli" "$context/"
    docker build --build-arg "LIB_IMAGE=$LITE_DEV_IMAGE" -t "$TAG" -f docker/pong/Pong.dockerfile "$context"
    docker images "$TAG"
}

case "${1:-all}" in
    all) dev_image; build_nautilus; configure; build; image ;;
    dev-image) dev_image ;;
    nautilus) build_nautilus ;;
    configure) configure ;;
    build) build ;;
    image) image ;;
    *) sed -n '14,31p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2 ;;
esac
