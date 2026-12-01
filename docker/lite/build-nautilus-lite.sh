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

# Builds nautilus (the commit and patches of the vcpkg port) without the MLIR backend, for the lite worker prototype.
# Run inside the development image: build-nautilus-lite.sh <work dir with src/> <repo root>
# ARCH (x64 or arm64, the vcpkg architecture names) defaults to the architecture of the container.
set -euo pipefail
N="$1"; REPO="$2"
case "$(uname -m)" in
  x86_64) default_arch=x64 ;;
  aarch64|arm64) default_arch=arm64 ;;
  *) echo "unsupported architecture $(uname -m)" >&2; exit 2 ;;
esac
ARCH=${ARCH:-$default_arch}
cmake -S "$N/src" -B "$N/build" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DVCPKG_TARGET_ARCHITECTURE="$ARCH" \
  -DCMAKE_TOOLCHAIN_FILE="$REPO/vcpkg/custom-triplets/toolchains/libcxx.cmake" \
  -DCMAKE_PREFIX_PATH="/vcpkg/installed/$ARCH-linux-none-libcxx" \
  -DCMAKE_INSTALL_PREFIX="$N/install" \
  -DENABLE_TESTS=OFF -DENABLE_MLIR_BACKEND=OFF -DENABLE_LOGGING=OFF \
  -DENABLE_BC_BACKEND=OFF -DENABLE_C_BACKEND=OFF \
  -DENABLE_ASMJIT_BACKEND=ON -DENABLE_TBC_BACKEND=ON -DENABLE_TBC_JIT=ON \
  -DENABLE_BUILTIN_PLUGIN=ON -DENABLE_PROFILING_PLUGIN=ON -DENABLE_SIMD_PLUGIN=ON -DENABLE_STD_PLUGIN=ON \
  -DENABLE_SPECIALIZATION_PLUGIN=ON -DENABLE_INLINING_PLUGIN=ON -DENABLE_GPU_PLUGIN=OFF -DENABLE_STACKTRACE=OFF \
  -DUSE_EXTERNAL_MLIR=ON -DUSE_EXTERNAL_SPDLOG=ON -DUSE_EXTERNAL_FMT=ON
cmake --build "$N/build"
cmake --install "$N/build" > /dev/null
ls "$N/install/lib" "$N/install/lib/cmake/nautilus"
