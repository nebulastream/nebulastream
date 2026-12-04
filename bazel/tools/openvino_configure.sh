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

# Configures OpenVINO for bazel/tools/openvino_build.py, for x86_64 and aarch64, with NebulaStream's options (the CPU
# plugin on x86_64, the IR frontend, static, THREADING=SEQ), and generates the files of the build steps that the targets
# need. It builds nothing. The compiler is the Bazel toolchain's clang with its sysroots (fetch them first, e.g. with
# bazel build --nobuild @openvino//:openvino). CMake's test programs are static libraries: nothing links.
#
#   bazel/tools/openvino_configure.sh <work dir>
#   python3 bazel/tools/openvino_build.py <work dir>/openvino <work dir>/build-x86_64 <work dir>/build-aarch64
set -euo pipefail
work=$(realpath "$1")
repo=$(cd "$(dirname "$0")/../.." && pwd)
external=$(cd "$repo" && bazel info output_base)/external
llvm=$external/toolchains_llvm++llvm+llvm_toolchain_llvm

# A copy of @openvino (the patched sources) named openvino: CMake derives a define from the directory's name.
rm -rf "$work/openvino"
mkdir -p "$work"
cp -r "$external/+archive_with_submodules+openvino" "$work/openvino"
rm -f "$work/openvino/BUILD.bazel" "$work/openvino/REPO.bazel"

for arch in x86_64 aarch64; do
    build=$work/build-$arch
    rm -rf "$build"
    mkdir -p "$build/.cmake/api/v1/query"
    touch "$build/.cmake/api/v1/query/codemodel-v2"
    if [ "$arch" = x86_64 ]; then cpu=ON; else cpu=OFF; fi
    cmake -S "$work/openvino" -B "$build" -G Ninja \
        -DCMAKE_C_COMPILER="$llvm/bin/clang" -DCMAKE_CXX_COMPILER="$llvm/bin/clang++" \
        -DCMAKE_C_COMPILER_TARGET=$arch-unknown-linux-gnu -DCMAKE_CXX_COMPILER_TARGET=$arch-unknown-linux-gnu \
        -DCMAKE_SYSROOT="$external/+conda_sysroot+sysroot_linux_$arch" \
        -DCMAKE_SYSTEM_NAME=Linux -DCMAKE_SYSTEM_PROCESSOR=$arch -DCMAKE_TRY_COMPILE_TARGET_TYPE=STATIC_LIBRARY \
        "-DCMAKE_CXX_FLAGS=-nostdinc++ -isystem $external/+http_archive+llvm-raw/libcxx/include -isystem $external/+http_archive+llvm-raw/libcxxabi/include -isystem $repo/third_party/libcxx/include -w" \
        -DCMAKE_C_FLAGS=-w \
        -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=OFF -DTHREADING=SEQ \
        -DENABLE_INTEL_CPU=$cpu -DENABLE_INTEL_GPU=OFF -DENABLE_INTEL_NPU=OFF -DENABLE_AUTO=OFF -DENABLE_AUTO_BATCH=OFF \
        -DENABLE_HETERO=OFF -DENABLE_TEMPLATE=OFF -DENABLE_OV_IR_FRONTEND=ON -DENABLE_OV_ONNX_FRONTEND=OFF \
        -DENABLE_OV_PADDLE_FRONTEND=OFF -DENABLE_OV_PYTORCH_FRONTEND=OFF -DENABLE_OV_TF_FRONTEND=OFF \
        -DENABLE_OV_TF_LITE_FRONTEND=OFF -DENABLE_OV_JAX_FRONTEND=OFF -DENABLE_PYTHON=OFF -DENABLE_JS=OFF \
        -DENABLE_SAMPLES=OFF -DENABLE_TESTS=OFF -DENABLE_FUNCTIONAL_TESTS=OFF -DENABLE_CLANG_FORMAT=OFF \
        -DENABLE_CPPLINT=OFF -DENABLE_NCC_STYLE=OFF -DENABLE_PROFILING_ITT=OFF -DENABLE_SNIPPETS_LIBXSMM_TPP=OFF \
        -DENABLE_TBBBIND_2_5=OFF -DENABLE_LTO=OFF -DENABLE_WHEEL=OFF -DENABLE_SYSTEM_PUGIXML=OFF \
        -DCMAKE_DISABLE_FIND_PACKAGE_OpenCV=ON > "$build.log"
    # The generated files of build steps: the plugin and frontend registries, the CPU plugin's kernel copies and
    # dispatchers.
    (cd "$build" && ninja src/inference/ov_plugins.hpp src/frontends/common/src/ov_frontends.hpp \
        $(sed -n 's|^build \(src/plugins/intel_cpu/cross-compiled/[^ :|]*\.cpp\).*|\1|p' build.ninja) > /dev/null)
done
