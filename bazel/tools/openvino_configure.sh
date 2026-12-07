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
# plugin, the IR frontend, static, THREADING=SEQ), and generates the files of the build steps that the targets
# need. It builds nothing. The compiler is the Bazel toolchain's clang with its sysroots (fetch them first, e.g. with
# bazel build --nobuild @openvino//:openvino). CMake's test programs are static libraries: nothing links.
#
#   bazel/tools/openvino_configure.sh <work dir>
#   python3 bazel/tools/openvino_build.py <work dir>/openvino <work dir>/build-x86_64 <work dir>/build-aarch64
set -euo pipefail
work=$(realpath "$1")
repo=$(cd "$(dirname "$0")/../.." && pwd)
external=$(cd "$repo" && bazel info output_base)/external
llvm=$external/+llvm_distribution+llvm_distribution

# A copy of @openvino (the patched sources) named openvino: CMake derives a define from the directory's name.
rm -rf "$work/openvino"
mkdir -p "$work"
cp -r "$external/+archive_with_submodules+openvino" "$work/openvino"
rm -f "$work/openvino/BUILD.bazel" "$work/openvino/REPO.bazel"
# The static build with ACL's CMake build installs arm_compute::arm_compute, a target of the scons build only: the
# configuration fails. Only the install rules of this copy change, which the generator does not read.
sed -i 's/if(DNNL_USE_ACL AND NOT BUILD_SHARED_LIBS)/if(DNNL_USE_ACL AND NOT BUILD_SHARED_LIBS AND NOT ENABLE_ARM_COMPUTE_CMAKE)/' \
    "$work/openvino/src/plugins/intel_cpu/thirdparty/CMakeLists.txt"
# ACL's CMake build: its kernels are four object libraries (core, core_fp16, sve, sve2); arm_compute collects them and
# has the public include directories. OpenVINO links arm_compute_core only (no includes, no fp16 and SVE kernels).
sed -i 's/set(ACL_LIBRARIES arm_compute_core ArmCompute::Half)/set(ACL_LIBRARIES arm_compute ArmCompute::Half)/' \
    "$work/openvino/src/plugins/intel_cpu/thirdparty/ACLConfig.cmake"

for arch in x86_64 aarch64; do
    build=$work/build-$arch
    rm -rf "$build"
    mkdir -p "$build/.cmake/api/v1/query"
    touch "$build/.cmake/api/v1/query/codemodel-v2"
    # On aarch64, the CPU plugin uses ARM Compute Library, built with its CMake build (not scons): its targets are in
    # the configuration.
    arm=()
    if [ "$arch" = aarch64 ]; then
        # oneDNN looks for ACL's version file under ACL_INCLUDE_DIR, which only the scons mode sets: empty, its
        # GLOB_RECURSE searches the whole file system.
        arm=(-DENABLE_ARM_COMPUTE_CMAKE=ON -DARM_COMPUTE_ENABLE_OPENMP=OFF -DARM_COMPUTE_BUILD_SHARED_LIB=OFF
             -DACL_INCLUDE_DIR="$work/openvino/src/plugins/intel_cpu/thirdparty/ComputeLibrary"
             # oneDNN's install(EXPORT) names ACL's targets, which no export set has: no install rules (unused here).
             -DCMAKE_SKIP_INSTALL_RULES=ON)
    fi
    cmake -S "$work/openvino" -B "$build" -G Ninja \
        -DCMAKE_C_COMPILER="$llvm/bin/clang" -DCMAKE_CXX_COMPILER="$llvm/bin/clang++" \
        -DCMAKE_C_COMPILER_TARGET=$arch-unknown-linux-gnu -DCMAKE_CXX_COMPILER_TARGET=$arch-unknown-linux-gnu \
        -DCMAKE_SYSROOT="$external/+conda_sysroot+sysroot_linux_$arch" \
        -DCMAKE_SYSTEM_NAME=Linux -DCMAKE_SYSTEM_PROCESSOR=$arch -DCMAKE_TRY_COMPILE_TARGET_TYPE=STATIC_LIBRARY \
        "-DCMAKE_CXX_FLAGS=-nostdinc++ -isystem $external/+http_archive+llvm-raw/libcxx/include -isystem $external/+http_archive+llvm-raw/libcxxabi/include -isystem $repo/third_party/libcxx/include -w" \
        -DCMAKE_C_FLAGS=-w \
        -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=OFF -DTHREADING=SEQ \
        -DENABLE_INTEL_CPU=ON -DENABLE_INTEL_GPU=OFF -DENABLE_INTEL_NPU=OFF -DENABLE_AUTO=OFF -DENABLE_AUTO_BATCH=OFF \
        -DENABLE_HETERO=OFF -DENABLE_TEMPLATE=OFF -DENABLE_OV_IR_FRONTEND=ON -DENABLE_OV_ONNX_FRONTEND=OFF \
        -DENABLE_OV_PADDLE_FRONTEND=OFF -DENABLE_OV_PYTORCH_FRONTEND=OFF -DENABLE_OV_TF_FRONTEND=OFF \
        -DENABLE_OV_TF_LITE_FRONTEND=OFF -DENABLE_OV_JAX_FRONTEND=OFF -DENABLE_PYTHON=OFF -DENABLE_JS=OFF \
        -DENABLE_SAMPLES=OFF -DENABLE_TESTS=OFF -DENABLE_FUNCTIONAL_TESTS=OFF -DENABLE_CLANG_FORMAT=OFF \
        -DENABLE_CPPLINT=OFF -DENABLE_NCC_STYLE=OFF -DENABLE_PROFILING_ITT=OFF -DENABLE_SNIPPETS_LIBXSMM_TPP=OFF \
        -DENABLE_TBBBIND_2_5=OFF -DENABLE_LTO=OFF -DENABLE_WHEEL=OFF -DENABLE_SYSTEM_PUGIXML=OFF \
        -DCMAKE_DISABLE_FIND_PACKAGE_OpenCV=ON "${arm[@]}" > "$build.log"
    # The generated files of build steps: the plugin and frontend registries, the CPU plugin's kernel copies and
    # dispatchers.
    (cd "$build" && ninja src/inference/ov_plugins.hpp src/frontends/common/src/ov_frontends.hpp > /dev/null)
    # The kernel copies and dispatchers: their commands from build.ninja, without the targets' order-only dependencies
    # (on aarch64, ninja would build the plugin's dependencies first).
    awk '/^build src\/plugins\/intel_cpu\/cross-compiled\/[^ :|]*\.cpp[ :|]/ { take = 1; next }
         take && /^  COMMAND = / { sub(/^  COMMAND = /, ""); print; take = 0 }' "$build/build.ninja" \
        | while IFS= read -r command; do sh -c "$command" > /dev/null; done
done
