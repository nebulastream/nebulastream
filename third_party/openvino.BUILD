# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# OpenVINO from source, with its own CMake build (rules_foreign_cc) and Bazel's toolchain: configured as the vcpkg port
# (vcpkg/vcpkg-registry/ports/openvino) with the features of vcpkg/vcpkg.json: the CPU plugin and the IR frontend,
# static, without threading library (THREADING=SEQ). For aarch64 (--config=arm64) without the CPU plugin: on ARM it needs
# the Compute Library (ARM_COMPUTE), which builds with SCons. Inference then has no device on aarch64.

load("@rules_cc//cc:cc_library.bzl", "cc_library")
load("@rules_foreign_cc//foreign_cc:defs.bzl", "cmake")

filegroup(
    name = "srcs",
    srcs = glob(
        ["**"],
        exclude = ["BUILD.bazel"],
    ),
)

_CACHE_ENTRIES = {
    "CMAKE_BUILD_TYPE": "Release",
    "BUILD_SHARED_LIBS": "OFF",
    # CMake's own test programs and OpenVINO's tools link C++ too: libc++ from source, as every Bazel link.
    "CMAKE_CXX_STANDARD_LIBRARIES": " ".join([
        "$$EXT_BUILD_ROOT/" + lib
        for lib in [
            "$(execpath @@//third_party/libcxx:cxx_experimental_archive)",
            "$(execpath @@//third_party/libcxx:cxx_archive)",
            "$(execpath @@//third_party/libcxx:cxxabi_archive)",
        ]
    ] + ["-lpthread", "-ldl", "-lrt"]),
    "THREADING": "SEQ",
    "ENABLE_INTEL_GPU": "OFF",
    "ENABLE_INTEL_NPU": "OFF",
    "ENABLE_AUTO": "OFF",
    "ENABLE_AUTO_BATCH": "OFF",
    "ENABLE_HETERO": "OFF",
    "ENABLE_TEMPLATE": "OFF",
    "ENABLE_OV_IR_FRONTEND": "ON",
    "ENABLE_OV_ONNX_FRONTEND": "OFF",
    "ENABLE_OV_PADDLE_FRONTEND": "OFF",
    "ENABLE_OV_PYTORCH_FRONTEND": "OFF",
    "ENABLE_OV_TF_FRONTEND": "OFF",
    "ENABLE_OV_TF_LITE_FRONTEND": "OFF",
    "ENABLE_OV_JAX_FRONTEND": "OFF",
    "ENABLE_PYTHON": "OFF",
    "ENABLE_JS": "OFF",
    "ENABLE_SAMPLES": "OFF",
    "ENABLE_TESTS": "OFF",
    "ENABLE_FUNCTIONAL_TESTS": "OFF",
    "ENABLE_CLANG_FORMAT": "OFF",
    "ENABLE_CPPLINT": "OFF",
    "ENABLE_NCC_STYLE": "OFF",
    "ENABLE_PROFILING_ITT": "OFF",
    "ENABLE_SNIPPETS_LIBXSMM_TPP": "OFF",
    "ENABLE_TBBBIND_2_5": "OFF",
    "ENABLE_LTO": "OFF",
    "ENABLE_WHEEL": "OFF",
    "ENABLE_SYSTEM_PUGIXML": "OFF",
    "CMAKE_DISABLE_FIND_PACKAGE_OpenCV": "ON",
    "CMAKE_CXX_FLAGS": "-Wno-deprecated-declarations -w",
    "CMAKE_C_FLAGS": "-Wno-deprecated-declarations -w",
}

# What OpenVINO's installed CMake configuration (runtime/cmake/OpenVINOTargets.cmake) gives its users.
cc_library(
    name = "openvino",
    defines = [
        "OPENVINO_STATIC_LIBRARY",
        "OV_THREAD=OV_THREAD_SEQ",
    ],
    linkopts = [
        "-ldl",
        "-lpthread",
    ],
    visibility = ["//visibility:public"],
    deps = [":openvino_cmake"],
)

cmake(
    name = "openvino_cmake",
    build_args = ["-j"],
    build_data = [
        "@@//third_party/libcxx:cxx_archive",
        "@@//third_party/libcxx:cxx_experimental_archive",
        "@@//third_party/libcxx:cxxabi_archive",
    ],
    cache_entries = select({
        "@platforms//cpu:aarch64": _CACHE_ENTRIES | {"ENABLE_INTEL_CPU": "OFF"},
        "//conditions:default": _CACHE_ENTRIES | {"ENABLE_INTEL_CPU": "ON"},
    }),
    generate_args = ["-GNinja"],
    lib_source = ":srcs",
    out_data_dirs = ["runtime/cmake"],
    out_include_dir = "runtime/include",
    out_lib_dir = select({
        "@platforms//cpu:aarch64": "runtime/lib/aarch64",
        "//conditions:default": "runtime/lib/intel64",
    }),
    # The installed libraries (OpenVINOTargets-release.cmake), users before their dependencies. The runtime and the
    # plugins need each other (static plugin registration); mold resolves the cycle.
    out_static_libs = select({
        "@platforms//cpu:aarch64": [],
        "//conditions:default": [
            "libopenvino_intel_cpu_plugin.a",
        ],
    }) + [
        "libopenvino_auto_plugin.a",
        "libopenvino_ir_frontend.a",
    ] + select({
        "@platforms//cpu:aarch64": [],
        "//conditions:default": ["libopenvino_snippets.a"],
    }) + [
        "libopenvino.a",
        "libopenvino_common_translators.a",
        "libopenvino_reference.a",
        "libopenvino_shape_inference.a",
    ] + select({
        "@platforms//cpu:aarch64": [],
        "//conditions:default": [
            "libopenvino_onednn_cpu.a",
            "libmlas.a",
        ],
    }) + [
        "libopenvino_itt.a",
        "libopenvino_util.a",
        "libpugixml.a",
    ],
)
