# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The root package of the LLVM sources (@llvm-raw, MODULE.bazel): the C++ runtime that every C++ target links, built
# from source as LLVM's CMake builds it for Linux x86_64 (libcxx/src and libcxxabi/src CMakeLists.txt): libc++ on
# libc++abi. libunwind is part of the toolchain (@llvm_distribution). The toolchain puts the headers on the include path (MODULE.bazel, llvm.toolchain);
# //third_party/libcxx:runtime adds the libraries to every link. LLVM and MLIR themselves come from @llvm-project.

load("@rules_cc//cc:defs.bzl", "cc_library")

package(default_visibility = ["//visibility:public"])

# ExtractGVPass, for nautilus' inlining pass (//bazel:nautilus_inlining_pass): the release's clang does not contain it.
exports_files(["llvm/lib/Transforms/IPO/ExtractGV.cpp"])

licenses(["notice"])

# The installed headers: what the toolchain's include path covers (with the configuration in //third_party/libcxx).
filegroup(
    name = "cxx_headers",
    srcs = glob([
        "libcxx/include/**",
        "libcxxabi/include/**",
    ]),
)

_ROOT = "external/" + repository_name().lstrip("@")

# The flags of all three libraries (cxx_add_basic_build_flags in libcxx/CMakeLists.txt).
_RUNTIME_COPTS = [
    "-faligned-allocation",
    "-fsized-deallocation",
    "-fvisibility-inlines-hidden",
    "-fstrict-aliasing",
    "-D_LIBCPP_BUILDING_LIBRARY",
    "-D_LIBCPP_AVAILABILITY_MINIMUM_HEADER_VERSION=2",
    "-D_LIBCPP_REMOVE_TRANSITIVE_INCLUDES",
    "-w",
]

cc_library(
    name = "cxx",
    srcs = glob(
        [
            "libcxx/src/**/*.cpp",
            "libcxx/src/**/*.h",
            # LLVM libc's shared parsing code (charconv; llvm-libc-common-utilities in cmake/Modules/FindLibcCommonUtils.cmake).
            "libc/shared/**/*.h",
            "libc/src/__support/**/*.h",
            "libc/hdr/**/*.h",
            "libc/include/llvm-libc-macros/**/*.h",
            "libc/include/llvm-libc-types/**/*.h",
        ],
        exclude = [
            "libcxx/src/support/win32/**",
            "libcxx/src/support/ibm/**",
            "libcxx/src/pstl/libdispatch.cpp",
            # The experimental library (below).
            "libcxx/src/experimental/*.cpp",
            # compiler-rt's builtins provide these (LIBCXX_USE_COMPILER_RT).
            "libcxx/src/filesystem/int128_builtins.cpp",
            # libc++abi defines operator new and delete (LIBCXX_ENABLE_NEW_DELETE_DEFINITIONS=OFF).
            "libcxx/src/new.cpp",
        ],
    ),
    textual_hdrs = glob(["libcxx/src/**/*.ipp"]),
    copts = _RUNTIME_COPTS + [
        "-fvisibility=hidden",
        "-DLIBCXX_BUILDING_LIBCXXABI",
        "-I" + _ROOT + "/libcxx/src",
        "-I" + _ROOT + "/libc",
        "-DLIBC_NAMESPACE=__llvm_libc_common_utils",
    ],
    linkopts = [
        "-lpthread",
        "-ldl",
        "-lrt",
    ],
    deps = [":cxxabi"],
)

# libc++experimental: the time zone database and the hardening-failure log, which the configuration enables.
cc_library(
    name = "cxx_experimental",
    srcs = glob([
        "libcxx/src/experimental/*.cpp",
        "libcxx/src/experimental/include/**/*.h",
        "libcxx/src/include/*.h",
    ]),
    copts = _RUNTIME_COPTS + [
        "-fvisibility=hidden",
        "-D_LIBCPP_ENABLE_EXPERIMENTAL",
        "-I" + _ROOT + "/libcxx/src/experimental/include",
        "-I" + _ROOT + "/libcxx/src",
    ],
    deps = [":cxx"],
)

cc_library(
    name = "cxxabi",
    srcs = glob(allow_empty = True, include = [
        "libcxxabi/src/*.cpp",
        "libcxxabi/src/*.h",
        "libcxxabi/src/*.inc",
        "libcxxabi/src/demangle/*.h",
        "libcxx/src/include/*.h",
    ], exclude = [
        # Builds with exceptions.
        "libcxxabi/src/cxa_noexception.cpp",
    ]),
    textual_hdrs = glob(["libcxxabi/src/demangle/*.def"]),
    copts = _RUNTIME_COPTS + [
        "-D_LIBCXXABI_BUILDING_LIBRARY",
        "-I" + _ROOT + "/libcxx/src",
        # glibc has had __cxa_thread_atexit_impl since 2.18.
        "-DHAVE___CXA_THREAD_ATEXIT_IMPL",
    ],
)
