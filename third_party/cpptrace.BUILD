# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# cpptrace, as the vcpkg port (vcpkg/vcpkg-registry/ports/cpptrace) configures it: libgcc's unwinder, libdwarf for
# symbols, cxxabi for demangling. (The registry's cpptrace unwinds with libunwind, whose _Unwind_* replace libgcc's:
# exceptions then cannot unwind through the frames that nautilus's JIT registers with libgcc.)

load("@rules_cc//cc:cc_library.bzl", "cc_library")

cc_library(
    name = "cpptrace",
    srcs = glob([
        "src/**/*.hpp",
        "src/**/*.cpp",
    ]),
    hdrs = glob([
        "include/cpptrace/*.hpp",
        "include/ctrace/*.h",
    ]),
    copts = [
        "-w",
        "-std=c++20",  # as its CMake build
    ],
    defines = ["CPPTRACE_STATIC_DEFINE"],
    includes = ["include"],
    linkopts = ["-ldl"],
    local_defines = [
        "CPPTRACE_UNWIND_WITH_UNWIND",
        "CPPTRACE_GET_SYMBOLS_WITH_LIBDWARF",
        "CPPTRACE_DEMANGLE_WITH_CXXABI",
        "CPPTRACE_HAS_DL_FIND_OBJECT",
    ],
    visibility = ["//visibility:public"],
    deps = [
        ":cpptrace_internal_includes",
        "@libdwarf",
    ],
)

cc_library(
    name = "cpptrace_internal_includes",
    hdrs = glob(["src/**/*.hpp"]),
    strip_include_prefix = "src",
)
