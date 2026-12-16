# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# rapidcheck (property-based tests), at the commit of vcpkg's port: CMake links it into every unit test
# (cmake/NebulaStreamTest.cmake). The registry's module uses C++ rules that Bazel 9 removed.

load("@rules_cc//cc:cc_library.bzl", "cc_library")

cc_library(
    name = "rapidcheck",
    srcs = glob([
        "src/**/*.cpp",
        "src/**/*.h",
    ]),
    hdrs = glob([
        "include/**/*.h",
        "include/**/*.hpp",
    ]),
    copts = ["-w"],
    includes = ["include"],
    visibility = ["//visibility:public"],
)

# The GoogleTest integration (RC_GTEST_PROP), header-only.
cc_library(
    name = "rapidcheck_gtest",
    hdrs = glob(["extras/gtest/include/**/*.h"]),
    includes = ["extras/gtest/include"],
    visibility = ["//visibility:public"],
    deps = [
        ":rapidcheck",
        "@googletest//:gtest",
    ],
)
