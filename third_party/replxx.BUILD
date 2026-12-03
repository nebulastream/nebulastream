# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# replxx (line editing for the REPL), the version of vcpkg's port: the registry does not have it. Static, as vcpkg
# builds it (REPLXX_STATIC).

load("@rules_cc//cc:cc_library.bzl", "cc_library")

cc_library(
    name = "replxx",
    srcs = glob([
        "src/*.cpp",
        "src/*.cxx",
        "src/*.h",
        "src/*.hxx",
    ]),
    hdrs = [
        "include/replxx.h",
        "include/replxx.hxx",
    ],
    copts = ["-w"],
    defines = ["REPLXX_STATIC"],
    includes = ["include"],
    linkopts = ["-lpthread"],
    visibility = ["//visibility:public"],
)
