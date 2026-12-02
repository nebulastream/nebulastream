# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# OpenVINO, the official Ubuntu 24 build of the version of vcpkg/vcpkg.json (vcpkg builds it from source, statically).

load("@rules_cc//cc:cc_import.bzl", "cc_import")
load("@rules_cc//cc:cc_library.bzl", "cc_library")

cc_import(
    name = "libopenvino",
    shared_library = "runtime/lib/intel64/libopenvino.so.2530",
)

cc_import(
    name = "libtbb",
    shared_library = "runtime/3rdparty/tbb/lib/libtbb.so.12",
)

cc_library(
    name = "openvino",
    hdrs = glob(["runtime/include/**/*.h", "runtime/include/**/*.hpp"]),
    includes = ["runtime/include"],
    visibility = ["//visibility:public"],
    deps = [
        ":libopenvino",
        ":libtbb",
    ],
)
