# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The environment of build scripts that run protoc (tonic-build, prost-build): bazel/protoc_with_wkt.sh as PROTOC."""

# The tools (built for the machine that runs the build script) and the data of such a build script.
PROTOC_TOOLS = [
    "//bazel:protoc_with_wkt.sh",
    "@protobuf//:protoc",
]

PROTOC_DATA = ["@protobuf//:well_known_type_protos"]

# rules_rust makes the paths of $(execpath ...) absolute in build_script_env (build scripts run in their crate's directory).
PROTOC_ENV = {
    "PROTOC": "$(execpath //bazel:protoc_with_wkt.sh)",
    "PROTOC_BIN": "$(execpath @protobuf//:protoc)",
    "PROTOC_WKT_FILES": "$(execpaths @protobuf//:well_known_type_protos)",
}
