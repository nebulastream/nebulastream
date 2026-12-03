#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# protoc for build scripts (tonic-build, prost-build): Bazel's protoc with protobuf's well-known types (google/protobuf/
# *.proto) on the include path, which a protoc from Bazel does not find on its own. The build script's environment
# (bazel/protoc.bzl) sets PROTOC_BIN and PROTOC_WKT_FILES, as absolute paths.
set -euo pipefail
first="${PROTOC_WKT_FILES%% *}"
exec "$PROTOC_BIN" -I"${first%/google/protobuf/*}" "$@"
