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

# bazel run //:ci -- <profile> [--list] [--only CONFIG] [-- <bazel test flags>]: the test plan (bazel/tools/ci.py). The
# driver calls bazel itself: bazel run returns before the driver runs, so the calls do not block on the server.
set -euo pipefail
cd "${BUILD_WORKSPACE_DIRECTORY:?run with bazel run //:ci}"
exec bazel/tools/ci.py "$@"
