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

# scripts/format.sh with the tools of the build (//:format): clang-format 22 of the LLVM toolchain, rustfmt of the Rust
# toolchain and the hermetic Python, instead of the host's. In the checkout:
#   bazel run //:format          # check
#   bazel run //:format -- -i    # fix
set -euo pipefail
runfiles=$(cd "${RUNFILES_DIR:-$0.runfiles}" && pwd)
tools=$(mktemp -d)
trap 'rm -rf "$tools"' EXIT
ln -s "$runfiles/$FORMAT_CLANG_FORMAT" "$tools/clang-format-22"
ln -s "$runfiles/$FORMAT_RUSTFMT" "$tools/rustfmt"
# The Python of rules_python finds its runfiles through RUNFILES_DIR.
printf '#!/bin/sh\nRUNFILES_DIR="%s" exec "%s" "$@"\n' "$runfiles" "$runfiles/$FORMAT_PYTHON" > "$tools/python3"
chmod +x "$tools/python3"
export PATH="$tools:$PATH"
cd "${BUILD_WORKSPACE_DIRECTORY:?run with bazel run //:format}"
scripts/format.sh "$@"
