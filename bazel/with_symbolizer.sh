#!/bin/sh
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The test runner of the sanitizer configs (.bazelrc: test:asan|tsan|ubsan --run_under=//bazel:with_symbolizer): runs
# the test with llvm-symbolizer on the PATH, where the sanitizer runtimes look for it. Without it the reports have
# addresses only, and the TSan suppressions, which match function names, do not apply.
# The distribution of the test's machine (//bazel:llvm-symbolizer): x86_64 or aarch64.
for root in "$0.runfiles" "${RUNFILES_DIR:-}" "${TEST_SRCDIR:-}"; do
    for symbolizer in "$root"/+llvm_distribution+llvm_distribution*/bin/llvm-symbolizer; do
        if [ -n "$root" ] && [ -x "$symbolizer" ]; then
            PATH="$(dirname "$symbolizer"):$PATH"
            export PATH
            break 2
        fi
    done
done
exec "$@"
