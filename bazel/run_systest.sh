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

# Runs one systest file as a Bazel test (nes-systests/BUILD.bazel): run_systest.sh <test file> -- <worker options>.
# The test runs in the runfiles tree, which has the repository's layout: the systest finds its test data and
# configurations by the same relative paths as from the repository root. Its log is a test output (outputs.zip).
set -euo pipefail

# ovc (bazel/python), which NES finds in PATH to import models.
export PATH="$PWD/bazel/python:$PATH"

test_file="$1"
shift
exec nes-systests/systest/systest \
    -t "$test_file" \
    --workingDir="$TEST_TMPDIR/working-dir" \
    --log-path="${TEST_UNDECLARED_OUTPUTS_DIR:-$TEST_TMPDIR}/systest.log" \
    "$@"
