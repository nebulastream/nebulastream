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

# The large data files (NES_LARGE_FILES: "<path in testdata>=<path in the runfiles> ..."): a data directory with the
# repository's testdata and the large files at their paths, all as links.
data=()
if [ -n "${NES_LARGE_FILES:-}" ]; then
    dir="$TEST_TMPDIR/testdata"
    mkdir -p "$dir"
    for entry in nes-systests/testdata/*; do
        [ "$(basename "$entry")" = large ] || ln -s "$PWD/$entry" "$dir/"
    done
    for file in $NES_LARGE_FILES; do
        mkdir -p "$dir/$(dirname "${file%%=*}")"
        ln -s "$PWD/${file#*=}" "$dir/${file%%=*}"
    done
    data=(--data "$dir")
fi

systest=nes-systests/systest/systest
common=(-t "$test_file" "${data[@]}" --log-path="${TEST_UNDECLARED_OUTPUTS_DIR:-$TEST_TMPDIR}/systest.log")

if [ -z "${COVERAGE_DIR:-}" ]; then
    exec "$systest" "${common[@]}" --workingDir="$TEST_TMPDIR/working-dir" "$@"
fi

# Under bazel coverage (COVERAGE_DIR): the runs of the CMake build's coverage (nes-systests/systest/CMakeLists.txt,
# CODE_COVERAGE): the queries in the interpreter (in the compiler, nautilus traces every branch of an operator to compile
# it, and every traced line would count as covered), with the event trace and the slice cache, once with each join
# strategy. Both runs write their profiles; bazel coverage merges them.
worker=()
for arg in "$@"; do
    [ "$arg" = "--worker.default_query_execution.execution_mode=COMPILER" ] && continue
    worker+=("$arg")
done
worker+=(--worker.default_query_execution.execution_mode=INTERPRETER --enable_event_trace=true
    --worker.default_query_execution.slice_cache.enable_slice_cache=true)
status=0
# Without the nested loop join for the groups that CMake excludes from it (NES_SYSTEST_GROUPS, nes-systests/BUILD.bazel:
# the systest ignores --exclude-groups for a single file).
case " ${NES_SYSTEST_GROUPS:-} " in
    *" NestedLoopIntensive "* | *" HashJoinOnly "*) ;;
    *) "$systest" "${common[@]}" --workingDir="$TEST_TMPDIR/working-dir-nlj" --optimizer join_strategy=NESTED_LOOP_JOIN \
        "${worker[@]}" || status=$? ;;
esac
"$systest" "${common[@]}" --workingDir="$TEST_TMPDIR/working-dir-hj" --optimizer join_strategy=HASH_JOIN "${worker[@]}" \
    || status=$?
exit $status
