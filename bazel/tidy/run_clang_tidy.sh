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

# One clang-tidy run of bazel/tidy/tidy.bzl: run_clang_tidy.sh <clang-tidy> <.clang-tidy> <source> <fixes> <log> <flags>.
# Writes every finding to <fixes> (YAML, empty if none) and the output to <log>; findings do not fail the action.
set -uo pipefail
clang_tidy=$1 config=$2 source=$3 fixes=$4 log=$5
shift 5
# The compile flags without the output's, which clang-tidy does not take.
flags=()
while [ $# -gt 0 ]; do
    case "$1" in
        -o | -MF | -MT | -MQ) shift 2 ;;
        -c | -MD | -MMD) shift ;;
        "$source") shift ;;
        *) flags+=("$1"); shift ;;
    esac
done
: > "$fixes"
# Bazel's paths are relative: .clang-tidy's HeaderFilterRegex ('.*/nes-.*') needs a slash before nes-. The generated
# cxxbridge headers are not checked (as the CI's full run).
"$clang_tidy" --config-file="$config" --quiet --warnings-as-errors=-* \
    --header-filter='(^|/)nes-' --exclude-header-filter='cxxbridge' \
    --export-fixes="$fixes" "$source" -- "${flags[@]}" > "$log" 2>&1
status=$?
# 0: findings or none. Anything else is a failure of clang-tidy itself (e.g. a missing header): it fails the action.
if [ $status -ne 0 ]; then
    cat "$log" >&2
    exit $status
fi
