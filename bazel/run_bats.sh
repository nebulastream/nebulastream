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

# Runs one bats file as a Bazel test (bazel/bats.bzl): run_bats.sh <bats file> <bats flags>. The test runs in the
# runfiles tree, which has the repository's layout (NES_DIR); the variables of bats.bzl hold paths in it.
set -euo pipefail

# The local Docker tests (bazel/bats.bzl): the suites copy their test files into the containers' working directory or
# mount the runfiles tree; its symlinks point into the source tree, which the containers do not have. A copy with real
# files instead, as the Firecracker workers' in-vm makes.
if [ -n "${NES_BATS_COPY_RUNFILES:-}" ]; then
    workspace=$(basename "$PWD")
    cp -rL "$(dirname "$PWD")" "$TEST_TMPDIR/runfiles"
    cd "$TEST_TMPDIR/runfiles/$workspace"
fi

root="$PWD"
absolute() {
    case "$1" in
        /*) echo "$1" ;;
        *) echo "$root/$1" ;;
    esac
}

for variable in NES_WORKER NES_CLI NES_REPL NES_REPL_EMBEDDED NES_SYSTEST NES_BATS_LIB NES_WORKER_TESTDATA NES_CLI_TESTDATA NEBULASTREAM DATADIR; do
    if [ -n "${!variable:-}" ]; then
        export "$variable=$(absolute "${!variable}")"
    fi
done
export NES_DIR="$root"
export NES_TEST_TMP_DIR="$TEST_TMPDIR/test-tmp"
mkdir -p "$NES_TEST_TMP_DIR"

bats="$(absolute "$NES_BATS")"
# The libraries of bats_load_library, as the images' BATS_LIB_PATH.
export BATS_LIB_PATH="$(dirname "$(dirname "$bats")")/lib"
# jq and yq, and ovc (bazel/python), which NES finds in PATH to import models.
export PATH="$(dirname "$(absolute "$NES_JQ")"):$(dirname "$(absolute "$NES_YQ")"):$root/bazel/python:$PATH"

bats_file="$(absolute "$1")"
shift
exec "$bats" "$@" "$bats_file"
