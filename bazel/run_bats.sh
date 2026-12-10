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

for variable in NES_WORKER NES_CLI NES_REPL NES_REPL_EMBEDDED NES_SYSTEST NES_BATS_LIB NES_BATS_REAL_LIB NES_WORKER_TESTDATA NES_CLI_TESTDATA NEBULASTREAM DATADIR; do
    if [ -n "${!variable:-}" ]; then
        export "$variable=$(absolute "${!variable}")"
    fi
done
# Under --config=record (bazel/undo/record.sh): the binaries through live-record.
if [ -n "${NES_RECORD_LIVE_RECORD:-}" ]; then
    source "$root/bazel/undo/wrap.bash"
    for variable in NES_WORKER NES_CLI NES_REPL NES_REPL_EMBEDDED NES_SYSTEST NEBULASTREAM; do
        if [ -n "${!variable:-}" ]; then
            export "$variable=$(nes_record_wrap "$variable" "${!variable}")"
        fi
    done
fi
export NES_DIR="$root"
export NES_TEST_TMP_DIR="$TEST_TMPDIR/test-tmp"
mkdir -p "$NES_TEST_TMP_DIR"

bats="$(absolute "$NES_BATS")"
# The libraries of bats_load_library, as the images' BATS_LIB_PATH.
export BATS_LIB_PATH="$(dirname "$(dirname "$bats")")/lib"
# jq and yq, and ovc (bazel/python), which NES finds in PATH to import models.
export PATH="$(dirname "$(absolute "$NES_JQ")"):$(dirname "$(absolute "$NES_YQ")"):$root/bazel/python:$PATH"

# Images that the test cannot pull (the Firecracker VMs have no network): tarballs in the runfiles.
for image in ${NES_DOCKER_IMAGES:-}; do
    docker load -q -i "$(absolute "$image")" > /dev/null
done

bats_file="$(absolute "$1")"
shift

# Sharding (nes_bats_test's shard_count): this shard runs every TEST_TOTAL_SHARDS-th @test of the file, from
# TEST_SHARD_INDEX on, selected by name with bats --filter. Bazel reads TEST_SHARD_STATUS_FILE to know that the test
# shards (in a Firecracker VM, in_vm.sh touches it on the worker).
if [ "${TEST_TOTAL_SHARDS:-1}" -gt 1 ]; then
    touch "${TEST_SHARD_STATUS_FILE:-/dev/null}" 2> /dev/null || true
    mapfile -t names < <(sed -nE 's/^@test +"(.*)" *\{ *$/\1/p' "$bats_file")
    pattern=""
    for i in "${!names[@]}"; do
        if [ $((i % TEST_TOTAL_SHARDS)) -eq "$TEST_SHARD_INDEX" ]; then
            name=$(printf '%s' "${names[$i]}" | sed 's/[][\.*^$?+(){}|/]/\\&/g')
            pattern="${pattern:+$pattern|}^$name\$"
        fi
    done
    if [ -z "$pattern" ]; then
        echo "run_bats.sh: shard $TEST_SHARD_INDEX of $TEST_TOTAL_SHARDS has no test of $bats_file"
        exit 0
    fi
    set -- --filter "$pattern" "$@"
fi

# Under bazel coverage (COVERAGE_DIR), the Docker tests: the instrumented binaries run in containers, whose working
# directories are bind mounts of TEST_TMPDIR. A base image with a relative LLVM_PROFILE_FILE (container, process,
# binary) makes them write their profiles there; afterwards, they go to COVERAGE_DIR (in a Firecracker VM, which has no
# COVERAGE_DIR, to TEST_UNDECLARED_OUTPUTS_DIR/profiles: in_vm.sh moves them).
coverage_image=""
if [ -n "${COVERAGE_DIR:-}" ] && [ -n "${NES_RUNTIME_BASE_IMAGE:-}" ]; then
    coverage_image="nes-runtime-base-coverage:$$"
    printf 'FROM %s\nENV LLVM_PROFILE_FILE=%%h-%%p-%%m.profraw\n' "$NES_RUNTIME_BASE_IMAGE" \
        | docker build -q --pull=false --network=none -t "$coverage_image" - > /dev/null
    export NES_RUNTIME_BASE_IMAGE="$coverage_image"
fi

status=0
"$bats" "$@" "$bats_file" || status=$?

# The local Docker tests: the containers write files into TEST_TMPDIR as their own users (bind mounts), which Bazel
# then cannot delete. They go back to the test's user afterwards, through a container (the runtime image, which the
# test has loaded).
if [ -n "${NES_BATS_COPY_RUNFILES:-}" ]; then
    docker run --rm --network=none --pull=never --entrypoint chown -v "$TEST_TMPDIR:/tmp/test" "$NES_RUNTIME_BASE_IMAGE" \
        -R "$(id -u):$(id -g)" /tmp/test || true
fi

if [ -n "$coverage_image" ]; then
    profiles="$COVERAGE_DIR"
    [ -d "$profiles" ] || profiles="$TEST_UNDECLARED_OUTPUTS_DIR/profiles"
    mkdir -p "$profiles"
    find "$TEST_TMPDIR" -name '*.profraw' -exec cp {} "$profiles/" \;
    docker rmi -f "$coverage_image" > /dev/null || true
fi
exit $status
