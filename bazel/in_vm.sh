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

# The Docker tests (bazel/bats.bzl, bazel/conn_test.bzl): in_vm.sh <executable> <args>. On Buildbarn's Firecracker
# workers (--config=remote), the worker's wrapper runs the command in a fresh VM with its own Docker daemon; elsewhere the
# command runs with the local Docker daemon (DOCKER_HOST, if set), with a copy of the runfiles without symlinks
# (run_bats.sh): the containers mount them and cannot follow links into the source tree.

# A sharded test (run_bats.sh selects the shard's tests): Bazel looks for the status file where it runs the test.
if [ -n "${TEST_SHARD_STATUS_FILE:-}" ]; then
    touch "$TEST_SHARD_STATUS_FILE"
fi
if [ ! -x /usr/local/bin/in-vm ]; then
    if ! docker info > /dev/null 2>&1; then
        echo "in_vm.sh: no Docker daemon reachable (docker info failed): start Docker (or set DOCKER_HOST)," \
            "or run the test on Buildbarn's Firecracker workers with --config=remote." >&2
        exit 1
    fi
    export NES_BATS_COPY_RUNFILES=1
    exec "$@"
fi
# The VM has its own Docker daemon. DOCKER_HOST comes from the machine that started Bazel (env_inherit, for local runs)
# and names that machine's daemon, e.g. a rootless Docker's socket.
unset DOCKER_HOST
status=0
/usr/local/bin/in-vm "$@" || status=$?
# Under bazel coverage: the profiles that run_bats.sh collected in the VM (TEST_UNDECLARED_OUTPUTS_DIR, which in-vm
# copies back) belong to COVERAGE_DIR.
if [ -n "${COVERAGE_DIR:-}" ] && [ -d "$TEST_UNDECLARED_OUTPUTS_DIR/profiles" ]; then
    mv "$TEST_UNDECLARED_OUTPUTS_DIR"/profiles/* "$COVERAGE_DIR/" 2> /dev/null || true
    rmdir "$TEST_UNDECLARED_OUTPUTS_DIR/profiles"
fi
exit $status
