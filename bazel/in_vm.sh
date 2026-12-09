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

# The Docker tests on Buildbarn's Firecracker workers (bazel/bats.bzl, the "-vm" targets): in_vm.sh <executable> <args>
# hands over to the worker's wrapper, which runs the command in a fresh VM with its own Docker daemon.
if [ ! -x /usr/local/bin/in-vm ]; then
    echo "in_vm.sh: no /usr/local/bin/in-vm: this test runs on Buildbarn's Firecracker workers only" \
        "(--config=remote). For the local Docker daemon, run the target without the -vm suffix." >&2
    exit 1
fi
# A sharded test (run_bats.sh selects the shard's tests in the VM): Bazel looks for the status file on the worker.
if [ -n "${TEST_SHARD_STATUS_FILE:-}" ]; then
    touch "$TEST_SHARD_STATUS_FILE"
fi
status=0
/usr/local/bin/in-vm "$@" || status=$?
# Under bazel coverage: the profiles that run_bats.sh collected in the VM (TEST_UNDECLARED_OUTPUTS_DIR, which in-vm
# copies back) belong to COVERAGE_DIR.
if [ -n "${COVERAGE_DIR:-}" ] && [ -d "$TEST_UNDECLARED_OUTPUTS_DIR/profiles" ]; then
    mv "$TEST_UNDECLARED_OUTPUTS_DIR"/profiles/* "$COVERAGE_DIR/" 2> /dev/null || true
    rmdir "$TEST_UNDECLARED_OUTPUTS_DIR/profiles"
fi
exit $status
