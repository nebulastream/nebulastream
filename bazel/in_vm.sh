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
exec /usr/local/bin/in-vm "$@"
