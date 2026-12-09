# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The tests of systest-remote-overhead-test (nes-systests/systest/BUILD.bazel), after the setup and the helpers of
# nes-systests/systest/remote-test/distributed.bats: the remote suite's steps with a single small query
# (tuples/OneTuple), so that the time is the suite's overhead, not query execution. Each step prints its duration.

overhead_step() {
    awk -v name="$1" -v start="$2" -v end="$EPOCHREALTIME" 'BEGIN { printf "# overhead: %-50s %6.1f s\n", name, end - start }' >&3
}

# The suite's setup_file and teardown, timed.
eval "distributed_$(declare -f setup_file)"
setup_file() {
    local start=$EPOCHREALTIME
    distributed_setup_file
    overhead_step "setup_file (worker and systest images)" "$start"
}
eval "distributed_$(declare -f teardown)"
teardown() {
    local start=$EPOCHREALTIME
    distributed_teardown
    overhead_step "teardown (compose down)" "$start"
}

one_query() {
    local topology="$NES_DIR/nes-systests/configs/topologies/$1"
    local start=$EPOCHREALTIME
    setup_distributed "$topology"
    overhead_step "setup_distributed $1 (compose up)" "$start"
    start=$EPOCHREALTIME
    run docker_systest -t "$NES_DIR/nes-systests/tuples/OneTuple.test" --clusterConfig "$topology" --remote
    overhead_step "systest, one query" "$start"
    [ "$status" -eq 0 ]
}

@test "one query on two nodes" {
    one_query two-node-with-interpreter.yaml
}

@test "one query on 8 nodes" {
    one_query 8-node.yaml
}
