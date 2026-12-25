#!/usr/bin/env bats

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# This File contains all offline tests for worker. Offline tests are tests which do not require a worker and are
# completely local to worker

setup_file() {
  if [ -z "$NES_WORKER" ]; then
    echo "ERROR: NES_WORKER environment variable must be set" >&2
    echo "Usage: NES_WORKER=/path/to/nebucli bats nebucli.bats" >&2
    exit 1
  fi

  if [ -z "$NES_WORKER_TESTDATA" ]; then
    echo "ERROR: NES_WORKER_TESTDATA environment variable must be set" >&2
    echo "Usage: NES_WORKER_TESTDATA=/path/to/cli/testdata" >&2
    exit 1
  fi

  if [ ! -f "$NES_WORKER" ]; then
    echo "ERROR: NES_WORKER file does not exist: $NES_WORKER" >&2
    exit 1
  fi

  if [ ! -x "$NES_WORKER" ]; then
    echo "ERROR: NES_WORKER file is not executable: $NES_WORKER" >&2
    exit 1
  fi

  # Print environment info for debugging
  echo "# Using NES_WORKER: $NES_WORKER" >&3
  echo "# Using NES_WORKER_TESTDATA: $NES_WORKER_TESTDATA" >&3
}

teardown_file() {
  # Clean up any global resources if needed
  echo "# Test suite completed" >&3
}

setup() {
  export TMP_DIR=$(mktemp -d)

  cp -r "$NES_WORKER_TESTDATA" "$TMP_DIR"
  cd "$TMP_DIR" || exit

  echo "# Using TEST_DIR: $TMP_DIR" >&3
}

teardown() {
  # Clean up temporary directory
  if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
    rm -rf "$TMP_DIR"
  fi
}

# Give graceful SIGTERM shutdown a bounded amount of time. GNU timeout exits with 124 when SIGTERM works and 137 when it had to
# escalate to SIGKILL, so tests expecting a live worker must continue to require exactly 124.
worker_timeout() {
  local duration="$1"
  shift
  run timeout --kill-after=40s "$duration" "$NES_WORKER" "$@"
  [ "$status" -ne 137 ] # graceful termination must not require SIGKILL
}

@test "worker shows help" {
  run $NES_WORKER --help
  [ "$status" -eq 0 ]

  # Randomly pick words from the expected output
  echo "$output" | grep -q "worker"
  echo "$output" | grep -q "total_memory_in_bytes"
  echo "$output" | grep -q "query_engine"
  echo "$output" | grep -q "INTERPRETER"
}

@test "worker shows version" {
  run $NES_WORKER --version
  [ "$status" -eq 0 ]

  [[ "${lines[0]}" == "nes-single-node-worker "* ]]
  echo "$output" | grep -q "commit:"
}

@test "worker launches and stays alive" {
  worker_timeout 5s -- --grpc=127.0.0.1:0
  [ "$status" -eq 124 ] # killed by timeout
  grep "Starting SingleNodeWorker" singleNodeWorker.log
  grep -E "Server listening on port [1-9][0-9]* \(configured address: 127\.0\.0\.1:0\)" singleNodeWorker.log
}

@test "worker accepts grpc address" {
  worker_timeout 5s -- --grpc=localhost:55555
  [ "$status" -eq 124 ] # killed by timeout
  grep "localhost:55555" singleNodeWorker.log

  worker_timeout 5s -- --grpc=0.0.0.0:55555
  [ "$status" -eq 124 ] # killed by timeout
  grep "0.0.0.0:55555" singleNodeWorker.log
}

@test "worker rejects bad grpc address" {
  # DNS Name is Valid, but cannot be resolved. The exact getaddrinfo error string differs
  # depending on whether a DNS server is reachable (EAI_NONAME "Name or service not known")
  # or not (EAI_AGAIN "Temporary failure in name resolution"), so we only assert that the
  # worker logged a clean gRPC-startup failure rather than matching the resolver message.
  worker_timeout 10s -- --grpc=asdf.asdf.asdf:55555

  grep "Failed to start GRPC Server" singleNodeWorker.log

  # DNS Name is Invalid
  worker_timeout 10s -- --grpc=wow!:55555
  grep "Invalid hostname: 'wow!'" singleNodeWorker.log
  [ "$status" -ne 0 ]
}

@test "worker accepts valid configs" {
  # The fixture uses an ephemeral gRPC port, without overlapping file and CLI settings.
  worker_timeout 5s --workerConfig=tests/good/config.yaml
  [ "$status" -eq 124 ] # killed by timeout
  grep "Starting SingleNodeWorker" singleNodeWorker.log
}

@test "worker rejects overlapping YAML and CLI options" {
  # The YAML config sets admission_queue_size=1024; setting it on the CLI as well is an error,
  # regardless of the values: an option belongs in exactly one of the two. As with the memory-budget
  # errors below, the process can linger to the timeout rather than exiting fast, so the logged marker
  # -- not the exit code -- is the reliable signal that the overlap was rejected.
  worker_timeout 5s --workerConfig=tests/good/config.yaml -- --worker.query_engine.admission_queue_size=2048
  grep "must not both set the same option" singleNodeWorker.log
  grep "worker.query_engine.admission_queue_size" singleNodeWorker.log
}

@test "worker accepts disjoint YAML and CLI options" {
  # The YAML config does not set enable_event_trace; setting it via CLI is fine.
  worker_timeout 5s --workerConfig=tests/good/config.yaml -- --enable_event_trace=true
  [ "$status" -eq 124 ] # killed by timeout
  ! grep "must not both set the same option" singleNodeWorker.log
  grep "Starting SingleNodeWorker" singleNodeWorker.log
}

# Locks the config contract for the memory-budget options. Degenerate values are rejected at config-parse time by
# their validators, which log a clear error marker. Asserting on that marker (rather than the exit code) keeps the
# check reliable across build types. A healthy worker never logs these.

@test "worker rejects total_memory_in_bytes of 0" {
  # A zero budget yields zero pooled buffers, which cannot back the internal MPMC queues. NonZeroValidation rejects
  # it at config-parse time.
  worker_timeout 5s -- --grpc=127.0.0.1:0 --worker.total_memory_in_bytes=0
  grep -E "invalid config parameter|Validator" singleNodeWorker.log
  grep "total_memory_in_bytes" singleNodeWorker.log
}

@test "worker rejects a byte unit without the B" {
  worker_timeout 5s -- --grpc=127.0.0.1:0 --worker.total_memory_in_bytes=1Gi
  grep "invalid config parameter" singleNodeWorker.log
  grep "byte units end in 'B', use \"GiB\" instead of \"Gi\"" singleNodeWorker.log
}

@test "worker rejects unpooled_memory_fraction out of range" {
  # The fraction is validated to [0.0, 1.0] at config-parse time, so both bounds are rejected there.
  worker_timeout 5s -- --grpc=127.0.0.1:0 --worker.unpooled_memory_fraction=1.5
  grep -E "invalid config parameter|Validator" singleNodeWorker.log
  grep -i "unpooled_memory_fraction" singleNodeWorker.log

  worker_timeout 5s -- --grpc=127.0.0.1:0 --worker.unpooled_memory_fraction=-0.1
  grep -E "invalid config parameter|Validator" singleNodeWorker.log
  grep -i "unpooled_memory_fraction" singleNodeWorker.log
}

@test "worker rejects buffer and network settings that exceed 32 bits" {
  local fields=(buffer_alignment_in_bytes default_query_execution.operator_buffer_size
                network.sender_queue_size network.max_pending_acks network.receiver_queue_size
                network.sender_io_threads network.receiver_io_threads)
  local options=()
  for field in "${fields[@]}"; do
    options+=("--worker.$field=4294967296")
  done
  worker_timeout 5s -- --grpc=127.0.0.1:0 "${options[@]}"
  for field in "${fields[@]}"; do
    grep -iF "worker.$field: invalid config parameter" singleNodeWorker.log
  done
}

@test "worker rejects non-power-of-two buffer_alignment_in_bytes" {
  # 48 is not a power of two. Rejected at config-parse time by PowerOfTwoValidation, so this holds on
  # every build type (a BufferManager PRECONDITION would be compiled out in the no-assert Benchmark build).
  worker_timeout 5s -- --grpc=127.0.0.1:0 --worker.buffer_alignment_in_bytes=48
  grep -E "invalid config parameter|Validator" singleNodeWorker.log
  grep -i "buffer_alignment_in_bytes" singleNodeWorker.log
}

@test "worker accepts unpooled_memory_fraction of 0.0 (all pooled)" {
  worker_timeout 5s -- --grpc=127.0.0.1:0 --worker.unpooled_memory_fraction=0.0
  [ "$status" -eq 124 ] # stays alive
}

@test "worker ignores SIGPIPE" {
  [ -d /proc/self ] || skip "requires procfs"

  setsid "$NES_WORKER" -- --grpc=127.0.0.1:0>worker.out 2>&1 </dev/null 3>&- &
  local worker_pid=$!

  local i
  for i in $(seq 1 100); do
    grep -q "Server listening on port" singleNodeWorker.log 2>/dev/null && break
    kill -0 "$worker_pid" 2>/dev/null || break
    sleep 0.2
  done
  if ! kill -0 "$worker_pid" 2>/dev/null; then
    cat worker.out singleNodeWorker.log >&2 || true
    wait "$worker_pid" || echo "worker exited with status $?" >&2
    return 1
  fi

  local sig_ign
  sig_ign=$(awk '/^SigIgn:/ {print $2}' "/proc/$worker_pid/status")

  kill -TERM "$worker_pid"
  wait "$worker_pid" || true

  [ $(( 0x$sig_ign & 0x1000 )) -ne 0 ] # SIGPIPE is signal 13, bit 12 of the mask
}
