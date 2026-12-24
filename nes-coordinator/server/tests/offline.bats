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

source "$NES_BATS_LIB"

setup_file() {
  nes_require_env NES_COORDINATOR
  nes_require_env NES_WORKER
  nes_require_env NES_TEST_TMP_DIR
  nes_require_executable "$NES_COORDINATOR"
  nes_require_executable "$NES_WORKER"
  echo "# Using NES_COORDINATOR: $NES_COORDINATOR" >&3
  echo "# Using NES_WORKER: $NES_WORKER" >&3
}

setup() { nes_offline_setup; }

teardown() {
  # bats takes only the status of the last command of a teardown, so the teardown returns the status of the stop at the end.
  local status=0
  if [ -n "${COORDINATOR_PAUSED:-}" ]; then
    kill -CONT "$NES_COORDINATOR_PID" 2>/dev/null || true
  fi
  nes_coordinator_stop || status=$?
  if [ -n "${WORKER_PID:-}" ]; then
    kill -KILL "$WORKER_PID" 2>/dev/null || true
  fi
  return "$status"
}

query_completed() {
  [ "$(nes_coordinator_sql 'SHOW QUERIES' | jq -r '.rows[0].state')" = "Completed" ]
}

query_running() {
  [ "$(nes_coordinator_sql 'SHOW QUERIES' | jq -r '.rows[0].state')" = "Running" ]
}

start_worker() {
  # Port 0 lets the kernel choose a free port, and the worker logs its port:
  #   Server listening on port 41237 (configured address: 127.0.0.1:0)
  env --default-signal=INT "$NES_WORKER" -- --grpc=127.0.0.1:0 "$@" >worker.out 2>&1 3>&- &
  WORKER_PID=$!
  wait_until grep -q 'Server listening on port [0-9][0-9]* ' worker.out
  WORKER_ADDRESS="127.0.0.1:$(sed -n 's/.*Server listening on port \([0-9][0-9]*\) .*/\1/p' worker.out)"
}

start_with_manual_registration() {
  start_worker
  nes_coordinator_start
  run nes_coordinator_sql 'SHOW WORKERS'
  assert_success
  assert_json_equal '[]' "$(jq '.rows' <<<"$output")"

  # The test starts the worker without a data address, so nothing listens on the data address of this registration.
  # That is enough, because one worker runs the whole query and no data crosses the network.
  nes_coordinator_sql "CREATE WORKER remote_node SET ('$WORKER_ADDRESS' AS HOST, '127.0.0.1:9090' AS DATA)"
}

registration_address() {
  sed -n 's|^listening on grpc://||p' nes-coordinator.err
}

@test "a rejected join fails startup and reports the target" {
  nes_coordinator_start
  local grpc
  grpc=$(registration_address)
  nes_coordinator_sql "CREATE WORKER \"worker-1\" SET ('localhost:8080' AS HOST, 'localhost:9090' AS DATA)"
  run timeout --kill-after=5s 10s "$NES_WORKER" -- --hostname=127.0.0.1 --name=worker-1 --grpc=127.0.0.1:0 --coordinator="$grpc"
  [ "$status" -eq 1 ]
  assert_output --partial "Could not register worker 'worker-1' with $grpc"
  assert_output --partial "ALREADY_EXISTS"
  [[ "$output" != *Retrying* ]]
}

stop_worker() {
  local signal="$1" expected="$2" exit_code=0
  kill "-$signal" "$WORKER_PID"
  timeout 5 tail --pid="$WORKER_PID" -s 0.05 -f /dev/null
  wait "$WORKER_PID" || exit_code=$?
  unset WORKER_PID
  [ "$exit_code" -eq "$expected" ]
  grep -Fq "Received signal $((expected - 128)). Shutting down." singleNodeWorker.log
}

@test "a successful join publishes the selected port and survives worker shutdown" {
  nes_coordinator_start
  start_worker --hostname=127.0.0.1 --coordinator="$(registration_address)"
  wait_until grep -q 'Registered worker' worker.out
  stop_worker TERM 143
  "$NES_WORKER" --version >build.txt
  run nes_coordinator_sql 'SHOW VERSION'
  assert_success
  jq -e --rawfile build build.txt '.rows == [{"worker":"127.0.0.1","version":$build,"error":null}]' <<<"$output"
  run nes_coordinator_sql 'SHOW WORKERS'
  assert_success
  jq -e --arg control "$WORKER_ADDRESS" \
    '[.rows[] | [.name, .host_addr, .data_addr]] == [["127.0.0.1", $control, "127.0.0.1:9090"]]' <<<"$output"
}

@test "SIGTERM cancels a join while the coordinator cannot reply" {
  nes_coordinator_start
  local grpc port
  grpc=$(registration_address)
  port=$(printf ':%04X' "${grpc##*:}")
  COORDINATOR_PAUSED=1
  kill -STOP "$NES_COORDINATOR_PID"
  start_worker --hostname=127.0.0.1 --coordinator="$grpc"
  # TCP state 01 means the worker connected, even while the coordinator cannot reply.
  wait_until awk -v port="$port" '$2 ~ (port "$") && $4 == "01" { found = 1 } END { exit !found }' /proc/net/tcp
  stop_worker TERM 143
}

@test "SIGINT stops a worker retrying an unavailable coordinator" {
  nes_coordinator_start
  local grpc
  grpc=$(registration_address)
  nes_coordinator_stop
  start_worker --hostname=127.0.0.1 --coordinator="$grpc"
  wait_until grep -q Retrying worker.out
  stop_worker INT 130
}

@test "nes-coordinator shows help" {
  run "$NES_COORDINATOR" --help
  assert_success
  assert_output --partial '[default: 127.0.0.1:7373]'
  assert_output --partial '[default: 127.0.0.1:7374]'
}

@test "remote query" {
  start_with_manual_registration
  printf '1\n2\n3\n' >input.csv
  nes_coordinator_sql 'CREATE LOGICAL SOURCE demo(value UINT64)'
  nes_coordinator_sql "CREATE PHYSICAL SOURCE FOR demo TYPE File SET('$PWD/input.csv' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER.\"TYPE\", 'remote_node' AS SOURCE.WORKER)"
  nes_coordinator_sql "CREATE SINK result(value UINT64) TYPE File SET('$PWD/output.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER.\"TYPE\", 'remote_node' AS SINK.WORKER)"
  nes_coordinator_sql 'SELECT value FROM demo INTO result'

  wait_until query_completed
  [ "$(tail -n +2 output.csv | tr '\n' ' ')" = "1 2 3 " ]
}

@test "remote catalog survives restart" {
  nes_coordinator_start
  nes_coordinator_sql 'CREATE LOGICAL SOURCE demo(value UINT64)'
  nes_coordinator_stop

  nes_coordinator_start
  run nes_coordinator_sql 'SHOW LOGICAL SOURCES'
  assert_success
  assert_json_equal '["DEMO"]' "$(jq '[.rows[].name]' <<<"$output")"
}

@test "--debug writes debug messages to the log" {
  nes_coordinator_start --debug
  nes_coordinator_sql 'SHOW WORKERS'
  nes_coordinator_stop

  grep -qF '[D]' nes-coordinator.log
  grep -qF '[D]' nes-coordinator.out
}

@test "SIGINT during a remote query" {
  start_with_manual_registration
  nes_coordinator_sql 'CREATE LOGICAL SOURCE endless(value UINT64)'
  nes_coordinator_sql "CREATE PHYSICAL SOURCE FOR endless TYPE Generator SET('remote_node' AS SOURCE.WORKER, 'ALL' AS GENERATOR_SOURCE.STOP_GENERATOR_WHEN_SEQUENCE_FINISHES, 'CSV' AS INPUT_FORMATTER.\"TYPE\", 1 AS GENERATOR_SOURCE.SEED, 'SEQUENCE UINT64 0 10000000000 1' AS GENERATOR_SOURCE.GENERATOR_SCHEMA)"
  nes_coordinator_sql "SELECT value FROM endless INTO Void('remote_node' AS SINK.WORKER, 'NATIVE' AS OUTPUT_FORMATTER.\"TYPE\")"
  wait_until query_running

  # bash starts a background process with SIGINT ignored, so the coordinator only exits if it installed a handler.
  nes_coordinator_stop INT
}

@test "a conflict on either listener fails before opening the catalog" {
  nes_coordinator_start
  local grpc
  grpc=$(registration_address)
  [[ "$grpc" =~ ^127\.0\.0\.1:[1-9][0-9]*$ ]]

  # The second instance gets a separate state directory.
  # It must not exist afterwards, which shows that the instance failed before it opened the catalog.
  local bind
  for bind in "--http-listen=${NES_COORDINATOR_URL#http://}" "--grpc-listen=$grpc"; do
    run env XDG_STATE_HOME="$PWD/second-state" "$NES_COORDINATOR" \
      --http-listen 127.0.0.1:0 --grpc-listen 127.0.0.1:0 "$bind"
    [ "$status" -eq 1 ]
    assert_output --partial "failed to bind ${bind#*=}"
    [ ! -e second-state ]
  done
}

@test "a second instance on the same catalog fails to start" {
  nes_coordinator_start

  run "$NES_COORDINATOR" --listen 127.0.0.1:0 --grpc-listen 127.0.0.1:0
  [ "$status" -eq 1 ]
  assert_output --partial 'is in use by another process'
}

@test "the last HTTP listen option wins across aliases" {
  # The start already passes a loopback address, so this one is the second.
  nes_coordinator_start --http-listen 0.0.0.0:0
  [[ "$NES_COORDINATOR_URL" == http://0.0.0.0:* ]]
}

@test "an invalid optimizer option fails the start" {
  run "$NES_COORDINATOR" --listen 127.0.0.1:0 --grpc-listen 127.0.0.1:0 -- --optimizer.join_strategy=INVALID
  [ "$status" -eq 1 ]
  assert_output --partial 'Invalid join strategy'
}
