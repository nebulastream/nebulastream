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
  nes_require_env NES_TEST_TMP_DIR
  nes_require_executable "$NES_COORDINATOR"
  echo "# Using NES_COORDINATOR: $NES_COORDINATOR" >&3
}

setup() { nes_offline_setup; }

teardown() { nes_coordinator_stop; }

query_completed() {
  [ "$(nes_coordinator_sql 'SHOW QUERIES' | jq -r '.Queries[0].query.state')" = "Completed" ]
}

@test "nes-coordinator shows help" {
  run "$NES_COORDINATOR" --help
  assert_success
  assert_output --partial '[default: 127.0.0.1:7373]'
}

@test "a query runs to completion on the embedded worker and the catalog survives a restart" {
  nes_coordinator_start
  printf '1\n2\n3\n' >input.csv

  nes_coordinator_sql 'CREATE LOGICAL SOURCE demo(value UINT64)'
  nes_coordinator_sql "CREATE PHYSICAL SOURCE FOR demo TYPE File SET('$PWD/input.csv' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER.\"TYPE\")"
  nes_coordinator_sql "CREATE SINK result(value UINT64) TYPE File SET('$PWD/output.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER.\"TYPE\")"
  nes_coordinator_sql 'SELECT value FROM demo INTO result'

  wait_until query_completed
  [ "$(tail -n +2 output.csv | tr '\n' ' ')" = "1 2 3 " ]
  nes_coordinator_stop

  nes_coordinator_start
  run nes_coordinator_sql 'SHOW LOGICAL SOURCES'
  assert_success
  assert_json_equal '["DEMO"]' "$(echo "$output" | jq '[.LogicalSource[].name]')"

  run nes_coordinator_sql 'SHOW WORKERS'
  assert_success
  assert_json_equal '["localhost:8080"]' "$(echo "$output" | jq '[.Workers[].host_addr]')"
}

@test "a memory catalog is empty after a restart" {
  nes_coordinator_start --catalog memory
  nes_coordinator_sql 'CREATE LOGICAL SOURCE demo(value UINT64)'
  nes_coordinator_stop

  nes_coordinator_start --catalog memory
  run nes_coordinator_sql 'SHOW LOGICAL SOURCES'
  assert_success
  assert_json_equal '[]' "$(echo "$output" | jq '[.LogicalSource[].name]')"
}

@test "a second instance on the same address fails to start" {
  nes_coordinator_start

  # The second instance gets a separate state directory.
  # It must not exist afterwards, which shows that the instance failed before it opened the catalog.
  run env XDG_STATE_HOME="$PWD/second-state" "$NES_COORDINATOR" --listen "${NES_COORDINATOR_URL#http://}"
  [ "$status" -eq 1 ]
  assert_output --partial 'failed to bind'
  [ ! -e second-state ]
}
