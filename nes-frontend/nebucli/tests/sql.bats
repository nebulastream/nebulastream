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

setup() { nes_offline_setup; }

teardown() {
  local status=0
  nes_coordinator_stop || status=$?
  if [ -n "${WORKER_PID:-}" ]; then
    kill -KILL "$WORKER_PID" 2>/dev/null || true
    wait "$WORKER_PID" 2>/dev/null || true
  fi
  return "$status"
}

run_sql() {
  # CTest sets NES_COORDINATOR to the server executable outside the client process.
  run --separate-stderr env NES_COORDINATOR="$NES_COORDINATOR_URL" timeout 15 "$NES_CLI" --output json "$@"
}

run_broken_script() {
  local prefix=$1
  shift
  cat >broken.sql <<SQL
CREATE LOGICAL SOURCE ${prefix}_before(value UINT64);
INVALID SQL;
CREATE LOGICAL SOURCE ${prefix}_after(value UINT64);
SQL
  run_sql "$@" -f broken.sql
  assert_failure 1
  [[ "$stderr" == *"400 Bad Request (NES 2000): invalid query syntax"* ]]
}

@test "SQL scripts share the remote catalog, respect --bail and fail without a server" {
  nes_coordinator_start
  run --separate-stderr timeout 15 "$NES_CLI" --coordinator "$NES_COORDINATOR_URL" -c 'CREATE LOGICAL SOURCE demo(value UINT64)'
  assert_success
  assert_output --partial '| DEMO'

  echo 'SHOW LOGICAL SOURCES;' >inspect.sql
  run_sql -f inspect.sql
  assert_success
  assert_json_equal '["DEMO"]' "$(jq '[.rows[].name]' <<<"$output")"

  run_broken_script bail --bail
  run_broken_script default

  run_sql <inspect.sql
  assert_success
  assert_json_equal '["BAIL_BEFORE","DEFAULT_AFTER","DEFAULT_BEFORE","DEMO"]' "$(jq '[.rows[].name] | sort' <<<"$output")"

  nes_coordinator_stop
  export XDG_STATE_HOME="$PWD/client-state"
  run_sql --coordinator http://127.0.0.1:0 -c 'SHOW WORKERS'
  assert_failure 1
  assert_output ''
  [[ "$stderr" == *"coordinator request failed"* ]]
  [[ "$stderr" == *"127.0.0.1:0/sql"* ]]
  assert_not_exists "$XDG_STATE_HOME"
}

# SHOW QUERIES would wake the controller, and the debug log precedes the catalog write.
catalog_has_state() {
  python3 - "$XDG_STATE_HOME/nebulastream/coordinator.db" "$1" "$2" <<'PY'
import sqlite3
import sys

path, query_id, state = sys.argv[1:]
db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
row = db.execute("SELECT state FROM query WHERE id = ?", (query_id,)).fetchone()
sys.exit(row != (state,))
PY
}

assert_query_state() {
  wait_until catalog_has_state "$1" "$2"
  run_sql -c "SHOW QUERIES WHERE id = $1"
  assert_success
  assert_json_contains "{\"rows\":[{\"id\":$1,\"state\":\"$2\"}]}" "$output"
}

@test "the coordinator starts and stops the query after each SQL client exits" {
  "$NES_WORKER" -- --grpc=127.0.0.1:0 >worker.out 2>&1 3>&- &
  WORKER_PID=$!
  wait_until grep -q 'Server listening on port [0-9][0-9]* ' singleNodeWorker.log
  local worker
  worker="127.0.0.1:$(sed -n 's/.*Server listening on port \([0-9][0-9]*\) .*/\1/p' singleNodeWorker.log)"

  nes_coordinator_start --debug
  nes_coordinator_sql "CREATE WORKER remote_node SET ('$worker' AS HOST, '127.0.0.1:9090' AS DATA)"
  nes_coordinator_sql 'CREATE LOGICAL SOURCE endless(value UINT64)'
  nes_coordinator_sql "CREATE PHYSICAL SOURCE FOR endless TYPE Generator SET('remote_node' AS SOURCE.WORKER, 'ALL' AS GENERATOR_SOURCE.STOP_GENERATOR_WHEN_SEQUENCE_FINISHES, 'CSV' AS INPUT_FORMATTER.\"TYPE\", 1 AS GENERATOR_SOURCE.SEED, 'SEQUENCE UINT64 0 10000000000 1' AS GENERATOR_SOURCE.GENERATOR_SCHEMA)"

  # Pause the worker so the CLI must exit before the query can change state on the worker.
  # Each SHOW runs only after the catalog records the change.
  #
  # CLI       SELECT, exit        SHOW       STOP, exit         SHOW
  # worker    paused       resume            paused      resume
  # catalog   Pending             Running    Running            Stopped
  kill -STOP "$WORKER_PID"
  run_sql -c "SELECT value FROM endless INTO Void('remote_node' AS SINK.WORKER, 'NATIVE' AS OUTPUT_FORMATTER.\"TYPE\")"
  assert_success
  local id
  id=$(jq -er '.rows[0].id | numbers' <<<"$output")
  kill -CONT "$WORKER_PID"
  assert_query_state "$id" Running

  kill -STOP "$WORKER_PID"
  run_sql -c "STOP QUERY WHERE id = $id"
  assert_success
  assert_json_contains "{\"rows\":[{\"id\":$id,\"state\":\"Running\"}]}" "$output"
  kill -CONT "$WORKER_PID"
  assert_query_state "$id" Stopped

  nes_coordinator_stop
  # Three setup statements and four CLI calls account for every SQL request.
  run grep -cF 'received: Request(Sql(' nes-coordinator.log
  assert_output 7
}
