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

setup_file()    { nes_offline_setup_file; }
teardown_file() { nes_offline_teardown_file; }
setup() {
  nes_offline_setup
  NES_REPL_REMOTE="$NES_REPL"
  NES_REPL="$NES_REPL_EMBEDDED"
  export XDG_STATE_HOME="$PWD/.xdg-state"
}

@test "nes-repl shows help" {
  run $NES_REPL --help
  [ "$status" -eq 0 ]
}

@test "basic test" {
  run $NES_REPL -f JSON <tests/sql-file-tests/good/test_large.sql
  [ "$status" -eq 0 ]

  # In JSON mode the REPL prints one result table per statement, each on one line.
  # `jq -s` reads all of them into one array, so the test reads each result by its index.
  results=$(printf '%s' "$output" | jq -s '.')
  assert_json_equal '8' "$(echo "$results" | jq '. | length')"

  # In a schema, the data type [3,true] is a nullable UINT64.
  assert_json_contains '{"command":"CREATE LOGICAL SOURCE","rows":[{"name":"ENDLESS","schema":[{"name":"TS","dataType":[3,true]}]}]}' "$(echo "$results" | jq '.[0]')"
  assert_json_contains '{"command":"CREATE PHYSICAL SOURCE","rows":[{"logical_source":"ENDLESS","worker":"EMBEDDED","source_type":"GENERATOR","parser_config":{"inputFormatterType":"CSV"}}]}' "$(echo "$results" | jq '.[1]')"
  assert_json_contains '{"command":"CREATE SINK","rows":[{"name":"SOMESINK","worker":"EMBEDDED","sink_type":"FILE","schema":[{"name":"TS","dataType":[3,true]}]}]}' "$(echo "$results" | jq '.[2]')"
  assert_json_equal '{"command":"SHOW QUERIES","rows":[]}' "$(echo "$results" | jq '.[3] | {command, rows}')"

  # SELECT ... INTO creates a query with an auto-assigned integer id.
  # No statement waits for a query to start or stop, so how far the query has got by the time each
  # result is produced depends on machine speed. Only the identity of the query is asserted here.
  # Whether it actually reaches a running and then a stopped state is covered by the on-exit tests.
  assert_json_contains '{"id":1}' "$(echo "$results" | jq '.[4].rows[0]')"
  [ "$(echo "$results" | jq -r '.[4].rows[0].state')" != "Failed" ]
  # SHOW QUERIES WHERE id = 1 lists it.
  assert_json_contains '{"id":1}' "$(echo "$results" | jq '.[5].rows[0]')"
  # STOP QUERY WHERE id = 1 reports the query it applied to.
  assert_json_contains '{"id":1}' "$(echo "$results" | jq '.[6].rows[0]')"
  [ "$(echo "$results" | jq -r '.[6].rows[0].state')" != "Failed" ]
  # A stopped query stays in the catalog, so the final SHOW still lists it.
  assert_json_contains '{"id":1}' "$(echo "$results" | jq '.[7].rows[0]')"
}

@test "several statements on one line" {
  run $NES_REPL -f JSON <<<"SHOW QUERIES; SHOW SINKS;"
  [ "$status" -eq 0 ]
  [ "${#lines[@]}" -eq 2 ]

  results=$(printf '%s' "$output" | jq -s '.')
  assert_json_equal '2' "$(echo "$results" | jq '. | length')"
  assert_json_equal '{"command":"SHOW QUERIES","rows":[]}' "$(echo "$results" | jq '.[0] | {command, rows}')"
}

@test "shared REPL and CLI catalog" {
  "$NES_REPL_REMOTE" -f JSON <<<"CREATE WORKER w SET ('localhost:8080' AS HOST, 'localhost:9090' AS DATA);"
  run "$NES_REPL_REMOTE" -f JSON <<<"SHOW WORKERS;"
  [ "$status" -eq 0 ]
  jq -e '[.rows[].name] == ["W"]' <<<"$output"

  "$NES_CLI" reset
  run "$NES_REPL_REMOTE" -f JSON <<<"SHOW WORKERS;"
  [ "$status" -eq 0 ]
  jq -e '.rows == []' <<<"$output"
}

@test "embedded session isolation" {
  "$NES_REPL" -f JSON <<<"CREATE WORKER w SET ('localhost:9091' AS DATA);"
  run "$NES_REPL" -f JSON <<<"SHOW WORKERS;"
  [ "$status" -eq 0 ]
  jq -e '(.rows | length) == 1 and (.rows[0] | .name == "EMBEDDED" and has("host_addr") and .host_addr == null)' <<<"$output"
  [ ! -e "$XDG_STATE_HOME/nebulastream/coordinator.db" ]
}

@test "workload applied twice" {
  local workload=tests/sql-file-tests/good/idempotent_workload.sql
  run "$NES_REPL" -f JSON < <(cat "$workload" "$workload"; echo "SHOW QUERIES; SHOW PHYSICAL SOURCES; SHOW SINKS;")
  [ "$status" -eq 0 ]
  assert_json_equal '[1,1,1]' "$(jq -s '.[-3:] | map(.rows | length)' <<<"$output")"
}

@test "embedded worker versions" {
  run $NES_REPL -f JSON <tests/sql-file-tests/good/show_version.sql
  [ "$status" -eq 0 ]

  results=$(printf '%s' "$output" | jq -s '.')
  versions=$(echo "$results" | jq '.[1].rows')
  assert_json_equal '["EMBEDDED","LOCAL_NODE"]' "$(jq '[.[].worker]' <<<"$versions")"
  jq -e 'all(.[]; .error == null) and .[0].version == .[1].version' <<<"$versions"

  version=$(echo "$versions" | jq -r '.[0].version')
  [[ "$(echo "$version" | sed -n '1p')" == "nes-single-node-worker "* ]]
  echo "$version" | grep -q "commit:"

  assert_json_equal '["EMBEDDED"]' "$(jq '[.[2].rows[].worker]' <<<"$results")"
  assert_json_equal '[]' "$(echo "$results" | jq '.[3].rows')"
}

@test "CREATE WORKER host validation" {
  run $NES_REPL -f JSON <<<"CREATE WORKER w SET ('localhost:8080' AS HOST, 'localhost:9091' AS DATA);"
  [ "$status" -ne 0 ]
  grep "omit HOST for worker W in embedded mode" nes-repl.log

  run $NES_REPL_REMOTE -f JSON <<<"CREATE WORKER w SET ('localhost:9091' AS DATA);"
  [ "$status" -ne 0 ]
  grep "worker W requires HOST in remote mode" nes-repl.log
}

@test "launch multiple queries" {
  run $NES_REPL -f JSON <tests/sql-file-tests/good/multiple_queries.sql
  [ "$status" -eq 0 ]
}

@test "launch bad query should fail" {
  run $NES_REPL -f JSON <tests/sql-file-tests/bad/invalid_projection.sql
  [ "$status" -ne 0 ]
  grep "invalid query syntax" nes-repl.log
}

@test "Fail on invalid optimizer config name" {
  run $NES_REPL -- --optimizer.test_invalid_config_name=INVALID
  [ "$status" -ne 0 ]
  grep -i "Unresolvable fields: optimizer.test_invalid_config_name" nes-repl.log
}

@test "Fail on invalid optimizer config value" {
  run $NES_REPL -- --optimizer.join_strategy=INVALID
  [ "$status" -ne 0 ]
  grep "Invalid join strategy, must be NESTED_LOOP_JOIN, HASH_JOIN or OPTIMIZER_CHOOSES: INVALID" nes-repl.log
}

@test "embedded worker data exchange" {
  run timeout 30 $NES_REPL --on-exit WAIT_FOR_QUERY_TERMINATION <<'SQL'
CREATE WORKER upstream SET ('localhost:9091' AS DATA, 'EMBEDDED' AS "DOWNSTREAM");
CREATE LOGICAL SOURCE items(id UINT64);
CREATE PHYSICAL SOURCE FOR items TYPE Generator SET(
    'upstream' AS SOURCE.WORKER, 'CSV' AS INPUT_FORMATTER."TYPE",
    'ALL' AS GENERATOR_SOURCE.STOP_GENERATOR_WHEN_SEQUENCE_FINISHES,
    'SEQUENCE UINT64 0 3 1' AS GENERATOR_SOURCE.GENERATOR_SCHEMA);
CREATE SINK result(id UINT64) TYPE File SET('out.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
SELECT id FROM items INTO result;
SQL
  [ "$status" -eq 0 ]
  diff <(printf 'ID:UINT64:IS_NULLABLE\n0\n1\n2\n') out.csv
}

@test "EXPLAIN over 2-node topology places sources upstream and join downstream" {
  run $NES_REPL -f JSON <tests/sql-file-tests/good/explain_distributed.sql
  [ "$status" -eq 0 ]

  # The six EXPLAIN statements are the last six.
  results=$(printf '%s' "$output" | jq -s '.')
  local n
  n=$(echo "$results" | jq 'length')
  local i_logical_text=$((n - 6))
  local i_optimized_text=$((n - 5))
  local i_distributed_text=$((n - 4))
  local i_logical_visual=$((n - 3))
  local i_optimized_visual=$((n - 2))
  local i_distributed_visual=$((n - 1))

  # `sed` inside extract_explain right-trims each line so VISUAL padding does not need to
  # live as trailing whitespace in the .bats source.
  extract_explain() {
    echo "$results" | jq -j ".[$1].rows[0].plan" | sed 's/[[:space:]]*$//'
  }

  assert_equal "$(extract_explain "$i_logical_text")" "$(cat <<'EOF'
== Initial Logical Plan ==
ANONYMOUS_SINK(VOID)
  PROJECTION(fields: [START, END, ID, VALUE, TIMESTAMP, ID2, VALUE2, TIMESTAMP2])
    PROJECTION(fields: [*])
      Join(INNER_JOIN, ID = ID2)
        WATERMARK_ASSIGNER(Event time)
          PROJECTION(fields: [*])
            SOURCE(STREAM)
        WATERMARK_ASSIGNER(Event time)
          PROJECTION(fields: [*])
            SOURCE(STREAM2)
EOF
)"

  assert_equal "$(extract_explain "$i_optimized_text")" "$(cat <<'EOF'
== Optimized Global Plan ==
SINK(VOID)
  Join(INNER_JOIN, ID = ID2)
    WATERMARK_ASSIGNER(Event time)
      SOURCE(STREAM)
    WATERMARK_ASSIGNER(Event time)
      SOURCE(STREAM2)
EOF
)"

  assert_equal "$(extract_explain "$i_distributed_text")" "$(cat <<'EOF'
== Decomposed Plans ==
-- 1 plan(s) on SINK_NODE --
0:
SINK(VOID)
  Join(INNER_JOIN, ID = ID2)
    SOURCE(NETWORK)
    SOURCE(NETWORK)


-- 2 plan(s) on SOURCE_NODE --
0:
SINK(NETWORK)
  WATERMARK_ASSIGNER(Event time)
    SOURCE(STREAM)


1:
SINK(NETWORK)
  WATERMARK_ASSIGNER(Event time)
    SOURCE(STREAM2)
EOF
)"

  assert_equal "$(extract_explain "$i_logical_visual")" "$(cat <<'EOF'
== Initial Logical Plan ==

                    ANONYMOUS_SINK(VOID)
                              │
PROJECTION(fields: [START, END, ID, VALUE, TIMESTAMP, ID2...
                              │
                   PROJECTION(fields: [*])
                              │
                 Join(INNER_JOIN, ID = ID2)
               ┌──────────────┴───────────────┐
WATERMARK_ASSIGNER(Event time) WATERMARK_ASSIGNER(Event time)
               │                              │
   PROJECTION(fields: [*])        PROJECTION(fields: [*])
              ┌┘                             ┌┘
       SOURCE(STREAM)                SOURCE(STREAM2)
EOF
)"

  assert_equal "$(extract_explain "$i_optimized_visual")" "$(cat <<'EOF'
== Optimized Global Plan ==

                         SINK(VOID)
                              │
                 Join(INNER_JOIN, ID = ID2)
               ┌──────────────┴───────────────┐
WATERMARK_ASSIGNER(Event time) WATERMARK_ASSIGNER(Event time)
              ┌┘                             ┌┘
       SOURCE(STREAM)                SOURCE(STREAM2)
EOF
)"

  assert_equal "$(extract_explain "$i_distributed_visual")" "$(cat <<'EOF'
== Decomposed Plans ==
-- 1 plan(s) on SINK_NODE --
0:

          SINK(VOID)
               │
  Join(INNER_JOIN, ID = ID2)
       ┌───────┴───────┐
SOURCE(NETWORK) SOURCE(NETWORK)


-- 2 plan(s) on SOURCE_NODE --
0:

        SINK(NETWORK)
               │
WATERMARK_ASSIGNER(Event time)
               │
        SOURCE(STREAM)


1:

        SINK(NETWORK)
               │
WATERMARK_ASSIGNER(Event time)
               │
       SOURCE(STREAM2)
EOF
)"
}

