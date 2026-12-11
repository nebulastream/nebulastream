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

NES_REPL="$NES_REPL_EMBEDDED"

setup_file()    { nes_offline_setup_file; }
teardown_file() { nes_offline_teardown_file; }
setup() {
  nes_offline_setup
  export XDG_STATE_HOME="$PWD/.xdg-state"
}

@test "nes-repl shows help" {
  run $NES_REPL --help
  [ "$status" -eq 0 ]
}

@test "basic test" {
  run $NES_REPL -f JSON <tests/sql-file-tests/good/test_large.sql
  [ "$status" -eq 0 ]

  # In JSON mode the REPL prints one pretty-printed StatementResult per statement;
  # slurp the whole stream into an array so we can address each result by index.
  results=$(printf '%s' "$output" | jq -s '.')
  assert_json_equal '8' "$(echo "$results" | jq '. | length')"

  # In a schema, the data type [3,true] is a nullable UINT64.
  assert_json_contains '{"CreatedLogicalSource":{"name":"ENDLESS","schema":[{"name":"TS","dataType":[3,true]}]}}' "$(echo "$results" | jq '.[0]')"
  assert_json_contains '{"CreatedPhysicalSource":{"logical_source":"ENDLESS","host_addr":"localhost:8080","source_type":"GENERATOR","parser_config":{"inputFormatterType":"CSV"}}}' "$(echo "$results" | jq '.[1]')"
  assert_json_contains '{"CreatedSink":{"name":"SOMESINK","host_addr":"localhost:8080","sink_type":"FILE","schema":[{"name":"TS","dataType":[3,true]}]}}' "$(echo "$results" | jq '.[2]')"
  assert_json_equal '{"Queries":[]}' "$(echo "$results" | jq '.[3]')"

  # SELECT ... INTO creates a query with an auto-assigned integer id.
  # No statement waits for a query to start or stop, so how far the query has got by the time each
  # result is produced depends on machine speed. Only the identity of the query is asserted here.
  # Whether it actually reaches a running and then a stopped state is covered by the on-exit tests.
  assert_json_contains '{"id":1}' "$(echo "$results" | jq '.[4].CreatedQuery.query')"
  [ "$(echo "$results" | jq -r '.[4].CreatedQuery.query.state')" != "Failed" ]
  # SHOW QUERIES WHERE id = 1 lists it.
  assert_json_contains '{"id":1}' "$(echo "$results" | jq '.[5].Queries[0].query')"
  # STOP QUERY WHERE id = 1 reports the query it applied to.
  assert_json_contains '{"id":1}' "$(echo "$results" | jq '.[6].StoppedQueries[0]')"
  [ "$(echo "$results" | jq -r '.[6].StoppedQueries[0].state')" != "Failed" ]
  # A stopped query stays in the catalog, so the final SHOW still lists it.
  assert_json_contains '{"id":1}' "$(echo "$results" | jq '.[7].Queries[0].query')"
}

@test "several statements on one line" {
  run $NES_REPL -f JSON <<<"SHOW QUERIES; SHOW SINKS;"
  [ "$status" -eq 0 ]

  results=$(printf '%s' "$output" | jq -s '.')
  assert_json_equal '2' "$(echo "$results" | jq '. | length')"
  assert_json_equal '{"Queries":[]}' "$(echo "$results" | jq '.[0]')"
}

@test "restart on a persistent catalog keeps the embedded worker" {
  run $NES_REPL --persistent <<<"SHOW WORKERS;"
  [ "$status" -eq 0 ]

  run $NES_REPL --persistent <<<"SHOW WORKERS;"
  [ "$status" -eq 0 ]
}

@test "workload applied twice" {
  run $NES_REPL --persistent -f JSON <tests/sql-file-tests/good/idempotent_workload.sql
  [ "$status" -eq 0 ]
  first=$(printf '%s' "$output" | jq -s '.[2].CreatedQuery.query.id')

  # The controller starts the query again on the new embedded worker, and the REPL can exit before the worker has executed that start.
  # The shutdown must not print an error, so the test checks stderr separately from the JSON on stdout.
  run --separate-stderr $NES_REPL --persistent -f JSON <tests/sql-file-tests/good/idempotent_workload.sql
  [ "$status" -eq 0 ]
  [ -z "$stderr" ]
  assert_json_equal "$first" "$(printf '%s' "$output" | jq -s '.[2].CreatedQuery.query.id')"

  run --separate-stderr $NES_REPL --persistent -f JSON <<<"SHOW QUERIES; SHOW PHYSICAL SOURCES; SHOW SINKS;"
  [ "$status" -eq 0 ]
  [ -z "$stderr" ]
  assert_json_equal '[1,1,1]' "$(printf '%s' "$output" | jq -s -c 'map(to_entries[0].value | length)')"
}

# The input formatter types come with the build, so a fresh catalog lists them.
@test "show input formatters lists the built-in types" {
  run --separate-stderr $NES_REPL -f JSON <<<"SHOW INPUT FORMATTERS; SHOW INPUT FORMATTERS WHERE NAME = 'csv';"
  [ "$status" -eq 0 ]

  results=$(printf '%s' "$output" | jq -s '.')
  assert_json_equal '["CSV","JSON"]' "$(echo "$results" | jq -c '[.[0].InputFormatters[].type] | unique')"
  assert_json_equal '["CSV"]' "$(echo "$results" | jq -c '[.[1].InputFormatters[].type] | unique')"
  assert_json_equal '"PARALLEL"' "$(echo "$results" | jq -c '[.[1].InputFormatters[] | select(.option == "INPUT_FORMATTER.EXECUTION")][0].defaultValue')"
}

# The workers are this process, so every one of them reports the build the repl was linked with.
@test "show version reports the embedded worker build info" {
  run $NES_REPL -f JSON <tests/sql-file-tests/good/show_version.sql
  [ "$status" -eq 0 ]

  results=$(printf '%s' "$output" | jq -s '.')
  versions=$(echo "$results" | jq '.[0].WorkerVersions')
  assert_json_equal '1' "$(echo "$versions" | jq '. | length')"
  [ "$(echo "$versions" | jq -r '.[0].worker')" = "localhost:8080" ]
  [ "$(echo "$versions" | jq -r '.[0].error')" = "null" ]

  version=$(echo "$versions" | jq -r '.[0].version')
  [[ "$(echo "$version" | sed -n '1p')" == "nes-single-node-worker "* ]]
  echo "$version" | grep -q "commit:"

  [ "$(echo "$results" | jq -r '.[1].WorkerVersions[0].worker')" = "localhost:8080" ]
  assert_json_equal '[]' "$(echo "$results" | jq '.[2].WorkerVersions')"
}

@test "launch multiple queries distributed" {
  run $NES_REPL -f JSON <tests/sql-file-tests/good/multiple_queries_distributed.sql
  [ "$status" -eq 0 ]
}

@test "launch bad query should fail distributed" {
  run $NES_REPL -f JSON <tests/sql-file-tests/bad/invalid_projection_distributed.sql
  [ "$status" -ne 0 ]
  grep "invalid query syntax" nes-repl.log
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

@test "EXPLAIN over 2-node topology places sources upstream and join downstream" {
  run $NES_REPL -f JSON <tests/sql-file-tests/good/explain_distributed.sql
  [ "$status" -eq 0 ]

  # Each statement produces one pretty-printed result spanning several lines, so an output line index
  # does not identify a statement. Collect the results into an array and index that instead. The six
  # EXPLAIN statements are the last six.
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
    echo "$results" | jq -j ".[$1].ExplainedQuery" | sed 's/[[:space:]]*$//'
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
      INPUT_FORMATTER(CSV)
        SOURCE(STREAM)
    WATERMARK_ASSIGNER(Event time)
      INPUT_FORMATTER(CSV)
        SOURCE(STREAM2)
EOF
)"

  assert_equal "$(extract_explain "$i_distributed_text")" "$(cat <<'EOF'
== Decomposed Plans ==
-- 1 plan(s) on sink-node:8080 --
0:
SINK(VOID)
  Join(INNER_JOIN, ID = ID2)
    SOURCE(NETWORK)
    SOURCE(NETWORK)


-- 2 plan(s) on source-node:8080 --
0:
SINK(NETWORK)
  WATERMARK_ASSIGNER(Event time)
    INPUT_FORMATTER(CSV)
      SOURCE(STREAM)


1:
SINK(NETWORK)
  WATERMARK_ASSIGNER(Event time)
    INPUT_FORMATTER(CSV)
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
               │                              │
     INPUT_FORMATTER(CSV)           INPUT_FORMATTER(CSV)
              ┌┘                             ┌┘
       SOURCE(STREAM)                SOURCE(STREAM2)
EOF
)"

  assert_equal "$(extract_explain "$i_distributed_visual")" "$(cat <<'EOF'
== Decomposed Plans ==
-- 1 plan(s) on sink-node:8080 --
0:

          SINK(VOID)
               │
  Join(INNER_JOIN, ID = ID2)
       ┌───────┴───────┐
SOURCE(NETWORK) SOURCE(NETWORK)


-- 2 plan(s) on source-node:8080 --
0:

        SINK(NETWORK)
               │
WATERMARK_ASSIGNER(Event time)
               │
     INPUT_FORMATTER(CSV)
               │
        SOURCE(STREAM)


1:

        SINK(NETWORK)
               │
WATERMARK_ASSIGNER(Event time)
               │
     INPUT_FORMATTER(CSV)
               │
       SOURCE(STREAM2)
EOF
)"
}

