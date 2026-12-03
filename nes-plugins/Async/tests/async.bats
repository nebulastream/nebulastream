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

# E2E tests for asynchronously executed functions (HTTP_CALL, ASYNC_DELAY) in the embedded REPL,
# against tests/http_path_server.py, which answers every POST with "<path>:<body>".

source "$NES_BATS_LIB"

NES_REPL="$NES_REPL_EMBEDDED"

# Worker options for every REPL in this file, e.g. the execution mode of the interpreter variant of this suite.
WORKER_ARGS=()
if [ -n "${NES_ASYNC_WORKER_ARGS:-}" ]; then
  read -r -a WORKER_ARGS <<<"-- $NES_ASYNC_WORKER_ARGS"
fi

setup_file()    { nes_offline_setup_file; }
teardown_file() { nes_offline_teardown_file; }

setup() {
  nes_offline_setup
  python3 tests/http_path_server.py http_received.log > http_port.txt 2> http_paths.log &
  HTTP_SERVER_PID=$!
  wait_until test -s http_port.txt
  HTTP_SERVER="http://127.0.0.1:$(head -1 http_port.txt)"
}

teardown() { kill "$HTTP_SERVER_PID" 2>/dev/null || true; }

# Runs tests/sql/$1 with HTTP_SERVER replaced by the server's url, until its queries terminated.
# Further arguments are passed on to the REPL; configuration options (--optimizer.*, --worker.*) go after its `--`,
# next to WORKER_ARGS. A query that never terminates fails the test after two minutes instead of blocking the suite.
run_async_sql() {
  local repl_args=() config_args=("${WORKER_ARGS[@]:1}")
  local arg
  for arg in "${@:2}"; do
    case "$arg" in
      --optimizer.* | --worker.*) config_args+=("$arg") ;;
      *) repl_args+=("$arg") ;;
    esac
  done
  if [ "${#config_args[@]}" -gt 0 ]; then
    config_args=(-- "${config_args[@]}")
  fi
  sed "s|HTTP_SERVER|$HTTP_SERVER|g" "tests/sql/$1" > "$1"
  run timeout -k 5 120 $NES_REPL -f JSON --on-exit WAIT_FOR_QUERY_TERMINATION "${repl_args[@]}" "${config_args[@]}" <"$1"
}

# The rows of a CSV sink without its header, sorted, since a query does not fix the output order.
sink_rows() { tail -n +2 "$1" | sort; }

@test "HTTP_CALL: pass-through fields, computed arguments, nested calls, generated urls, typed timeouts, and mixed async functions" {
  run_async_sql http_call.sql
  [ "$status" -eq 0 ]

  [ "$(sink_rows pass_through.csv)" = "$(printf '1,/echo:Hello\n2,/echo:NebulaStream\n3,/echo:äöü')" ]
  [ "$(sink_rows computed.csv)" = "$(printf '1,/echo:Hello!?\n2,/echo:NebulaStream!?\n3,/echo:äöü!?')" ]
  [ "$(sink_rows nested.csv)" = "$(printf '1,/nested-b:/nested-a:Hello-\n2,/nested-b:/nested-a:NebulaStream-\n3,/nested-b:/nested-a:äöü-')" ]
  [ "$(sink_rows mixed.csv)" = "$(printf '1,Hello/echo:Hello\n2,NebulaStream/echo:NebulaStream\n3,äöü/echo:äöü')" ]

  # One row per generated id, answered by the url that its id selected.
  [ "$(sink_rows responses.csv | wc -l)" -eq 30 ]
  sink_rows responses.csv | awk -F, '{ split("a,b,c", path, ","); if ($2 != "/" path[$1 % 3 + 1] ":ping") { print "unexpected row: " $0; exit 1 } }'
  [ "$(grep -c '^/a$' http_paths.log)" -eq 10 ]
  [ "$(grep -c '^/b$' http_paths.log)" -eq 10 ]
  [ "$(grep -c '^/c$' http_paths.log)" -eq 10 ]

  [ "$(sink_rows typed_http.csv)" = "$(printf '1,/echo:hello\n2,/echo:world')" ]
}

@test "ASYNC_DELAY: the rows of a buffer wait concurrently" {
  local start=$SECONDS
  run_async_sql delay.sql
  [ "$status" -eq 0 ]

  [ "$(sink_rows delayed.csv)" = "$(printf '1,Hello\n2,NebulaStream\n3,äöü')" ]
  # Three rows of one second each; waiting one after the other would take at least three.
  [ $((SECONDS - start)) -lt 3 ]
}

@test "HTTP_CALL occurrences: duplicates, nested branches, predicates, discarded results, alias copies, and chaining" {
  run_async_sql occurrences.sql
  [ "$status" -eq 0 ]

  [ "$(sink_rows duplicates.csv)" = "$(printf '1,/occ-duplicate:Hello,/occ-duplicate:Hello\n2,/occ-duplicate:NebulaStream,/occ-duplicate:NebulaStream\n3,/occ-duplicate:äöü,/occ-duplicate:äöü')" ]
  [ "$(grep -c '^/occ-duplicate$' http_received.log)" -eq 6 ]
  [ "$(sink_rows branches.csv)" = "$(printf '1,/occ-outer:/occ-inner:Hello,/occ-outer:/occ-inner:Hello\n2,/occ-outer:/occ-inner:NebulaStream,/occ-outer:/occ-inner:NebulaStream\n3,/occ-outer:/occ-inner:äöü,/occ-outer:/occ-inner:äöü')" ]
  [ "$(grep -c '^/occ-inner$' http_received.log)" -eq 6 ]
  [ "$(grep -c '^/occ-outer$' http_received.log)" -eq 6 ]
  [ "$(sink_rows predicate.csv)" = '1,/occ-predicate:Hello' ]
  [ "$(grep -c '^/occ-predicate$' http_received.log)" -eq 4 ]
  [ "$(sink_rows unused.csv)" = "$(printf '1\n2\n3')" ]
  [ "$(grep -c '^/occ-unused$' http_received.log)" -eq 3 ]
  [ "$(sink_rows copies.csv)" = "$(printf '1,/occ-copy:Hello,/occ-copy:Hello\n2,/occ-copy:NebulaStream,/occ-copy:NebulaStream\n3,/occ-copy:äöü,/occ-copy:äöü')" ]
  [ "$(grep -c '^/occ-copy$' http_received.log)" -eq 3 ]
  [ "$(sink_rows barrier.csv)" = '1' ]
  [ "$(grep -c '^/occ-barrier$' http_received.log)" -eq 3 ]
  [ "$(sink_rows physical_alias.csv)" = "$(printf '11,1,/occ-physical-alias:Hello\n12,2,/occ-physical-alias:NebulaStream\n13,3,/occ-physical-alias:äöü')" ]
  [ "$(grep -c '^/occ-physical-alias$' http_received.log)" -eq 3 ]
  [ "$(sink_rows field_collision.csv)" = "$(printf '1,Hello,/occ-field-collision:Hello\n2,NebulaStream,/occ-field-collision:NebulaStream\n3,äöü,/occ-field-collision:äöü')" ]
  [ "$(grep -c '^/occ-field-collision$' http_received.log)" -eq 3 ]
  [ "$(sink_rows on_result.csv)" = '2,/occ-result:NebulaStream' ]
  [ "$(grep -c '^/occ-result$' http_received.log)" -eq 3 ]
  [ "$(sink_rows reused.csv)" = '1,/occ-both:/occ-both:Hello' ]
  [ "$(grep -c '^/occ-both$' http_received.log)" -eq 8 ]
}

@test "HTTP_CALL occurrences: IN, BETWEEN and IS NAN preserve shared invocation identity" {
  run_async_sql desugared_occurrences.sql
  [ "$status" -eq 0 ]
  [ "$(sink_rows in_direct.csv)" = "$(printf '1\n2')" ]
  [ "$(sink_rows in_nested.csv)" = "$(printf '1\n2')" ]
  # Two comparisons introduced by IN must not produce two POSTs per input row.
  [ "$(grep -c '^/in-direct$' http_received.log)" -eq 3 ]
  # The same rule applies when the copied lhs wraps the async call in a pure function.
  [ "$(grep -c '^/in-nested$' http_received.log)" -eq 3 ]
  [ "$(sink_rows between.csv)" = "$(printf '1\n2\n3')" ]
  [ "$(grep -c '^/between$' http_received.log)" -eq 3 ]
  # Integer IS NAN must not fold away the HTTP effect or execute the shared operand twice.
  [ -z "$(sink_rows isnan_integer.csv)" ]
  [ "$(grep -c '^/isnan-integer$' http_received.log)" -eq 3 ]
}

@test "Async normalization: SELECT star preserves declaration and subquery order without helper fields" {
  run_async_sql star_order.sql
  [ "$status" -eq 0 ]

  # The declared source order is ID, DATA, not lexical DATA, ID; RESPONSE is appended last.
  [ "$(sink_rows star_appended.csv)" = "$(printf '1,Hello,/star-append:Hello\n2,NebulaStream,/star-append:NebulaStream\n3,äöü,/star-append:äöü')" ]
  # Lifting WHERE must restore exactly the two original fields in their original order.
  [ "$(sink_rows star_filtered.csv)" = '1,Hello' ]
  # A projection's explicit order and aliases take precedence over the source's order.
  [ "$(sink_rows star_reordered.csv)" = "$(printf 'Hello,1,/star-reordered:Hello\nNebulaStream,2,/star-reordered:NebulaStream\näöü,3,/star-reordered:äöü' | sort)" ]
  [ "$(sink_rows star_reordered_filtered.csv)" = 'Hello,1' ]
  [ "$(grep -c '^/star-append$' http_received.log)" -eq 3 ]
  [ "$(grep -c '^/star-where$' http_received.log)" -eq 3 ]
  [ "$(grep -c '^/star-reordered$' http_received.log)" -eq 3 ]
  [ "$(grep -c '^/star-reordered-where$' http_received.log)" -eq 3 ]
}

@test "ASYNC_DELAY: dropping a query cancels a call that is still waiting" {
  local query="5a1c0de0-0000-4000-8000-000000000001"
  local start=$SECONDS
  run bash -c "{ cat tests/sql/long_delay.sql; sleep 2;
                 echo \"SHOW QUERIES WHERE id = '$query';\";
                 echo \"DROP QUERY WHERE id = '$query';\"; sleep 2;
                 echo \"SHOW QUERIES WHERE id = '$query';\"; } | timeout -k 5 60 $NES_REPL -f JSON ${WORKER_ARGS[*]}"
  [ "$status" -eq 0 ]

  # Before the drop the producer half has finished and the consumer half is waiting in the call.
  echo "${lines[4]}" | jq -e '.[] | select(.local_query_id == null) | .query_status == "PartiallyStopped"'
  # After the drop every part has stopped, long before the ten minute delay ran out.
  echo "${lines[6]}" | jq -e 'all(.[]; .query_status == "Stopped")'
  [ $((SECONDS - start)) -lt 30 ]
  [ "$(sink_rows delayed.csv | wc -l)" -eq 0 ]
}

@test "HTTP_CALL stress: 20 concurrent queries with 50 requests per second each" {
  local start=$SECONDS
  run_async_sql stress.sql
  [ "$status" -eq 0 ]

  for query in $(seq 0 19); do
    # Every generated id was answered exactly once, by the path its query called.
    [ "$(sink_rows "stress_$query.csv" | cut -d, -f1 | sort -n | uniq | wc -l)" -eq 500 ]
    [ "$(sink_rows "stress_$query.csv" | wc -l)" -eq 500 ]
    [ "$(sink_rows "stress_$query.csv" | cut -d, -f2 | sort -u)" = "/q$query:ping" ]
    [ "$(grep -c "^/q$query\$" http_paths.log)" -eq 500 ]
  done
  # The sources emit for ten seconds and the same queries without calls take about twelve; calls that
  # cannot keep up with 1000 requests per second queue behind the sources and push this well past that.
  [ $((SECONDS - start)) -lt 20 ]
}

@test "HTTP_CALL backpressure: a slow service holds the source back instead of losing or piling up rows" {
  # --debug logs when the Handoff sink applies and releases backpressure.
  run_async_sql backpressure.sql --debug
  [ "$status" -eq 0 ]

  [ "$(sink_rows responses.csv | cut -d, -f1 | sort -n | uniq | wc -l)" -eq 2000 ]
  [ "$(sink_rows responses.csv | cut -d, -f2 | sort -u)" = "/slow?delay_ms=50:ping" ]
  [ "$(wc -l < http_paths.log)" -eq 2000 ]

  # The calls cannot keep up with the source, so the sink applied backpressure, and released it every time.
  local acquired released
  acquired=$(grep -c "Backpressure acquired" nes-repl.log)
  released=$(grep -c "Backpressure released" nes-repl.log)
  [ "$acquired" -gt 0 ]
  [ "$acquired" -eq "$released" ]
}

@test "HTTP_CALL: a service failing while the producer is held back fails the query and stops every part of it" {
  local start=$SECONDS
  run_async_sql failing_service.sql
  [ "$status" -eq 0 ]

  grep -q "Query Failed: .*HTTP_CALL to http://127.0.0.1:[0-9]*/slow?delay_ms=50&fail_after=300 got status 500" nes-repl.log
  # The calls stop with the failure: at most the ones already in flight reach the service after it.
  [ "$(wc -l < http_paths.log)" -lt 400 ]
  # The source would emit for ten seconds; the query ends with the failure, not when the source is done.
  [ $((SECONDS - start)) -lt 10 ]
}

@test "HTTP_CALL: dropping a query while the producer is held back stops every part of it" {
  local query="5a1c0de0-0000-4000-8000-000000000002"
  sed "s|HTTP_SERVER|$HTTP_SERVER|g" tests/sql/backpressure_drop.sql > backpressure_drop.sql
  local start=$SECONDS
  run bash -c "{ cat backpressure_drop.sql; sleep 3;
                 echo \"DROP QUERY WHERE id = '$query';\"; sleep 2;
                 echo \"SHOW QUERIES WHERE id = '$query';\"; } | timeout -k 5 60 $NES_REPL -f JSON --debug ${WORKER_ARGS[*]}"
  [ "$status" -eq 0 ]

  # The producer was held back when the drop arrived.
  grep -q "Backpressure acquired" nes-repl.log
  echo "${lines[-1]}" | jq -e 'all(.[]; .query_status == "Stopped")'
  [ $((SECONDS - start)) -lt 30 ]
}

@test "HTTP_CALL: a failing query with sibling async stages leaves another query on the shared event loop alone" {
  run_async_sql isolation.sql
  [ "$status" -eq 0 ]

  grep -q "Query Failed: .*HTTP_CALL to http://127.0.0.1:1/echo failed" nes-repl.log
  [ "$(sink_rows failed.csv | wc -l)" -eq 0 ]
  [ "$(sink_rows healthy.csv)" = "$(printf '1,/slow?delay_ms=1000:Hello\n2,/slow?delay_ms=1000:NebulaStream\n3,/slow?delay_ms=1000:äöü')" ]
}

@test "HTTP_CALL retries: omitted retries default to zero while explicit per-row counts recover" {
  run_async_sql flaky_with_retries.sql
  [ "$status" -eq 0 ]

  grep -q "Query Failed: .*HTTP_CALL to http://127.0.0.1:[0-9]*/flaky-default?fail_first=2 got status 500" nes-repl.log
  [ "$(sink_rows default_responses.csv | wc -l)" -eq 0 ]
  [ "$(grep -c '^/flaky-default?fail_first=2$' http_received.log)" -eq 1 ]

  [ "$(sink_rows retry_responses.csv)" = "$(printf '1,/flaky-retry?fail_first=2:Hello\n2,/flaky-retry?fail_first=2:NebulaStream\n3,/flaky-retry?fail_first=2:äöü')" ]
  [ "$(grep -c '^/flaky-retry?fail_first=2$' http_received.log)" -eq 5 ]
}

@test "HTTP_CALL keep-alive retries: dropped responses and timeouts obey explicit retry limits" {
  run_async_sql keepalive_retries.sql --optimizer.async.max_concurrency=1
  [ "$status" -eq 0 ]

  grep -q "Query Failed: .*HTTP_CALL to http://127.0.0.1:[0-9]*/drop-default?drop_on=2 failed" nes-repl.log
  [ "$(sink_rows drop_default.csv | wc -l)" -eq 0 ]
  [ "$(grep -c '^/drop-default?drop_on=2$' http_received.log)" -eq 2 ]

  [ "$(sink_rows drop_retry.csv)" = "$(printf '1,/drop-retry?drop_on=2:Hello\n2,/drop-retry?drop_on=2:NebulaStream\n3,/drop-retry?drop_on=2:äöü')" ]
  [ "$(grep -c '^/drop-retry?drop_on=2$' http_received.log)" -eq 4 ]

  grep -q "Query Failed: .*HTTP_CALL to http://127.0.0.1:[0-9]*/slow-keepalive?slow_after=1&delay_ms=3000 timed out" nes-repl.log
  [ "$(sink_rows slow_keepalive.csv | wc -l)" -eq 0 ]
  [ "$(grep -c '^/slow-keepalive?slow_after=1&delay_ms=3000$' http_received.log)" -eq 2 ]
}

@test "ASYNC_DELAY: async.max_concurrency bounds the calls in flight" {
  local start=$SECONDS
  run_async_sql delay.sql --optimizer.async.max_concurrency=1
  [ "$status" -eq 0 ]

  [ "$(sink_rows delayed.csv)" = "$(printf '1,Hello\n2,NebulaStream\n3,äöü')" ]
  # Three rows of one second each, one after the other.
  [ $((SECONDS - start)) -ge 3 ]
}

@test "ASYNC_DELAY: rows of different buffers wait concurrently" {
  local start=$SECONDS
  run_async_sql overlap.sql
  [ "$status" -eq 0 ]

  [ "$(sink_rows delayed.csv | wc -l)" -eq 20 ]
  [ "$(sink_rows delayed.csv | cut -d, -f2 | sort -u)" = "waited" ]
  # One row per buffer: waiting buffer after buffer would take 40 seconds, with 16 rows in flight it takes about four.
  [ $((SECONDS - start)) -lt 15 ]
}

@test "ASYNC DAG: nested calls complete with a single admitted row" {
  run_async_sql typed_values.sql --optimizer.async.max_concurrency=1
  [ "$status" -eq 0 ]
  [ "$(sink_rows typed.csv)" = "$(printf '1,7,true,12,10,11,10\n2,-4,false,-3,20,21,20\n3,0,true,NULL,0,1,0')" ]
}

@test "ASYNC_DELAY: returns CHAR, floating-point, nullable byte values, and typed constant identities" {
  run_async_sql typed_nullable.sql
  [ "$status" -eq 0 ]
  [ "$(sink_rows typed_nullable.csv)" = "$(printf '1,a,1.25,hello,false\n2,z,-2.5,NULL,true')" ]
  [ "$(sink_rows typed_identity.csv)" = "1,1,1,DATA" ]
}

@test "ASYNC_DELAY: multi-origin UNION before async stage flushes downstream tumbling windows at EoS" {
  printf '1,1000\n12,1001\n32,1002\n1,2001\n' > left.csv
  printf '65,1000\n21,1001\n3,1002\n2,2001\n' > right.csv
  run_async_sql union_window.sql
  [ "$status" -eq 0 ]
  [ "$(sink_rows windowed.csv)" = "$(printf '2\n65')" ]
}
