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
  export XDG_STATE_HOME="$PWD/.xdg-state"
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

@test "HTTP_CALL: computed arguments, nested calls, generated urls, typed timeouts, mixed async, and occurrence counts" {
  run_async_sql http_call.sql
  [ "$status" -eq 0 ]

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

  [ "$(sink_rows occurrences.csv)" = "$(printf '1,/occ-dup:Hello,/occ-dup:Hello,/occ-shared:Hello,/occ-shared:Hello\n2,/occ-dup:NebulaStream,/occ-dup:NebulaStream,/occ-shared:NebulaStream,/occ-shared:NebulaStream\n3,/occ-dup:äöü,/occ-dup:äöü,/occ-shared:äöü,/occ-shared:äöü')" ]
  [ "$(grep -c '^/occ-dup$' http_received.log)" -eq 6 ]
  [ "$(grep -c '^/occ-shared$' http_received.log)" -eq 3 ]
  [ "$(sink_rows barrier.csv)" = '11,1' ]
  [ "$(grep -c '^/occ-barrier$' http_received.log)" -eq 3 ]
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
  # Held back by 50ms calls, the source would otherwise run until MAX_RUNTIME_MS (60s); allow headroom for Debug stacktrace symbolization.
  [ $((SECONDS - start)) -lt 40 ]
}

@test "HTTP_CALL: dropping a query while the producer is held back cancels waiting calls and stops every fragment" {
  sed "s|HTTP_SERVER|$HTTP_SERVER|g" tests/sql/backpressure_drop.sql > backpressure_drop.sql
  local start=$SECONDS
  run bash -c "{ cat backpressure_drop.sql; sleep 3;
                 echo \"SHOW PHYSICAL SOURCES;\";
                 echo \"SHOW SINKS;\";
                 echo \"SHOW QUERIES WHERE id = 1;\";
                 echo \"DROP QUERY WHERE id = 1;\"; sleep 2;
                 echo \"SHOW QUERIES WHERE id = 1;\"; } | timeout -k 5 60 $NES_REPL -f JSON --debug --on-exit WAIT_FOR_QUERY_TERMINATION ${WORKER_ARGS[*]}"
  [ "$status" -eq 0 ]

  # Decomposition created both fragments (linked by internal HANDOFF/ASYNC connectors), the producer was held back,
  # and the 60s calls were still waiting in flight at the server when DROP QUERY cancelled them and stopped both fragments.
  grep -q "Backpressure acquired" nes-repl.log
  [ -s http_received.log ]
  [ ! -s http_paths.log ]
  local results
  results=$(printf '%s' "$output" | jq -s '.')
  echo "$results" | jq -e '.[3].rows[0].id == 1'
  echo "$results" | jq -e '([.[4].rows[].source_type] | sort) == ["ASYNC", "GENERATOR"]'
  echo "$results" | jq -e '([.[5].rows[].sink_type] | sort) == ["FILE", "HANDOFF"]'
  echo "$results" | jq -e '.[6].rows[0].state == "Running"'
  echo "$results" | jq -e '.[-1].rows == []'
  [ $((SECONDS - start)) -lt 30 ]
  [ "$(sink_rows responses.csv | wc -l)" -eq 0 ]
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

@test "HTTP_CALL keep-alive retries: single-slot serialization, nested DAGs, dropped responses, and timeouts" {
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

@test "ASYNC_DELAY: rows of different buffers wait concurrently" {
  local start=$SECONDS
  run_async_sql overlap.sql
  [ "$status" -eq 0 ]

  [ "$(sink_rows delayed.csv | wc -l)" -eq 20 ]
  [ "$(sink_rows delayed.csv | cut -d, -f2 | sort -u)" = "waited" ]
  # One row per buffer: waiting buffer after buffer would take 40 seconds, with 16 rows in flight it takes about four.
  [ $((SECONDS - start)) -lt 15 ]
}
