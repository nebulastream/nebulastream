#!/usr/bin/env bash

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

repl=$1
mode=$2
cd "$3"

export XDG_STATE_HOME="$PWD/.xdg-state"
readonly buffer_size=512
readonly timeout_seconds=60
mkfifo events.csv
printf '1,10\n' >lookup.csv
exec {stream_fd}<>events.csv

cleanup() {
  local rc=$?
  if [[ -n $stream_fd ]]; then exec {stream_fd}>&-; fi
  if [[ -n ${repl_pid:-} ]]; then
    kill "$repl_pid" 2>/dev/null || true
    wait "$repl_pid" 2>/dev/null || true
  fi
  if ((rc != 0)); then
    printf '%s refresh query failed\n' "$mode" >&2
    tail -60 repl.log >&2 || true
  fi
}
trap cleanup EXIT

(
  exec {stream_fd}>&-
  exec timeout --kill-after=2 "$timeout_seconds" "$repl" -f JSON --on-exit WAIT_FOR_QUERY_TERMINATION -- \
    "--worker.default_query_execution.operator_buffer_size=$buffer_size" "--worker.default_query_execution.execution_mode=$mode"
) >repl.log 2>&1 3>&- <<SQL &
CREATE LOGICAL SOURCE events(event_key UINT32 NOT NULL, event_id UINT32 NOT NULL);
CREATE PHYSICAL SOURCE FOR events TYPE File SET('$PWD/events.csv' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
CREATE LOGICAL SOURCE lookup(lookup_key UINT32 NOT NULL, lookup_value UINT32 NOT NULL);
CREATE PHYSICAL SOURCE FOR lookup TYPE File SET(
    '$PWD/lookup.csv' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE",
    'BOUNDED' AS "SOURCE".BOUNDEDNESS, TRUE AS "SOURCE".REFRESHABLE);
CREATE SINK joined(event_id UINT32 NOT NULL, lookup_value UINT32 NOT NULL) TYPE File SET(
    '$PWD/joined.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
SELECT event_id, lookup_value FROM (SELECT * FROM events)
JOIN TABLE (SELECT * FROM lookup) ON event_key = lookup_key INTO joined;
SQL
repl_pid=$!

send_buffer() {
  local row i
  row=$(printf '1,%013d' "$1")
  local padding=0,0000000000000
  for ((i = ${#row} + 1; i < buffer_size; i += ${#padding} + 1)); do
    row+=$'\n'$padding
  done
  [[ ${#row} -eq $((buffer_size - 1)) ]]
  printf '%s\n' "$row" >&"$stream_fd"
}

await_row() {
  local row
  while ! row=$(grep -m1 "^${1%%,*}," joined.csv 2>/dev/null); do
    if ((SECONDS >= timeout_seconds)) || ! kill -0 "$repl_pid" 2>/dev/null; then
      printf 'Missing joined row: %s\n' "$1" >&2
      return 1
    fi
    sleep 0.05
  done
  if [[ $row != "$1" ]]; then
    printf 'Expected joined row %s, got %s\n' "$1" "$row" >&2
    return 1
  fi
}

send_buffer 1
await_row 1,10
printf '1,20\n' >lookup.next
mv -- lookup.next lookup.csv
send_buffer 2
await_row 2,20
kill -0 "$repl_pid"
exec {stream_fd}>&-
stream_fd=
wait "$repl_pid"
repl_pid=
diff -u <(printf '1,10\n2,20\n') <(tail -n +2 joined.csv)
printf '%s: old revision 1,10; new revision 2,20; query exited after stream EOF\n' "$mode"
