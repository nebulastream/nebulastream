# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Wait for a registered worker to become Active in the persistent catalog.
# Usage: nes_wait_for_worker <host:port> <timeout-seconds> <repl-command> [args...]
# Examples (run in the catalog's working directory, with the same XDG_STATE_HOME):
#   nes_wait_for_worker worker-1:8080 30 "$NES_REPL"
#   nes_wait_for_worker worker-1:8080 30 docker compose exec -T nes-cli nes-repl
# Requires bash, jq and GNU timeout. The command must keep stdin open and forward
# it to nes-repl. Keep one REPL alive so its controller can observe recovery;
# restarting the REPL for every SHOW can repeatedly read the stale catalog.
nes_wait_for_worker() (
  if [ "$#" -lt 3 ] || [[ ! "$2" =~ ^[1-9][0-9]*$ ]]; then
    echo "usage: nes_wait_for_worker <host:port> <timeout-seconds> <repl-command> [args...]" >&2
    return 1
  fi
  local worker="$1" timeout_seconds="$2"
  shift 2
  local tmp repl_pid repl_input
  tmp=$(mktemp -d) || return 1
  trap 'exec {repl_input}>&-; if [ -n "$repl_pid" ]; then kill "$repl_pid" 2>/dev/null || true; wait "$repl_pid" 2>/dev/null || true; fi; rm -rf "$tmp"' EXIT
  # A dead REPL should produce diagnostics, not terminate this helper on SIGPIPE.
  trap '' PIPE

  coproc WORKER_REPL {
    exec timeout --kill-after=1 "${timeout_seconds}s" "$@" --persistent -f JSON >"$tmp/stdout" 2>"$tmp/stderr"
  }
  repl_pid=$WORKER_REPL_PID
  local repl_stdin=${WORKER_REPL[1]} repl_stdout=${WORKER_REPL[0]}
  exec {repl_input}>&"$repl_stdin"
  exec {repl_stdin}>&-
  exec {repl_stdout}<&-

  local deadline=$((SECONDS + timeout_seconds))
  local snapshot count received=0
  printf 'SHOW WORKERS;\n' >&"$repl_input" || return 1
  while ((SECONDS < deadline)) && kill -0 "$repl_pid" 2>/dev/null; do
    # Results are pretty-printed JSON. Wait for a complete response before
    # sending another SHOW, including when a response arrives in several writes.
    if snapshot=$(jq -s . "$tmp/stdout" 2>/dev/null); then
      count=$(jq length <<<"$snapshot")
      if ((count > received)); then
        received=$count
        if jq -e --arg host "$worker" \
          'last.Workers // [] | any(.host_addr == $host and .current_state == "Active")' \
          <<<"$snapshot" >/dev/null; then
          exec {repl_input}>&-
          local result=0
          wait "$repl_pid" || result=$?
          repl_pid=""
          if [ "$result" -eq 0 ]; then
            return 0
          fi
          break
        fi
        if ! printf 'SHOW WORKERS;\n' >&"$repl_input"; then
          break
        fi
      fi
    fi
    sleep 0.1
  done

  echo "Worker '$worker' did not become Active within ${timeout_seconds}s (or the REPL failed)." >&2
  echo "REPL stdout:" >&2
  cat "$tmp/stdout" >&2
  echo "REPL stderr:" >&2
  cat "$tmp/stderr" >&2
  return 1
)
