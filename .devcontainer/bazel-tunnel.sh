#!/usr/bin/env bash

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Manage the Buildbarn SSH port-forward tunnel inside the devcontainer:
#   ssh -N -J larose-ldap@sr630-wn-a-01.dima.tu-berlin.de \
#       -L 8980:127.0.0.1:8980 -L 8081:127.0.0.1:8081 -L 8082:127.0.0.1:8082 \
#       bbtunnel@sr630-wn-a-31.dima.tu-berlin.de
#
# When running on cloud-40, the host-side provider tunnel daemon binds these
# ports directly inside the container's network namespace without exposing the
# private key inside the container; `ensure` and `status` detect that listener
# automatically. For local devcontainers, `ensure` / `start` opens the tunnel
# from inside the container using an available SSH key or forwarded agent.
set -euo pipefail

JUMP_USER="${NES_BBTUNNEL_JUMP_USER:-larose-ldap}"
JUMP_HOST="${NES_BBTUNNEL_JUMP_HOST:-sr630-wn-a-01.dima.tu-berlin.de}"
TARGET_USER="${NES_BBTUNNEL_TARGET_USER:-bbtunnel}"
TARGET_HOST="${NES_BBTUNNEL_TARGET_HOST:-sr630-wn-a-31.dima.tu-berlin.de}"
KNOWN_HOSTS="${NES_BBTUNNEL_KNOWN_HOSTS:-/etc/ssh/nes_buildbarn_known_hosts}"
PID_FILE="/tmp/nes-bazel-tunnel.pid"
LOG_FILE="/tmp/nes-bazel-tunnel.log"
CFG_FILE="/tmp/nes-bazel-tunnel.ssh_config"

port_listening() {
    local port=$1
    ss -ltn 2>/dev/null | awk '{print $4}' | grep -Eq "(^|:|\\])${port}\$"
}

all_ports_listening() {
    port_listening 8980 && port_listening 8081 && port_listening 8082
}

find_key() {
    local candidate
    for candidate in \
        "${NES_BBTUNNEL_KEY:-}" \
        "/run/cloud40-bbtunnel/id_ed25519" \
        "$HOME/.ssh/bbtunnel_ed25519" \
        "$HOME/.ssh/id_ed25519"
    do
        if [[ -n "$candidate" && -r "$candidate" ]]; then
            printf '%s\n' "$candidate"
            return 0
        fi
    done
    return 1
}

has_agent_identities() {
    [[ -n "${SSH_AUTH_SOCK:-}" && -S "${SSH_AUTH_SOCK}" ]] && ssh-add -l >/dev/null 2>&1
}

write_ssh_config() {
    local key_path=${1:-}
    local kh_opts=""
    if [[ -r "$KNOWN_HOSTS" ]]; then
        kh_opts="  StrictHostKeyChecking yes"$'\n'"  UserKnownHostsFile $KNOWN_HOSTS"
    else
        kh_opts="  StrictHostKeyChecking accept-new"
    fi
    local id_opts=""
    if [[ -n "$key_path" ]]; then
        id_opts="  IdentityFile $key_path"$'\n'"  IdentitiesOnly yes"
    fi

    umask 077
    cat > "$CFG_FILE" <<EOF
Host bbtunnel-jump
  HostName ${JUMP_HOST}
  User ${JUMP_USER}
  BatchMode yes
  ConnectTimeout 10
  ServerAliveInterval 30
  ServerAliveCountMax 3
${kh_opts}
${id_opts}

Host bbtunnel-target
  HostName ${TARGET_HOST}
  User ${TARGET_USER}
  ProxyJump bbtunnel-jump
  BatchMode yes
  ConnectTimeout 10
  ExitOnForwardFailure yes
  ServerAliveInterval 30
  ServerAliveCountMax 3
${kh_opts}
${id_opts}
EOF
}

cmd_status() {
    local p state=0
    for p in 8980 8081 8082; do
        if port_listening "$p"; then
            echo "127.0.0.1:${p} -> LISTENING"
        else
            echo "127.0.0.1:${p} -> DOWN"
            state=1
        fi
    done
    if [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
        echo "Managed container tunnel PID: $(cat "$PID_FILE")"
    elif [[ $state -eq 0 ]]; then
        echo "Tunnel provided externally in container network namespace (e.g. cloud-40 provider service)"
    fi
    return "$state"
}

cmd_stop() {
    if [[ -f "$PID_FILE" ]]; then
        local pid
        pid="$(cat "$PID_FILE")"
        if kill -0 "$pid" 2>/dev/null; then
            kill "$pid" 2>/dev/null || true
            echo "Stopped container Buildbarn SSH tunnel (PID $pid)"
        fi
        rm -f "$PID_FILE"
    fi
}

cmd_start() {
    local nonblocking=${1:-0}
    if port_listening 8980; then
        echo "Buildbarn tunnel already listening on 127.0.0.1:8980"
        return 0
    fi

    local key_path=""
    if key_path="$(find_key)"; then
        :
    elif ! has_agent_identities; then
        local msg="Buildbarn tunnel not started: no SSH key or forwarded ssh-agent available yet."
        if [[ "$nonblocking" -eq 1 ]]; then
            echo "$msg" | tee -a "$LOG_FILE" >&2
            return 0
        fi
        echo "$msg" >&2
        return 1
    fi

    write_ssh_config "$key_path"
    cmd_stop >/dev/null 2>&1 || true

    ssh -F "$CFG_FILE" -N \
        -L 127.0.0.1:8980:127.0.0.1:8980 \
        -L 127.0.0.1:8081:127.0.0.1:8081 \
        -L 127.0.0.1:8082:127.0.0.1:8082 \
        bbtunnel-target >>"$LOG_FILE" 2>&1 &
    local pid=$!
    echo "$pid" > "$PID_FILE"

    local i
    for ((i = 0; i < 25; i++)); do
        if port_listening 8980; then
            echo "Buildbarn SSH tunnel active on 127.0.0.1:{8980,8081,8082} (PID $pid)"
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            break
        fi
        sleep 0.2
    done

    rm -f "$PID_FILE"
    if [[ "$nonblocking" -eq 1 ]]; then
        echo "Buildbarn SSH tunnel could not connect yet (see $LOG_FILE); continuing startup." >&2
        return 0
    fi
    echo "Buildbarn SSH tunnel failed to start (log: $LOG_FILE):" >&2
    tail -n 20 "$LOG_FILE" >&2 || true
    return 1
}

cmd_foreground() {
    local key_path=""
    key_path="$(find_key || true)"
    write_ssh_config "$key_path"
    exec ssh -F "$CFG_FILE" -N \
        -L 127.0.0.1:8980:127.0.0.1:8980 \
        -L 127.0.0.1:8081:127.0.0.1:8081 \
        -L 127.0.0.1:8082:127.0.0.1:8082 \
        bbtunnel-target
}

case "${1:-status}" in
    status) cmd_status ;;
    ensure) cmd_start 1 ;;
    start) cmd_start 0 ;;
    stop) cmd_stop ;;
    restart) cmd_stop; cmd_start 0 ;;
    foreground) cmd_foreground ;;
    *)
        echo "Usage: $(basename "$0") {status|ensure|start|stop|restart|foreground}" >&2
        exit 1
        ;;
esac
