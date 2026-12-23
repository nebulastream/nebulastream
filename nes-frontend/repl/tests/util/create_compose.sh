#!/bin/bash

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -eo pipefail

if [ $# -ne 1 ]; then
  echo "Error: Exactly one argument required"
  echo "Usage: $0 <filename>"
  exit 1
fi

if [ -z "$WORKER_IMAGE" ]; then
  echo "ERROR: WORKER_IMAGE is not set"
  exit 1
fi

if [ -z "$REPL_IMAGE" ]; then
  echo "ERROR: REPL_IMAGE is not set"
  exit 1
fi

if [ -z "$TEST_DIR" ]; then
  echo "ERROR: TEST_DIR is not set"
  exit 1
fi

# Check if the argument is an existing file
if [ ! -f "$1" ]; then
  echo "Error: '$1' is not a valid file or does not exist"
  exit 1
fi

# Check if yq is installed
if ! command -v yq &>/dev/null; then
  echo "Error: yq is required. Install with: sudo snap install yq"
  exit 1
fi

WORKERS_FILE=$1

if [ ! -f "$WORKERS_FILE" ]; then
  echo "$WORKERS_FILE does not exist"
  exit 1
fi

if [ -z "$WORKER_IMAGE" ]; then
  echo "ERROR: WORKER_IMAGE is not set"
  exit 1
fi

if [ -z "$REPL_IMAGE" ]; then
  echo "ERROR: REPL_IMAGE is not set"
  exit 1
fi

# Start building the compose file
cat <<EOF
services:
  postgres:
    image: postgres:17
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: test-password
      POSTGRES_DB: postgres
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres -d postgres"]
      interval: 1s
      timeout: 5s
      retries: 30

  nes-repl:
    image: $REPL_IMAGE
    pull_policy: never
    depends_on:
      postgres:
        condition: service_healthy
    stop_grace_period: 0s
    working_dir: /workdir
    command: ["sleep", "infinity"]
    volumes:
      - type: bind
        source: "$TEST_DIR"
        target: /workdir
EOF

# Read workers and generate services
WORKER_COUNT=$(yq '.workers | length' "$WORKERS_FILE")

for i in $(seq 0 $((WORKER_COUNT - 1))); do
  # Extract worker data
  HOST=$(yq -r ".workers[$i].host" "$WORKERS_FILE")
  HOST_NAME=$(echo $HOST | cut -d':' -f1)
  HOST_PORT=$(echo $HOST | cut -d':' -f2)
  DATA=$(yq -r ".workers[$i].data_address" "$WORKERS_FILE")

  # The worker runs as the unprivileged nes user (uid 10000), so its bind-mounted working dir
  # must exist with write access for it; docker would create it owned by root.
  mkdir -p "$TEST_DIR/$HOST_NAME"
  chmod 0777 "$TEST_DIR/$HOST_NAME"

  # Generate service definition
  cat <<EOF
  $HOST_NAME:
    image: $WORKER_IMAGE
    pull_policy: never
    working_dir: /workdir/$HOST_NAME
    healthcheck:
      test: ["CMD", "/bin/grpc_health_probe", "-addr=$HOST_NAME:$HOST_PORT", "-connect-timeout", "5s" ]
      interval: 2s
      timeout: 10s
      retries: 5
      start_period: 5s
    command: [
      "--",
      "--grpc=$HOST_NAME:$HOST_PORT",
      "--data_address=$DATA",
      "--worker.default_query_execution.execution_mode=INTERPRETER",
    ]
    volumes:
      - type: bind
        source: "$TEST_DIR"
        target: /workdir
EOF

done

cat <<EOF
networks:
  default:
    labels:
      nes-test: ${NES_BATS_TEST_LABEL:-distributed-repl}
EOF
