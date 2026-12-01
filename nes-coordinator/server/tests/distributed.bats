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

setup_file()    { nes_distributed_setup_file "$NES_COORDINATOR"; }
teardown_file() { nes_distributed_teardown_file; }
setup()         { nes_distributed_setup; }
teardown()      { nes_distributed_teardown; }

worker_service() {
  # The worker runs as an unprivileged user and writes its log into its working directory.
  # Docker would create a missing directory owned by root.
  mkdir -p "$1"
  chmod 0777 "$1"
  cat <<EOF
  $1:
    image: $WORKER_IMAGE
    pull_policy: never
    working_dir: /workdir/$1
    healthcheck:
      test: ["CMD", "/bin/grpc_health_probe", "-addr=$1:8080", "-connect-timeout", "5s"]
      interval: 2s
      timeout: 10s
      retries: 5
      start_period: 5s
    command: ["--", "--grpc=$1:8080", "--data_address=$1:9090", "--worker.default_query_execution.execution_mode=INTERPRETER"]
    volumes:
      - "$TEST_DIR:/workdir"
EOF
}

# curl runs inside the coordinator's container.
# In CI bats runs in a container itself and uses the host's Docker daemon, so it cannot reach the ports of the test's containers.
docker_coordinator_sql() {
  docker compose exec -T coordinator curl -sS --max-time 30 --fail-with-body --data-binary "$1" http://localhost:7373/sql
}

query_completed() {
  [ "$(docker_coordinator_sql 'SHOW QUERIES' | jq -r '.Queries[0].query.state')" = "Completed" ]
}

# The services of the test and what connects them:
#
#   bats ── docker compose exec curl ──▶ coordinator ──┬── gRPC ──▶ source-node   reads input.csv
#                                                      │                │ data
#                                                      │                ▼
#                                                      └── gRPC ──▶ sink-node     writes output.csv
@test "a query runs across two remote workers" {
  {
    cat <<EOF
services:
  coordinator:
    image: $COORDINATOR_IMAGE
    pull_policy: never
    healthcheck:
      test: ["CMD", "curl", "-sf", "http://localhost:7373/health"]
      interval: 2s
      timeout: 10s
      retries: 5
      start_period: 5s
    command: ["nes-coordinator", "--listen", "0.0.0.0:7373", "--worker-mode", "remote"]
EOF
    worker_service source-node
    worker_service sink-node
    cat <<EOF
networks:
  default:
    labels:
      nes-test: $NES_BATS_TEST_LABEL
EOF
  } >docker-compose.yaml
  nes_distributed_start
  printf '1\n2\n3\n' >input.csv

  docker_coordinator_sql "CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA)"
  docker_coordinator_sql "CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 'sink-node:8080' AS \"DOWNSTREAM\")"
  docker_coordinator_sql 'CREATE LOGICAL SOURCE demo(value UINT64)'
  docker_coordinator_sql "CREATE PHYSICAL SOURCE FOR demo TYPE File SET('/workdir/input.csv' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER.\"TYPE\", 'source-node:8080' AS \"SOURCE\".\"HOST\")"
  docker_coordinator_sql "CREATE SINK result(value UINT64) TYPE File SET('/workdir/output.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER.\"TYPE\", 'sink-node:8080' AS \"SINK\".\"HOST\")"
  run docker_coordinator_sql 'SELECT value FROM demo INTO result'
  assert_success
  assert_json_equal '["sink-node:8080","source-node:8080"]' "$(echo "$output" | jq '[.CreatedQuery.fragments[].host_addr] | unique')"

  wait_until query_completed
  [ "$(tail -n +2 output.csv | tr '\n' ' ')" = "1 2 3 " ]
}
