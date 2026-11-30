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

setup_file()    { nes_distributed_setup_file "$NES_CLI" kafka-sink; }
teardown_file() { nes_distributed_teardown_file; }
setup()         { nes_distributed_setup; }
teardown()      { nes_distributed_teardown; }

docker_kafka_consume() {
  local topic=$1
  shift
  docker compose exec kafka-client /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka-broker:9092 --topic "$topic" --from-beginning > "$1" &
  sleep 1
}

backpressure_is_held() {
  local log=worker-1/singleNodeWorker.log
  (( $(grep -c "Backpressure acquired:" "$log") > $(grep -c "Backpressure released:" "$log") ))
}

@test "example test with small data" {
  setup_distributed tests/good/example.yaml

  docker_kafka_consume "kafka-sink-test" results.csv
  run docker_nes_cli -s tests/good/example.yaml start
  assert_success

  # wait until the query stops
  wait_until_status tests/good/example.yaml "Completed" "$(newest_query_id)"

  wait_until awk 'NF { count++ } END { exit(count != 9) }' results.csv
  # SEQUENCE UINT64 1 10 1 is end-exclusive, so it generates 1..9.
  assert_file_line_count results.csv 9 --ignore-empty-lines
}

@test "test child buffer" {
  setup_distributed tests/good/single-worker-with-4k-buffers.yaml
  docker_kafka_consume "kafka-sink-test" results.csv
  run docker_nes_cli -s tests/good/single-worker-with-4k-buffers.yaml start "$(cat <<'EOF'
    SELECT * FROM
    GENERATOR (
        'CSV' AS "INPUT_FORMATTER"."TYPE",
        'worker-1:8080' AS "SOURCE"."HOST",
        'ALL' AS "GENERATOR_SOURCE"."STOP_GENERATOR_WHEN_SEQUENCE_FINISHES",
        'SEQUENCE UINT64 0 1000 1, RANDOMSTR 4096 4096' AS "GENERATOR_SOURCE"."GENERATOR_SCHEMA",
        SCHEMA(id UINT64 NOT NULL, text VARSIZED NOT NULL) AS "SOURCE"."SCHEMA"
    ) INTO KAFKA(
        'worker-1:8080' AS "SINK"."HOST",
        'kafka-sink-test' AS "KAFKA_SINK"."TOPIC",
        'kafka-broker:9092' AS "KAFKA_SINK"."BROKERS",
        'CSV' AS "OUTPUT_FORMATTER"."TYPE",
        -- provoke backpressure
        4 AS "KAFKA_SINK"."MAX_OUTSTANDING_MESSAGES",
        2 AS "KAFKA_SINK"."BACKPRESSURE_LOWER_THRESHOLD",
        4 AS "KAFKA_SINK"."BACKPRESSURE_UPPER_THRESHOLD"
    )
EOF
)"
  assert_success
  wait_until_status tests/good/single-worker-with-4k-buffers.yaml "Completed" "$(newest_query_id)" --require-healthy "worker-1"

  wait_until assert_file_line_count results.csv 1000 --ignore-empty-lines
}


@test "more data test" {
  setup_distributed tests/good/single-worker-with-4k-buffers.yaml
  docker_kafka_consume "kafka-sink-test" results.csv
  run docker_nes_cli -s tests/good/single-worker-with-4k-buffers.yaml start "$(cat <<'EOF'
    SELECT * FROM
    GENERATOR (
        'CSV' AS "INPUT_FORMATTER"."TYPE",
        'worker-1:8080' AS "SOURCE"."HOST",
        'ALL' AS "GENERATOR_SOURCE"."STOP_GENERATOR_WHEN_SEQUENCE_FINISHES",
        'SEQUENCE UINT64 0 400000 1' AS "GENERATOR_SOURCE"."GENERATOR_SCHEMA",
        2 AS "GENERATOR_SOURCE"."FLUSH_INTERVAL_MS",
        -- slow enough that the query still runs when the broker pauses
        'EMIT_RATE 20000' AS "GENERATOR_SOURCE"."GENERATOR_RATE_CONFIG",
        SCHEMA(id UINT64 NOT NULL) AS "SOURCE"."SCHEMA"
    ) INTO KAFKA(
        'worker-1:8080' AS "SINK"."HOST",
        'kafka-sink-test' AS "KAFKA_SINK"."TOPIC",
        'kafka-broker:9092' AS "KAFKA_SINK"."BROKERS",
        'CSV' AS "OUTPUT_FORMATTER"."TYPE",
        -- provoke backpressure
        4 AS "KAFKA_SINK"."MAX_OUTSTANDING_MESSAGES",
        2 AS "KAFKA_SINK"."BACKPRESSURE_LOWER_THRESHOLD",
        4 AS "KAFKA_SINK"."BACKPRESSURE_UPPER_THRESHOLD",
        -- must outlast the broker pause below
        60000 AS "KAFKA_SINK"."DELIVERY_TIMEOUT_MS"
    )
EOF
)"
  assert_success
  query_id=$(newest_query_id)

  # A paused broker acknowledges nothing, so backpressure cannot be released while it is paused. Requiring it to be
  # held rather than merely logged rules out backpressure that came and went before the pause.
  # `start` returns once the query runs, so the test pauses the broker without a further wait.
  docker compose pause kafka-broker
  wait_until backpressure_is_held
  docker compose unpause kafka-broker

  wait_until_status tests/good/single-worker-with-4k-buffers.yaml "Completed" "$query_id"
  wait_until assert_file_line_count results.csv 400000 --ignore-empty-lines
}

@test "fails query when broker stops during processing" {
  setup_distributed tests/good/single-worker-with-4k-buffers.yaml
  run docker_nes_cli -s tests/good/single-worker-with-4k-buffers.yaml start "$(cat <<'EOF'
    SELECT * FROM GENERATOR(
        'CSV' AS "INPUT_FORMATTER"."TYPE",
        'worker-1:8080' AS "SOURCE"."HOST",
        'ALL' AS "GENERATOR_SOURCE"."STOP_GENERATOR_WHEN_SEQUENCE_FINISHES",
        'SEQUENCE UINT64 0 10000000 1' AS "GENERATOR_SOURCE"."GENERATOR_SCHEMA",
        'EMIT_RATE 10' AS "GENERATOR_SOURCE"."GENERATOR_RATE_CONFIG",
        SCHEMA(id UINT64 NOT NULL) AS "SOURCE"."SCHEMA"
    ) INTO KAFKA(
        'worker-1:8080' AS "SINK"."HOST",
        'kafka-sink-test' AS "KAFKA_SINK"."TOPIC",
        'kafka-broker:9092' AS "KAFKA_SINK"."BROKERS",
        'CSV' AS "OUTPUT_FORMATTER"."TYPE"
    )
EOF
)"
  assert_success
  query_id=$(newest_query_id)
  wait_until_status tests/good/single-worker-with-4k-buffers.yaml "Running" "$query_id" --require-healthy "worker-1"
  sleep 1
  docker compose stop kafka-broker
  wait_until_status tests/good/single-worker-with-4k-buffers.yaml "Failed" "$query_id" --require-healthy "worker-1"
}

@test "fails query when broker is unavailable at startup" {
  setup_distributed tests/good/single-worker-with-4k-buffers.yaml
  docker compose kill kafka-broker
  run docker_nes_cli -s tests/good/single-worker-with-4k-buffers.yaml start "$(cat <<'EOF'
    SELECT * FROM GENERATOR(
        'CSV' AS "INPUT_FORMATTER"."TYPE",
        'worker-1:8080' AS "SOURCE"."HOST",
        'ALL' AS "GENERATOR_SOURCE"."STOP_GENERATOR_WHEN_SEQUENCE_FINISHES",
        'SEQUENCE UINT64 0 10000000 1' AS "GENERATOR_SOURCE"."GENERATOR_SCHEMA",
        'EMIT_RATE 10' AS "GENERATOR_SOURCE"."GENERATOR_RATE_CONFIG",
        SCHEMA(id UINT64 NOT NULL) AS "SOURCE"."SCHEMA"
    ) INTO KAFKA(
        'worker-1:8080' AS "SINK"."HOST",
        'kafka-sink-test' AS "KAFKA_SINK"."TOPIC",
        'kafka-broker:9092' AS "KAFKA_SINK"."BROKERS",
        'CSV' AS "OUTPUT_FORMATTER"."TYPE"
    )
EOF
)"
  # `start` returns once the query runs, so it fails for a query whose sink cannot connect.
  # On a slow build the sink can take longer to give up than `start` waits, and `start` then reports its timeout.
  assert_failure
  assert_output --regexp "ended with state Failed before it reached Running|did not reach Running within"
  wait_until_status tests/good/single-worker-with-4k-buffers.yaml "Failed" "$(newest_query_id)" --require-healthy "worker-1"
}
