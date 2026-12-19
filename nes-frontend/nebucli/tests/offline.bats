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

# This File contains all offline tests for nebucli. Offline tests are tests which do not require a worker and are
# completely local to nebucli

setup_file() {
  # Validate SYSTEST environment variable once for all tests
  if [ -z "$NES_CLI" ]; then
    echo "ERROR: NES_CLI environment variable must be set" >&2
    echo "Usage: NES_CLI=/path/to/nebucli bats nebucli.bats" >&2
    exit 1
  fi

  if [ -z "$NES_CLI_TESTDATA" ]; then
    echo "ERROR: NES_CLI_TESTDATA environment variable must be set" >&2
    echo "Usage: NES_CLI_TESTDATA=/path/to/cli/testdata" >&2
    exit 1
  fi

  if [ ! -f "$NES_CLI" ]; then
    echo "ERROR: NES_CLI file does not exist: $NES_CLI" >&2
    exit 1
  fi

  if [ ! -x "$NES_CLI" ]; then
    echo "ERROR: NES_CLI file is not executable: $NES_CLI" >&2
    exit 1
  fi

  # Print environment info for debugging
  echo "# Using NES_CLI: $NES_CLI" >&3
  echo "# Using NES_CLI_TESTDATA: $NES_CLI_TESTDATA" >&3
}

teardown_file() {
  # Clean up any global resources if needed
  echo "# Test suite completed" >&3
}

setup() {
  mkdir -p "$NES_TEST_TMP_DIR"
  export TMP_DIR=$(mktemp -d -p "$NES_TEST_TMP_DIR")

  # Override XDG_STATE_HOME to prevent polluting user's actual state directory
  export XDG_STATE_HOME="$TMP_DIR/.xdg-state"
  mkdir -p "$XDG_STATE_HOME"

  cp -r "$NES_CLI_TESTDATA" "$TMP_DIR"
  cd "$TMP_DIR" || exit

  echo "# Using TEST_DIR: $TMP_DIR" >&3
  echo "# Using XDG_STATE_HOME: $XDG_STATE_HOME" >&3
}

teardown() {
  # Clean up temporary directory
  if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
    rm -rf "$TMP_DIR"
  fi
}

assert_json_equal() {
  local expected="$1"
  local actual="$2"

  diff <(echo "$expected" | jq --sort-keys .) \
    <(echo "$actual" | jq --sort-keys .)
}

assert_json_contains() {
  local expected="$1"
  local actual="$2"

  local result=$(echo "$actual" | jq --argjson exp "$expected" 'contains($exp)')

  if [ "$result" != "true" ]; then
    echo "JSON subset check failed"
    echo "Expected (subset): $expected"
    echo "Actual: $actual"
    return 1
  fi
}

@test "nebucli shows help" {
  run $NES_CLI --help
  [ "$status" -eq 0 ]
}

@test "nebucli shows version" {
  run $NES_CLI -v
  [ "$status" -eq 0 ]
  [[ "$output" == *"nes-cli"* ]]
}

@test "nebucli dump" {
  run $NES_CLI -s tests/good/chained-joins.yaml dump
  [ "$status" -eq 0 ]
}

@test "nebucli dump with debug" {
  run $NES_CLI -d -s tests/good/chained-joins.yaml dump
  [ "$status" -eq 0 ]
}

@test "nebucli dump using environment" {

  NES_SETUP_FILE=tests/good/chained-joins.yaml run $NES_CLI dump
  [ "$status" -eq 0 ]
}

@test "nebucli dump using environment and adhoc query" {
  NES_SETUP_FILE=tests/good/select-gen-into-void.yaml run $NES_CLI dump 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'
  [ "$status" -eq 0 ]
}

@test "nebucli dump with setup from stdin" {
  run bash -c "cat tests/good/chained-joins.yaml | $NES_CLI -s - dump"
  [ "$status" -eq 0 ]
}

@test "nebucli dump with setup from stdin and adhoc query" {
  run bash -c "cat tests/good/select-gen-into-void.yaml | $NES_CLI -s - dump 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'"
  [ "$status" -eq 0 ]
}

@test "setup resolution: -s flag takes priority over env and working directory" {
  # Put a valid setup as setup.yaml in cwd — should be ignored
  cp tests/good/select-gen-into-void.yaml setup.yaml
  # Set env to a different valid topology — should be ignored
  NES_SETUP_FILE=tests/good/select-gen-into-void.yaml run $NES_CLI -s tests/good/chained-joins.yaml dump
  [ "$status" -eq 0 ]
}

@test "setup resolution: NES_SETUP_FILE takes priority over working directory" {
  cp tests/good/select-gen-into-void.yaml setup.yaml
  NES_SETUP_FILE=tests/good/chained-joins.yaml run $NES_CLI dump
  [ "$status" -eq 0 ]
}

@test "setup resolution: setup.yaml in working directory" {
  cp tests/good/chained-joins.yaml setup.yaml
  run $NES_CLI dump
  [ "$status" -eq 0 ]
}

@test "setup resolution: setup.yml in working directory" {
  cp tests/good/chained-joins.yaml setup.yml
  run $NES_CLI dump
  [ "$status" -eq 0 ]
}

@test "setup resolution: setup.yaml preferred over setup.yml" {
  cp tests/good/chained-joins.yaml setup.yaml
  echo "invalid yaml: [" > setup.yml
  run $NES_CLI dump
  [ "$status" -eq 0 ]
}

@test "setup resolution: error when no setup found" {
  run $NES_CLI -d dump
  [ "$status" -eq 1 ]
  grep "no setup file found" nes-cli.log
}

@test "setup resolution: -s with nonexistent file" {
  run $NES_CLI -d -s nonexistent.yaml dump
  [ "$status" -eq 1 ]
  grep "No such file" nes-cli.log
}

@test "setup resolution: -s - with empty stdin" {
  run bash -c "echo -n '' | $NES_CLI -d -s - dump"
  [ "$status" -eq 1 ]
  grep "missing field" nes-cli.log
}

@test "setup resolution: -s - reads from stdin" {
  run bash -c "cat tests/good/chained-joins.yaml | $NES_CLI -s - dump"
  [ "$status" -eq 0 ]
}

@test "empty catalog" {
  run $NES_CLI status
  [ "$status" -eq 0 ]
  assert_json_equal '[]' "$output"
  run $NES_CLI stop 1
  [ "$status" -ne 0 ]
  [[ "$output" == *"no query with id 1"* ]]
}

@test "invalid worker addresses" {
  sed '/host: node2:8080/d' tests/good/3-nodes.yaml > setup.yaml
  run $NES_CLI dump
  [ "$status" -ne 0 ]
  [[ "$output" == *"missing field \`host_addr\`"* ]]

  sed 's/data_address: node2:9090/data_address: node1:9090/' tests/good/3-nodes.yaml > setup.yaml
  run $NES_CLI dump
  [ "$status" -ne 0 ]
  [[ "$output" == *"duplicate worker data address 'node1:9090'"* ]]

  sed 's/host: node1:8080/host: node1:9090/' tests/good/3-nodes.yaml > setup.yaml
  run $NES_CLI dump
  [ "$status" -ne 0 ]
  [[ "$output" == *"different HOST and DATA"* ]]
}

@test "topology without capacity field defaults to infinite capacity" {
  # Create a minimal topology without capacity field
  cat > setup-no-capacity.yaml << 'SETUPEOF'
sinks:
  - name: VOID_SINK
    worker: worker-1
    schema:
      - name: VALUE
        type: UINT64
    sink_type: Void
    config: { }
    parser_config:
      type: NATIVE
logical_sources:
  - name: stream
    schema:
      - name: VALUE
        type: UINT64
physical_sources:
  - logical_source: stream
    worker: worker-1
    parser_config:
      type: CSV
      field_delimiter: ","
    source_type: Generator
    source_config:
      generator_rate_type: FIXED
      generator_rate_config: emit_rate 10
      stop_generator_when_sequence_finishes: ONE
      seed: 1
      generator_schema: |
        SEQUENCE UINT64 0 100 1
workers:
  - name: worker-1
    host_addr: worker-1:8080
    data_addr: worker-1:9090
SETUPEOF

  run $NES_CLI -s setup-no-capacity.yaml dump
  [ "$status" -eq 0 ]
}

@test "optimizer configuration: -s with invalid optimizer configuration name" {
  run $NES_CLI -d -s tests/bad/invalid_optimizer_config_name.yaml dump 'SELECT * FROM stream INTO sink'
  [ "$status" -eq 1 ]
  grep -i "Unresolvable fields: optimizer.test_invalid_optimizer_config_name" nes-cli.log
  [ ! -e "$XDG_STATE_HOME/nebulastream/coordinator.db" ]
}

@test "optimizer configuration: -s with invalid optimizer configuration value" {
  run $NES_CLI -d -s tests/bad/invalid_optimizer_config_value.yaml dump 'SELECT * FROM stream INTO sink'
  [ "$status" -eq 1 ]
  grep "Invalid join strategy, must be NESTED_LOOP_JOIN, HASH_JOIN or OPTIMIZER_CHOOSES: INVALID" nes-cli.log
  [ ! -e "$XDG_STATE_HOME/nebulastream/coordinator.db" ]
}

@test "yaml parser should reject unknown keys" {
  run $NES_CLI -d -s tests/bad/invalid_config_with_unknown_keys1.yaml dump
  [ "$status" -eq 1 ]
  grep "unknown field \`idontexist\`, expected one of \`query\`, \`sinks\`, \`logical\`, \`logical_sources\`, \`physical\`, \`physical_sources\`, \`models\`, \`workers\`, \`optimizer\`" nes-cli.log

  run $NES_CLI -d -s tests/bad/invalid_config_with_unknown_keys2.yaml dump
  [ "$status" -eq 1 ]
  grep "unknown field \`idontexist\`, expected \`name\` or \`schema\`" nes-cli.log

  run $NES_CLI -d -s tests/bad/invalid_config_with_unknown_keys3.yaml dump
  [ "$status" -eq 1 ]
  grep "unknown field \`idontexist\`, expected one of \`name\`, \`host\`, \`host_addr\`, \`data_addr\`, \`data_address\`, \`max_operators\`, \`downstream\`, \`peers\`, \`config\`" nes-cli.log
}

#bats test_tags=INFERENCE
@test "nebucli dump with a model from the setup file" {
  run $NES_CLI -s tests/good/infer-model.yaml dump
  [ "$status" -eq 0 ]
  [[ "$output" == *"INFER_MODEL"* ]]
}

@test "catalog: created under XDG_STATE_HOME" {
  run $NES_CLI -s tests/good/select-gen-into-void.yaml dump
  [ "$status" -eq 0 ]
  [ -f "$XDG_STATE_HOME/nebulastream/coordinator.db" ]
}

@test "catalog: created under HOME when XDG_STATE_HOME is not set" {
  unset XDG_STATE_HOME
  export HOME="$TMP_DIR/home"
  mkdir -p "$HOME"

  run $NES_CLI -s tests/good/select-gen-into-void.yaml dump
  [ "$status" -eq 0 ]
  [ -f "$HOME/.local/state/nebulastream/coordinator.db" ]
}

@test "catalog: changed entry warns" {
  run $NES_CLI -s tests/good/select-gen-into-void.yaml dump
  [ "$status" -eq 0 ]
  run $NES_CLI -s tests/good/select-gen-into-void.yaml dump
  [ "$status" -eq 0 ]
  [[ "$output" != *"Warning"* ]]

  local f=$(bad_setup 's/max_operators: 10000/max_operators: 5000/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 0 ]
  [[ "$output" == *"Warning: worker WORKER-1 differs from the setup file"* ]]
}

@test "changing the host in a setup file keeps the registered worker and warns by name" {
  run $NES_CLI -s tests/good/select-gen-into-void.yaml dump
  [ "$status" -eq 0 ]

  local f=$(bad_setup 's/host: worker-1:8080/host: replacement:8080/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 0 ]
  [[ "$output" == *"Warning: worker WORKER-1 differs from the setup file"* ]]
}

@test "errors are printed without debug logging" {
  run $NES_CLI -s nonexistent.yaml dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"No such file"* ]]
}

# Each test below changes one thing in a setup file that works and checks the error.
bad_setup() {
  local out="$TMP_DIR/bad_setup.yaml"
  sed "$@" tests/good/select-gen-into-void.yaml > "$out"
  echo "$out"
}

@test "error: unknown worker key" {
  local f=$(bad_setup 's/data_address:/bogus_key:/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"workers[0]"* ]]
  [[ "$output" == *"unknown field \`bogus_key\`"* ]]
  [[ "$output" == *"expected one of"* ]]
}

@test "error: missing sink worker reports the sink" {
  local f=$(bad_setup '/^sinks:/,/^[a-z]/{/^    worker:/d;}')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"sinks[0]"* ]]
  [[ "$output" == *"missing field"* ]]
}

@test "error: missing sink parser_config requires an explicit formatter type" {
  local f=$(bad_setup '/^sinks:/,/^logical:/{/^    parser_config:/,+1d;}')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"sink VOID_SINK"* ]]
  [[ "$output" == *"parser config must specify TYPE"* ]]
}

@test "error: empty sink parser_config requires an explicit formatter type" {
  local f=$(bad_setup '/^sinks:/,/^logical:/{s/^    parser_config:$/    parser_config: {}/; /^      type: NATIVE$/d;}')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"sink VOID_SINK"* ]]
  [[ "$output" == *"parser config must specify TYPE"* ]]
}

@test "error: unknown physical source key" {
  local f=$(bad_setup '/^physical:/,/^[a-z]/s/^    type: Generator/    type: Generator\n    input_format: CSV/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"physical[0]"* ]]
  [[ "$output" == *"unknown field \`input_format\`"* ]]
  [[ "$output" == *"expected one of"* ]]
}

@test "error: missing parser_config reports the missing formatter type" {
  local f=$(bad_setup '/^physical:/,/^[a-z]/{/^    parser_config:/,/^    [a-z]/{/^    parser_config:/d;/^      /d;};}')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"physical source for GENERATOR_SOURCE"* ]]
  [[ "$output" == *"parser config must specify TYPE"* ]]
}

@test "error: wrong parser_config key reports the missing formatter type" {
  local f=$(bad_setup 's/type: CSV/input_format: CSV/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"physical source for GENERATOR_SOURCE"* ]]
  [[ "$output" == *"parser config must specify TYPE"* ]]
}

@test "error: missing workers key is reported" {
  local f=$(bad_setup '/^workers:/,$d')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"missing field \`workers\`"* ]]
}

@test "error: type mismatch in a worker reports the path" {
  local f=$(bad_setup 's/max_operators: 10000/max_operators: not_a_number/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"workers[0].max_operators"* ]]
  [[ "$output" == *"invalid type"* ]]
}

@test "error: unregistered source type reports the type name" {
  local f=$(bad_setup 's/type: Generator/type: NonExistentSource/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"source type 'NONEXISTENTSOURCE' is not registered"* ]]
}

@test "error: unregistered sink type reports the type name" {
  local f=$(bad_setup 's/type: Void/type: NonExistentSink/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"sink type 'NONEXISTENTSINK' is not registered"* ]]
}

@test "error: unknown sink name in the query reports the name" {
  local f=$(bad_setup '30s/VOID_SINK/NONEXISTENT_SINK/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"sink 'NONEXISTENT_SINK' not found"* ]]
}

@test "error: sink schema mismatch" {
  local f=$(bad_setup '/^sinks:/,/^[a-z]/s/name: DOUBLE/name: WRONG_FIELD/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"cannot infer schema"* ]]
  [[ "$output" == *"WRONG_FIELD"* ]]
}

@test "nullable: dump succeeds with mixed nullable schema fields" {
  run $NES_CLI -s tests/good/nullable-schema.yaml dump
  [ "$status" -eq 0 ]
}

@test "nullable: non-bool value is rejected" {
  run $NES_CLI -s tests/bad/invalid_nullable_value.yaml dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"nullable"* ]]
  [[ "$output" == *"expected a boolean"* ]]
}

@test "error: unknown schema field key reports the accepted keys" {
  local f=$(bad_setup '/^logical:/,/^[a-z]/s/        type: FLOAT64/        type: FLOAT64\n        bogus_key: true/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"unknown field \`bogus_key\`"* ]]
  [[ "$output" == *"nullable"* ]]
}

@test "error: worker names must be unique after identifier normalization" {
  run $NES_CLI -s - dump <<'YAML'
workers:
  - name: worker-1
    host: worker-1:8080
    data_address: worker-1:9090
  - name: WORKER-1
    host: worker-2:8080
    data_address: worker-2:9090
YAML
  [ "$status" -eq 1 ]
  [[ "$output" == *"duplicate worker name 'WORKER-1'"* ]]
}

@test "error: duplicate worker host is rejected" {
  run $NES_CLI -s tests/bad/duplicate-worker-host.yaml dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"duplicate worker host"* ]]
}

@test "error: all-digit sink name is rejected" {
  local f=$(bad_setup 's/name: VOID_SINK/name: 12345/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"only-digit names are reserved"* ]]
}

@test "error: list as an option value reports the option" {
  local f=$(bad_setup 's/seed: 1/seed: [1, 2]/')
  run $NES_CLI -s "$f" dump
  [ "$status" -eq 1 ]
  [[ "$output" == *"physical source for GENERATOR_SOURCE"* ]]
  [[ "$output" == *"option 'seed' must be a mapping, a string, a number or a boolean"* ]]
}
