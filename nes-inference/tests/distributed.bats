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

setup_file()    { nes_distributed_setup_file "$NES_CLI" inference; }
teardown_file() { nes_distributed_teardown_file; }
setup()         { nes_distributed_setup; }
teardown()      { nes_distributed_teardown; }

#bats test_tags=INFERENCE
@test "model inference query over the model memory budget is refused at start" {
  setup_distributed tests/good/infer-model-over-model-budget.yaml

  run docker_nes_cli -t tests/good/infer-model-over-model-budget.yaml start
  [ "$status" -eq 1 ]
  grep "(5002) : query start call failed" nes-cli.log
  grep "the model payloads of the plan need .*B, more than is left of worker.model_memory_in_bytes" nes-cli.log
}
