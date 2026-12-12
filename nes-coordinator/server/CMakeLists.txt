# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_executable(nes-coordinator src/CoordinatorStarter.cpp)
target_link_libraries(nes-coordinator PRIVATE nes-coordinator-bridge)
target_link_rust_lib(nes-coordinator server)

add_e2e_test(
    NAME coordinator-offline-test
    BATS_FILE tests/offline.bats
)

add_e2e_test(
    NAME coordinator-distributed-test
    BATS_FILE tests/distributed.bats
    DOCKER_COMPOSE
)
