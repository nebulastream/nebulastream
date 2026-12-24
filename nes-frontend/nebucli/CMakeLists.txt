# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# nebucli is a Rust static library, and the main() of the executable is C++.
# CMake links the executable, so it resolves the C++ dependencies of the coordinator bridge.
add_executable(nes-cli NebuCLIStarter.cpp)
target_link_libraries(nes-cli PRIVATE nes-coordinator-bridge)
target_link_rust_lib(nes-cli nebucli)

# nebucli E2E tests driven by bats

add_e2e_test(NAME sql-cli-test BATS_FILE tests/sql.bats)

set(NEBUCLI_BATS_FLAGS --verbose-run --timing)
if (NOT ENABLE_INFERENCE_TESTS)
    list(APPEND NEBUCLI_BATS_FLAGS --filter-tags !INFERENCE)
endif ()

if (ENABLE_BATS_TESTS)
    add_test(
            NAME offline-cli-test
            COMMAND
            env NES_CLI=$<TARGET_FILE:nes-cli>
            env NES_CLI_TESTDATA=${CMAKE_CURRENT_SOURCE_DIR}/tests
            env NES_TEST_TMP_DIR=${CMAKE_BINARY_DIR}/test-tmp
            env NEBULASTREAM=$<TARGET_FILE:nes-single-node-worker>
            ${BATS} ${NEBUCLI_BATS_FLAGS} ${CMAKE_CURRENT_SOURCE_DIR}/tests/offline.bats
    )
endif ()

if (ENABLE_DOCKER_TESTS)
    if (ENABLE_BATS_TESTS)
        add_test(
                NAME distributed-cli-test
                COMMAND
                env NES_CLI=$<TARGET_FILE:nes-cli>
                env NES_CLI_TESTDATA=${CMAKE_CURRENT_SOURCE_DIR}/tests
                env NEBULASTREAM=$<TARGET_FILE:nes-single-node-worker>
                env NES_TEST_TMP_DIR=${CMAKE_BINARY_DIR}/test-tmp
                env NES_RUNTIME_BASE_IMAGE=${NES_RUNTIME_BASE_IMAGE}
                env NES_BATS_LIB=${CMAKE_SOURCE_DIR}/scripts/testing/distributed_bats_lib.bash
                ${BATS} --jobs 19 ${NEBUCLI_BATS_FLAGS} ${CMAKE_CURRENT_SOURCE_DIR}/tests/distributed.bats
        )
        set_tests_properties(distributed-cli-test PROPERTIES LABELS "DockerCompose" FIXTURES_REQUIRED RuntimeBaseImage)
    endif ()
endif ()
