# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# nes-repl is the REPL frontend, and it comes in two flavours.
# nes-repl-embedded runs a single-node worker in its own process and executes queries locally.
# nes-repl deploys queries to remote workers.

add_executable(nes-repl-embedded ReplStarter.cpp Repl.cpp)
# This definition is the only difference between the two executables.
target_compile_definitions(nes-repl-embedded PRIVATE EMBED_ENGINE)
target_link_libraries(nes-repl-embedded PUBLIC nes-coordinator-bridge sql-planner argparse::argparse replxx::replxx)
target_include_directories(nes-repl-embedded PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})

add_executable(nes-repl ReplStarter.cpp Repl.cpp)
target_link_libraries(nes-repl PUBLIC nes-coordinator-bridge sql-planner argparse::argparse replxx::replxx)
target_include_directories(nes-repl PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})

# E2E tests for the REPL.
# bats drives the REPL in its non-interactive mode.
# The tests of the embedded version need no docker compose setup.

add_e2e_test(
    NAME embedded-repl-test
    BATS_FILE tests/embedded.bats
)

add_e2e_test(
    NAME distributed-repl-tests
    BATS_FILE tests/distributed.bats
    DOCKER_COMPOSE
)

# End-to-end tests in the embedded REPL against tests/http_path_server.py, once per execution mode: the slower
# interpreter widens the windows in which the two halves of an async stage can race each other.
add_e2e_test(
    NAME async-repl-test
    BATS_FILE tests/async.bats
)
add_e2e_test(
    NAME async-repl-test-interpreter
    BATS_FILE tests/async.bats
    EXTRA_ENV NES_ASYNC_WORKER_ARGS=--worker.default_query_execution.execution_mode=INTERPRETER
)
# The suite measures time (calls that cannot keep up show as a run that takes too long), so it must not share the machine
# with other tests. add_e2e_test registers nothing when bats tests are disabled.
foreach (test IN ITEMS async-repl-test async-repl-test-interpreter)
    if (TEST ${test})
        set_tests_properties(${test} PROPERTIES RUN_SERIAL TRUE)
    endif ()
endforeach ()
