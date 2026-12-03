# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_nes_unit_test(statement-binder-test "StatementBinderTest.cpp")
target_link_libraries(statement-binder-test nes-sql-parser nes-frontend-lib)
target_compile_definitions(statement-binder-test PRIVATE
    INFERENCE_TEST_DATA="${CMAKE_SOURCE_DIR}/nes-inference/tests/testdata"
    SYSTEST_MODEL_DATA="${CMAKE_SOURCE_DIR}/nes-systests/testdata/model"
)
if (ENABLE_INFERENCE_TESTS)
    target_compile_definitions(statement-binder-test PRIVATE NES_HAVE_INFERENCE_TESTS=1)
endif ()

# Real dynamically loaded .so plugin (NOT linked into the test executable; loaded at runtime via dlopen).
add_library(test_dynamic_extensibility_plugin MODULE "DynamicExtensibilityPlugin.cpp")
target_link_libraries(test_dynamic_extensibility_plugin PRIVATE
    $<COMPILE_ONLY:nes-common>
    $<COMPILE_ONLY:nes-data-types>
    $<COMPILE_ONLY:nes-logical-operators>
    $<COMPILE_ONLY:nes-nautilus>
    $<COMPILE_ONLY:nes-physical-operators>
    $<COMPILE_ONLY:nes-input-formatters>
    $<COMPILE_ONLY:nes-output-formatters>
    $<COMPILE_ONLY:json_output_formatter_plugin>
    # vcpkg builds fmt and cpptrace as static libraries with -fvisibility=hidden, so the host binary
    # does not export their symbols even with ENABLE_EXPORTS ON.
    fmt::fmt
    cpptrace::cpptrace
)
# Core NES modules are currently built as STATIC libraries and cmake/UseMold.cmake globally adds
# -Wl,--no-undefined; allow the MODULE .so to resolve core symbols from the host binary at dlopen time.
target_link_options(test_dynamic_extensibility_plugin PRIVATE "-Wl,-z,undefs")

add_nes_unit_test(dynamic-plugin-extensibility-test "DynamicPluginExtensibilityTest.cpp")
target_link_libraries(dynamic-plugin-extensibility-test
    nes-sql-parser
    nes-frontend-lib
    nes-physical-operators
    nes-input-formatters
    nes-output-formatters
    nes-nautilus
)
set_target_properties(dynamic-plugin-extensibility-test PROPERTIES ENABLE_EXPORTS ON)
add_dependencies(dynamic-plugin-extensibility-test test_dynamic_extensibility_plugin)
target_compile_definitions(dynamic-plugin-extensibility-test PRIVATE
    DYNAMIC_EXTENSIBILITY_PLUGIN_PATH="$<TARGET_FILE:test_dynamic_extensibility_plugin>"
)
