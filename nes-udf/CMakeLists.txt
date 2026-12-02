# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_library(nes-udf
        src/PythonUdfSettings.cpp
        src/UdfCatalog.cpp
        src/UdfDescriptor.cpp
        src/UdfBridgeRegistry.cpp
        src/UdfCompilerRegistry.cpp
        src/UdfProcessCall.cpp)
target_include_directories(nes-udf PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(nes-udf PUBLIC nes-data-types nes-common)

include(${PROJECT_SOURCE_DIR}/cmake/RuntimeRegistrationUtil.cmake)
# Keyed by language and execution; filled by nes-python-udf.
create_runtime_registry(UdfBridge nes-udf
        ENTRY_TEMPLATE "&\${PLUGIN_NAME}UdfBridges::create\${KEY}"
        HEADER_TEMPLATE "\${PLUGIN_NAME}UdfBridges.hpp")
create_runtime_registry(UdfCompiler nes-udf
        ENTRY_TEMPLATE "&\${PLUGIN_NAME}UdfCompiler::create\${KEY}"
        HEADER_TEMPLATE "\${PLUGIN_NAME}UdfCompiler.hpp")

# Runs C-ABI UDF libraries in the worker. The Python bridges are such libraries; they live in nes-python-udf.
add_subdirectory(runtime)

add_tests_if_enabled(tests)
