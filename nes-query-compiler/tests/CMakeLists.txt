# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

function(add_nes_compiler_test)
    add_nes_unit_test(${ARGN})
    set(TARGET_NAME ${ARGV0})
    target_link_libraries(${TARGET_NAME} nes-query-compiler nes-logical-operators nes-test-util)
    target_include_directories(${TARGET_NAME} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../private)
endfunction()

add_nes_compiler_test(PhysicalPlanBuilderFlipTest UnitTests/PhysicalPlanBuilderFlipTest.cpp)
add_nes_compiler_test(PipeliningPhaseFanOutTest UnitTests/PipeliningPhaseFanOutTest.cpp)
add_nes_compiler_test(TraceSourcesOfOriginsTest UnitTests/TraceSourcesOfOriginsTest.cpp)
target_link_libraries(TraceSourcesOfOriginsTest nes-query-optimizer nes-query-optimizer-test-utils-lib)
add_nes_compiler_test(NautilusEngineProviderTest UnitTests/NautilusEngineProviderTest.cpp)
target_link_libraries(NautilusEngineProviderTest nes-executable-test-utils nautilus::nautilus-cache)
