# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

function(add_nes_physical_operator_test)
    add_nes_test(${ARGN})
    set(TARGET_NAME ${ARGV0})
    target_link_libraries(${TARGET_NAME} nes-data-types nes-physical-operators nes-test-util)
    target_include_directories(${TARGET_NAME} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
endfunction()

add_nes_physical_operator_test(EmitPhysicalOperatorTest EmitPhysicalOperatorTest.cpp)
target_link_libraries(EmitPhysicalOperatorTest nes-nautilus-test-util)
add_nes_physical_operator_test(RangeCoalescerTest RangeCoalescerTest.cpp)
target_link_libraries(RangeCoalescerTest nes-nautilus-test-util)
add_nes_physical_operator_test(CoalescingMergeTest CoalescingMergeTest.cpp)
target_link_libraries(CoalescingMergeTest nes-nautilus-test-util)
add_nes_physical_operator_test(AndOrPhysicalFunctionTest AndOrPhysicalFunctionTest.cpp)
add_nes_physical_operator_test(SliceAssignerTest SliceAssignerTest.cpp)
add_nes_physical_operator_test(SliceCacheTest SliceCacheTest.cpp)
add_nes_physical_operator_test(WatermarkGapThrottleTest WatermarkGapThrottleTest.cpp)

if (ENABLE_INFERENCE_TESTS)
    add_definitions(-DINFERENCE_TEST_DATA="${CMAKE_SOURCE_DIR}/nes-inference/tests/testdata")

    function(add_nes_inference_physical_operator_test)
        add_nes_physical_operator_test(${ARGN})
        set(TARGET_NAME ${ARGV0})
        target_link_libraries(${TARGET_NAME} nes-inference nes-nautilus-test-util)
    endfunction()

    add_nes_inference_physical_operator_test(InferModelPhysicalOperatorTest InferModelPhysicalOperatorTest.cpp)
endif ()

add_nes_physical_operator_test(StreamJoinProbePhysicalOperatorTest StreamJoinProbePhysicalOperatorTest.cpp)

add_nes_physical_operator_test(CosSimPhysicalFunctionTest CosSimPhysicalFunctionTest.cpp)
