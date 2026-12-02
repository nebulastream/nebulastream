# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_subdirectory(Static)

add_nes_optimizer_test(RuleManagerTest RuleManagerTest.cpp)
add_nes_optimizer_test(PlanVisitorTest PlanVisitorTest.cpp)
if (ENABLE_INFERENCE_TESTS)
    add_nes_optimizer_test(InferModelResolutionRuleTest InferModelResolutionRuleTest.cpp)
    target_link_libraries(InferModelResolutionRuleTest nes-inference nes-grpc)
    target_compile_definitions(InferModelResolutionRuleTest PRIVATE INFERENCE_TEST_DATA="${CMAKE_SOURCE_DIR}/nes-inference/tests/testdata")
endif ()
