# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_nes_unit_test(distributed-planning-test DistributedPlanningTest.cpp)
target_link_libraries(distributed-planning-test nes-coordinator-bridge)

add_nes_unit_test(single-node-worker-lifecycle-test SingleNodeWorkerLifecycleTest.cpp)
target_link_libraries(single-node-worker-lifecycle-test nes-coordinator-bridge)
