# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The decoder plugins' tests share the context that stands in for the source thread.
add_library(nes-codecs-test-utils INTERFACE)
target_include_directories(nes-codecs-test-utils INTERFACE Util)
target_link_libraries(nes-codecs-test-utils INTERFACE nes-codecs nes-memory)

add_nes_test(chained-decoder-test ChainedDecoderTest.cpp)
target_link_libraries(chained-decoder-test nes-codecs-test-utils)
