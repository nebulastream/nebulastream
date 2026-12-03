# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_source_files(nes-logical-operators
        TimeBasedWindowType.cpp
        SlidingWindow.cpp
        TumblingWindow.cpp
        WindowTypeRegistry.cpp
)

add_registry_entry(UnaryWindowType UnaryTumbling KEY TUMBLING HEADER WindowTypeRegistry.hpp)
add_registry_entry(UnaryWindowType UnarySliding KEY SLIDING HEADER WindowTypeRegistry.hpp)
add_registry_entry(BinaryWindowType BinaryTumbling KEY TUMBLING HEADER WindowTypeRegistry.hpp)
add_registry_entry(BinaryWindowType BinarySliding KEY SLIDING HEADER WindowTypeRegistry.hpp)
