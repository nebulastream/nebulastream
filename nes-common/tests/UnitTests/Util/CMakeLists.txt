# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_nes_common_test(nes-common-tests
        "ThreadNamingTest.cpp"
        "NonBlockingMonotonicSeqQueueTest.cpp"
        "NonBlockingMonotonicSeqQueueFuzzTest.cpp"
        "UtilFunctionTest.cpp"
        "StringUtilTest.cpp"
        "RangesTest.cpp"
        "LogLevelTest.cpp"
        "BFSIteratorTest.cpp"
        "RollingAverageTest.cpp"
        "TypeTraitsTest.cpp"
        "PlanRendererTest.cpp"
        "FilesTest.cpp"
        "ReflectionTest.cpp"
        "VersionTest.cpp"
)

add_nes_test(nes-thread-test
        "ThreadTest.cpp"
)

add_nes_test(chunk-collector-test
        "ChunkCollectorTest.cpp"
)

# Not a ctest test: compares the ring queue with the old linked-block queue (run by hand).
add_executable(monotonic-seq-queue-benchmark ${PROJECT_SOURCE_DIR}/nes-common/benchmarks/MonotonicSeqQueueBenchmark.cpp)
target_include_directories(monotonic-seq-queue-benchmark PRIVATE ${PROJECT_SOURCE_DIR}/nes-common/benchmarks)
target_link_libraries(monotonic-seq-queue-benchmark PRIVATE nes-common)

# Not a ctest test: runs the fuzz oracle on the queue of main, of PR 2639 and on the ring (run by hand).
add_executable(queue-fuzz-compare ${PROJECT_SOURCE_DIR}/nes-common/benchmarks/QueueFuzzCompare.cpp)
target_include_directories(queue-fuzz-compare PRIVATE ${PROJECT_SOURCE_DIR}/nes-common/benchmarks ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(queue-fuzz-compare PRIVATE nes-common)
