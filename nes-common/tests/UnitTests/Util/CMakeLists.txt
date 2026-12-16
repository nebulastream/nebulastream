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

# Not a ctest test: stress benchmark of the sequence queue and its variants (run by hand). nes-common/benchmarks is not
# part of the build, so the target is defined here.
add_executable(seq-queue-benchmark ${PROJECT_SOURCE_DIR}/nes-common/benchmarks/SeqQueueBenchmark.cpp)
target_include_directories(seq-queue-benchmark PRIVATE ${PROJECT_SOURCE_DIR}/nes-common/benchmarks/old)
target_link_libraries(seq-queue-benchmark PRIVATE nes-common)
