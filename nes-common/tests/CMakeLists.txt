# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Google Testing Framework ----------------------------------------------------
include(ExternalProject)
include(GoogleTest)
#-------------------------------##############----------------------------------
#------------------------------- # Nes Utils for Test Suite --------------------------------

# TestMain.cpp provides the shared main for all test binaries: it loads the built-in plugins
# before running the tests. GTEST_LIBRARIES deliberately excludes gtest_main/gmock_main so
# this is the only main available to test binaries.
add_library(nes-test-util
        "Util/src/BaseIntegrationTest.cpp"
        "Util/src/BaseUnitTest.cpp"
        "Util/src/TestMain.cpp"
        "Util/src/TestPaths.cpp")
# Only this source file gets the absolute folders, so that only its object depends on the checkout path (see TestPaths.hpp).
set_property(SOURCE "Util/src/TestPaths.cpp" APPEND PROPERTY COMPILE_DEFINITIONS
        NES_TEST_SOURCE_DIR="${PROJECT_SOURCE_DIR}"
        NES_TEST_BINARY_DIR="${CMAKE_BINARY_DIR}")

message(STATUS "Test CMAKE_CURRENT_SOURCE_DIR Directory: ${CMAKE_CURRENT_SOURCE_DIR}")
target_include_directories(nes-test-util PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/Util/include")
target_link_libraries(nes-test-util PUBLIC ${GTEST_LIBRARIES} nes-common)

add_subdirectory(UnitTests)
