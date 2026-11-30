# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

find_package(OpenVINO CONFIG REQUIRED COMPONENTS Runtime)

# With THREADING=SEQ every OpenVINO stream has one thread, so inference never uses more threads than the NES worker threads.
file(STRINGS "${OpenVINO_DIR}/OpenVINOConfig.cmake" OPENVINO_THREADING REGEX "set\\(_ov_threading \"[A-Z_]+\"\\)")
if (NOT OPENVINO_THREADING MATCHES "\"SEQ\"")
    message(FATAL_ERROR "MODEL_INFERENCE requires OpenVINO built with THREADING=SEQ, found: ${OPENVINO_THREADING}")
endif ()

add_library(nes-inference-runtime
        src/InferenceRuntime.cpp
        src/OpenVinoRuntimeBackend.cpp)
target_include_directories(nes-inference-runtime PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(nes-inference-runtime
        PUBLIC nes-inference
        PRIVATE nes-common)
target_link_openvino_runtime(nes-inference-runtime)
