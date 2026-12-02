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

add_library(nes-inference-runtime
        src/InferenceRuntime.cpp
        src/OpenVinoRuntimeBackend.cpp
        src/OnnxRuntimeCudaBackend.cpp
        src/PinnedBuffers.cpp
        src/TensorRtBackend.cpp)
target_include_directories(nes-inference-runtime PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
# Prototype GPU backend: ONNX Runtime's API headers (1.22.0, MIT); the library itself is loaded at runtime (dlopen).
target_include_directories(nes-inference-runtime SYSTEM PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/thirdparty/onnxruntime)
# Prototype direct TensorRT backend: TensorRT's API headers (10.9.0, Apache 2.0) and a stub for the two CUDA types they use; the
# library itself is loaded at runtime (dlopen).
target_include_directories(nes-inference-runtime SYSTEM PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/thirdparty/tensorrt)
target_link_libraries(nes-inference-runtime
        PUBLIC nes-inference nes-memory
        PRIVATE nes-common ${CMAKE_DL_LIBS})
target_link_openvino_runtime(nes-inference-runtime)
