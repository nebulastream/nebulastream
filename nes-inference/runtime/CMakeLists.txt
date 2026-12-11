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
        src/PinnedBuffers.cpp
        src/PjrtBackend.cpp
        src/TensorRtBackend.cpp
        src/TensorRtEngine.cpp)
target_include_directories(nes-inference-runtime PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
# GPU backend: the API headers of the TensorRT release NES_TENSORRT_VERSION (Apache 2.0, see cmake/FetchGpuLibraries.cmake) and a stub for
# the two CUDA types they use. TensorRT and the CUDA runtime are loaded at runtime (dlopen), so the build needs neither.
target_include_directories(nes-inference-runtime SYSTEM PRIVATE ${NES_TENSORRT_INCLUDE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/thirdparty/cuda)
# TPU backend: the C API of PJRT (openxla/xla at 933f4a2b80b5955817b51b31d14c0f602002f752, API version 0.120, Apache 2.0). The plugin
# (libtpu) is loaded at runtime (dlopen), see cmake/FetchTpuLibraries.cmake.
target_include_directories(nes-inference-runtime SYSTEM PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/thirdparty/pjrt)
target_compile_definitions(nes-inference-runtime PRIVATE NES_PJRT_PLUGIN="${NES_PJRT_PLUGIN_PATH}")
if (NES_GPU_LIBRARY_DIR)
    target_compile_definitions(nes-inference-runtime PRIVATE NES_GPU_LIBRARY_DIR="${NES_GPU_LIBRARY_DIR}")
endif ()
target_link_libraries(nes-inference-runtime
        PUBLIC nes-inference nes-memory
        PRIVATE nes-common ${CMAKE_DL_LIBS})
target_link_openvino_runtime(nes-inference-runtime)
