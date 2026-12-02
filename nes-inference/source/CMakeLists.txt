# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The Inference sink and source, which run a model operator on inference threads of its own (optimizer.inference_threads).
include(${PROJECT_SOURCE_DIR}/cmake/RuntimeRegistrationUtil.cmake)

add_library(nes-inference-channel STATIC InferenceChannel.cpp)
target_link_libraries(nes-inference-channel PUBLIC nes-memory PRIVATE nes-common)
target_include_directories(nes-inference-channel PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})

add_library(inference_source_plugin_library STATIC InferenceSource.cpp InferenceLaunchThread.cpp)
target_link_libraries(inference_source_plugin_library
        PRIVATE nes-sources nes-nautilus nes-inference
        PUBLIC nes-inference-channel nes-inference-runtime)
link_plugin_library(nes-sources inference_source_plugin_library)
add_registry_entry(Source Inference)
add_registry_entry(SourceConfigSchema Inference)
add_registry_entry(SourceConfig Inference)

add_library(inference_sink_plugin_library STATIC InferenceSink.cpp)
target_link_libraries(inference_sink_plugin_library PRIVATE nes-sinks PUBLIC nes-inference-channel)
link_plugin_library(nes-sinks inference_sink_plugin_library)
add_registry_entry(Sink Inference)
add_registry_entry(SinkConfigSchema Inference)
add_registry_entry(SinkConfig Inference)
