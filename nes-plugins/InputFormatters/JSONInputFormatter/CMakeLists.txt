# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

include(${PROJECT_SOURCE_DIR}/cmake/RuntimeRegistrationUtil.cmake)

# One implementation library serving all registries this plugin participates in.
add_library(json_input_format_indexer_plugin_library STATIC
        SIMDJSONInputFormatIndexer.cpp
        SIMDJSONRawBufferIndex.cpp
        JSONValueDeserializerTypeTraits.cpp)
target_link_libraries(json_input_format_indexer_plugin_library PRIVATE nes-input-formatters)
target_include_directories(json_input_format_indexer_plugin_library PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/)
add_plugin_describer(JSONValueDeserializerTypeTraits json_input_format_indexer_plugin_library
        SOURCES JSONValueDeserializerTypeTraitsPlugin.cpp)
link_plugin_library(nes-input-formatters json_input_format_indexer_plugin_library)

find_package(simdjson CONFIG REQUIRED)
target_link_libraries(json_input_format_indexer_plugin_library PRIVATE simdjson::simdjson)

# plugin_name SIMDJSON: the indexer class/header are SIMDJSONInputFormatIndexer; the registry key stays JSON.
add_registry_entry(InputFormatIndexer SIMDJSON KEY JSON)
add_registry_entry(InputFormatterConfigSchema SIMDJSON KEY JSON)
add_registry_entry(InputFormatterConfig SIMDJSON KEY JSON)
