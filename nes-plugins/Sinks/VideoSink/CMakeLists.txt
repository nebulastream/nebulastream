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

add_library(video_sink_plugin_library STATIC VideoSink.cpp)
target_link_libraries(video_sink_plugin_library PRIVATE nes-sinks nes-nautilus)
target_include_directories(video_sink_plugin_library PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/)

find_package(FFMPEG QUIET)
if (FFMPEG_FOUND)
    target_include_directories(video_sink_plugin_library PRIVATE ${FFMPEG_INCLUDE_DIRS})
    target_link_directories(video_sink_plugin_library PRIVATE ${FFMPEG_LIBRARY_DIRS})
    target_link_libraries(video_sink_plugin_library PRIVATE ${FFMPEG_LIBRARIES})
else ()
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(LIBAV REQUIRED IMPORTED_TARGET libavformat libavcodec libswscale libavutil)
    target_link_libraries(video_sink_plugin_library PRIVATE PkgConfig::LIBAV)
endif ()

link_plugin_library(nes-sinks video_sink_plugin_library)
add_registry_entry(Sink Video)
add_registry_entry(SinkConfigSchema Video)
add_registry_entry(SinkConfig Video)
