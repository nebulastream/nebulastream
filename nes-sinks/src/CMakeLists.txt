# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_subdirectory(SinksParsing)

add_source_files(nes-sinks
        SinkDescriptor.cpp
        SinkConfigSchema.cpp
        Sink.cpp
        SinkProvider.cpp
        SinkRegistry.cpp
        SinkConfigRegistry.cpp
        SinkConfigSchemaRegistry.cpp
        BackpressureHandler.cpp
        FileSink.cpp
        HandoffSink.cpp
        HandoffSinkConfig.cpp
        PrintSink.cpp
        NetworkSink.cpp
)

add_registry_entry(Sink File HEADER Sinks/FileSink.hpp)
add_registry_entry(SinkConfigSchema File HEADER Sinks/FileSink.hpp)
add_registry_entry(SinkConfig File HEADER Sinks/FileSink.hpp)
add_registry_entry(Sink Handoff HEADER Sinks/HandoffSink.hpp)
add_registry_entry(SinkConfigSchema Handoff HEADER Sinks/HandoffSink.hpp)
add_registry_entry(SinkConfig Handoff HEADER Sinks/HandoffSink.hpp)
add_registry_entry(Sink Print HEADER Sinks/PrintSink.hpp)
add_registry_entry(SinkConfigSchema Print HEADER Sinks/PrintSink.hpp)
add_registry_entry(SinkConfig Print HEADER Sinks/PrintSink.hpp)
add_registry_entry(Sink Network HEADER Sinks/NetworkSink.hpp)
add_registry_entry(SinkConfigSchema Network HEADER Sinks/NetworkSink.hpp)
add_registry_entry(SinkConfig Network HEADER Sinks/NetworkSink.hpp)
