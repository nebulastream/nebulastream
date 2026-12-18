# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_source_files(nes-sources
        SourceThread.cpp
        SourceDescriptor.cpp
        SourceConfigSchema.cpp
        Source.cpp
        SourceHandle.cpp
        SourceProvider.cpp
        SourceRegistry.cpp
        SourceConfigRegistry.cpp
        SourceConfigSchemaRegistry.cpp
        SharedRuntimeValues.cpp
        SharedAsyncResult.cpp
        AsyncCallGraph.cpp
        AsyncGraphExecution.cpp
        AsyncInputAccessor.cpp
        AsyncSource.cpp
        LogicalSource.cpp
        FileSource.cpp
        NetworkSource.cpp
)

# Runtime registry entries (source factory, config schema, typed config)
add_registry_entry(Source Async)
add_registry_entry(SourceConfigSchema Async)
add_registry_entry(SourceConfig Async)

add_registry_entry(Source File)
add_registry_entry(SourceConfigSchema File)
add_registry_entry(SourceConfig File)

add_registry_entry(Source Network HEADER Sources/NetworkSource.hpp)
add_registry_entry(SourceConfigSchema Network HEADER Sources/NetworkSource.hpp)
add_registry_entry(SourceConfig Network HEADER Sources/NetworkSource.hpp)
