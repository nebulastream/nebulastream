# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_source_files(nes-physical-operators
        PhysicalPlan.cpp
        MapPhysicalOperator.cpp
        UDFMapPhysicalOperator.cpp
        UDFPhysicalOperator.cpp
        TableUdfLoweringRegistry.cpp
        UDFMapBatchPhysicalOperator.cpp
        SelectionPhysicalOperator.cpp
        UnionPhysicalOperator.cpp
        UnionRenamePhysicalOperator.cpp
        PhysicalOperator.cpp
        EmitPhysicalOperator.cpp
        EmitOperatorHandler.cpp
        ScanPhysicalOperator.cpp
        HashMapSlice.cpp
        SourceDescriptorPhysicalOperator.cpp
        SinkPhysicalOperator.cpp
        WindowBasedOperatorHandler.cpp
        WindowBuildPhysicalOperator.cpp
        WindowProbePhysicalOperator.cpp)

add_subdirectory(Aggregation)
add_subdirectory(Watermark)
add_subdirectory(Join)
add_subdirectory(AsOfJoin)
add_subdirectory(StreamTableJoin)
add_subdirectory(SliceStore)
add_subdirectory(Functions)
add_subdirectory(Inference)
