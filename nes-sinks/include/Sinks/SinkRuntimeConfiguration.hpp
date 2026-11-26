/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

#pragma once

#include <cstdint>

namespace NES
{

/// Benchmarking: parameters of the sequencing workload simulation in network sinks (see SequenceWorkloadSimulator).
struct WorkloadSimulationConfiguration
{
    bool enabled = false;
    uint64_t numberOfOrigins = 1; /// O
    uint64_t chunksPerSequence = 1; /// N
    uint64_t outOfOrderRange = 1; /// R
};

/// Worker-level configuration that is handed to every sink on lowering, as opposed to the per-sink SinkDescriptor.
struct SinkRuntimeConfiguration
{
    WorkloadSimulationConfiguration workloadSimulation{};
};

}
