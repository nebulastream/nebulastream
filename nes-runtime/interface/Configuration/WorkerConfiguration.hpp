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

#include <memory>
#include <string>
#include <vector>
#include <Configurations/BaseConfiguration.hpp>
#include <Configurations/BaseOption.hpp>
#include <Configurations/Enums/EnumOption.hpp>
#include <Configurations/ScalarOption.hpp>
#include <Configurations/Validation/FloatValidation.hpp>
#include <Configurations/Validation/NonZeroValidation.hpp>
#include <Configurations/Validation/NumberValidation.hpp>
#include <Configurations/Validation/PowerOfTwoValidation.hpp>
#include <Util/DumpMode.hpp>
#include <fmt/format.h>
#include <QueryEngineConfiguration.hpp>
#include <QueryExecutionConfiguration.hpp>
#include <QueryOptimizerConfiguration.hpp>
#include <WorkerNetworkConfiguration.hpp>

namespace NES
{
/// Benchmarking tool: simulates different sequencing workloads by reassigning the sequencing metadata (origin id,
/// sequence number, chunk number, last chunk) of every buffer that a network sink on this worker sends downstream.
/// Disabled by default, in which case network sinks forward the metadata of their buffers unchanged.
/// Nested under WorkerConfiguration as `network_sink_workload_simulation.*`.
class NetworkSinkWorkloadSimulationConfiguration final : public BaseConfiguration
{
public:
    NetworkSinkWorkloadSimulationConfiguration() = default;
    NetworkSinkWorkloadSimulationConfiguration(const std::string& name, const std::string& description)
        : BaseConfiguration(name, description) { };

    BoolOption enabled = {"enabled", "false", "Enable the network sink workload simulation."};

    UIntOption numberOfOrigins
        = {"origins",
           "1",
           "O: each buffer gets an origin id picked uniformly at random from [1, O].",
           {std::make_shared<NumberValidation>(), std::make_shared<NonZeroValidation>()}};

    UIntOption chunksPerSequence
        = {"chunks_per_sequence",
           "1",
           "N: number of chunks per sequence number and origin.",
           {std::make_shared<NumberValidation>(), std::make_shared<NonZeroValidation>()}};

    UIntOption outOfOrderRange
        = {"out_of_order_range",
           "1",
           "R: a buffer may be assigned to any incomplete sequence number in [LWM + 1, LWM + R]. 1 means in order.",
           {std::make_shared<NumberValidation>(), std::make_shared<NonZeroValidation>()}};

private:
    std::vector<BaseOption*> getOptions() override { return {&enabled, &numberOfOrigins, &chunksPerSequence, &outOfOrderRange}; }
};

class WorkerConfiguration final : public BaseConfiguration
{
public:
    WorkerConfiguration() = default;
    WorkerConfiguration(const std::string& name, const std::string& description) : BaseConfiguration(name, description) { };

    QueryEngineConfiguration queryEngine = {"query_engine", "Configuration for the query engine"};
    QueryExecutionConfiguration defaultQueryExecution = {"default_query_execution", "Default configuration for query executions"};
    QueryOptimizerConfiguration defaultQueryOptimization = {"default_query_optimization", "Default configuration for query optimizations"};
    WorkerNetworkConfiguration network = {"network", "Default configuration for network sources and sinks"};
    NetworkSinkWorkloadSimulationConfiguration networkSinkWorkloadSimulation
        = {"network_sink_workload_simulation", "Benchmarking: simulate origins, chunks, and out-of-orderness in network sinks"};

    /// Total memory budget in bytes shared by the global buffer pool. The buffer manager splits it into an unpooled
    /// share (see unpooled_memory_fraction) and a pooled share; the pooled share is divided into operator buffers.
    UIntOption totalMemoryInBytes
        = {"total_memory_in_bytes",
           "2684354560",
           "Total memory budget in bytes for the global buffer pool (pooled + unpooled).",
           {std::make_shared<NumberValidation>(), std::make_shared<NonZeroValidation>()}};

    /// Share (0.0-1.0) of total_memory_in_bytes reserved for unpooled (variable-sized) buffers, used by operator state
    /// (hash maps, paged vectors, var-sized data). On breach, the requesting query fails with CannotAllocateBuffer
    /// instead of the worker running out of physical memory.
    FloatOption unpooledMemoryFraction
        = {"unpooled_memory_fraction",
           "0.9",
           "Fraction (0.0-1.0) of total memory reserved for unpooled buffers.",
           {std::make_shared<FloatValidation>(0, 1)}};

    /// Byte alignment of every pooled and unpooled buffer. Must be a power of two and at most the page size;
    /// the default is a cache line (64 B).
    UIntOption bufferAlignmentInBytes
        = {"buffer_alignment_in_bytes",
           "64",
           "Byte alignment of every buffer (power of two, <= page size).",
           {std::make_shared<PowerOfTwoValidation>()}};

    /// Indicates how many buffers a single data source can allocate. This property controls the backpressure mechanism as a data source that can't allocate new records can't ingest more data.
    UIntOption defaultMaxInflightBuffers
        = {"default_max_inflight_buffers",
           "64",
           "Number of buffers a source can have inflight before blocking. May be overwritten by a source-specific configuration (see "
           "SourceDescriptor).",
           {std::make_shared<NumberValidation>()}};

    EnumOption<DumpMode::Options> dumpQueryCompilationIR
        = {"dump_compilation_result",
           DumpMode::Options::NONE,
           fmt::format("If and where to dump query compilation results: {}", enumPipeList<DumpMode::Options>())};

    BoolOption dumpGraph = {"dump_graph", "false", "If to dump graph of the compilation results"};

    BoolOption tracingEnabled = {"tracing_enabled", "false", "enable buffer latency tracing"};

private:
    std::vector<BaseOption*> getOptions() override
    {
        return {
            &queryEngine,
            &defaultQueryExecution,
            &defaultQueryOptimization,
            &network,
            &networkSinkWorkloadSimulation,
            &totalMemoryInBytes,
            &unpooledMemoryFraction,
            &bufferAlignmentInBytes,
            &defaultMaxInflightBuffers,
            &dumpQueryCompilationIR,
            &dumpGraph,
            &tracingEnabled};
    }
};
}
