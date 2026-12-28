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
#include <string>
#include <utility>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/ExecutionMode.hpp>
#include <BloomFilterConfiguration.hpp>
#include <SliceCacheConfiguration.hpp>

namespace NES
{

struct QueryExecutionConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    QueryExecutionConfiguration() = delete;

    QueryExecutionConfiguration(
        ExecutionMode executionMode,
        bool nautilusInlining,
        uint64_t numberOfPartitions,
        uint64_t pageSize,
        uint64_t numberOfRecordsPerKey,
        uint32_t operatorBufferSize,
        bool tupleBufferInlining,
        SliceCacheConfiguration sliceCacheConfiguration,
        BloomFilterConfiguration bloomFilterConfiguration,
        bool nautilusPerf,
        bool nautilusCache,
        std::string nautilusCacheDirectory,
        uint64_t maxWatermarkGapInMs)
        : executionMode(executionMode)
        , nautilusInlining(nautilusInlining)
        , numberOfPartitions(numberOfPartitions)
        , pageSize(pageSize)
        , numberOfRecordsPerKey(numberOfRecordsPerKey)
        , operatorBufferSize(operatorBufferSize)
        , tupleBufferInlining(tupleBufferInlining)
        , sliceCacheConfiguration(sliceCacheConfiguration)
        , bloomFilterConfiguration(bloomFilterConfiguration)
        , nautilusPerf(nautilusPerf)
        , nautilusCache(nautilusCache)
        , nautilusCacheDirectory(std::move(nautilusCacheDirectory))
        , maxWatermarkGapInMs(maxWatermarkGapInMs)
    {
    }

    ExecutionMode executionMode;
    bool nautilusInlining;
    uint64_t numberOfPartitions;
    uint64_t pageSize;
    uint64_t numberOfRecordsPerKey;
    uint32_t operatorBufferSize;
    bool tupleBufferInlining;
    SliceCacheConfiguration sliceCacheConfiguration;
    BloomFilterConfiguration bloomFilterConfiguration;
    /// Compiled pipelines keep frame pointers and write perf jitdump records, so that `perf record -g` + `perf inject --jit` can
    /// walk through and name their frames.
    bool nautilusPerf;
    /// Pipelines with equal code share the compiled code, also across queries.
    bool nautilusCache;
    /// Where the native code of pipelines is stored for other processes. Empty if it is not stored.
    std::string nautilusCacheDirectory;
    /// Window-based operators with several input origins backpressure the sources of input origins that are ahead of the slowest input
    /// origin by more than this gap. 0 disables watermark backpressure.
    uint64_t maxWatermarkGapInMs;

    static QueryExecutionConfiguration fromConfig(const InstantiatedConfig& config);
};

}
