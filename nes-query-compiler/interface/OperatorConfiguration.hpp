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
#include <map>
#include <string>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <BloomFilterConfiguration.hpp>
#include <SliceCacheConfiguration.hpp>

/// The parameters of the physical operators that have some, e.g. the size of a window's hash map. A physical plan carries the
/// complete parameters of each such operator (its options: option name -> value, as config literals), so that a plan
/// behaves the same on every worker and can be tuned by hand. The planner writes them: the defaults here, overridden by the
/// optimizer's configuration (optimizer.operators.<operator>.<option>); the worker reads them back with fromOptions, which
/// validates them against the same schema.
namespace NES
{

/// The state of a window aggregation (its builds and probe): a hash map per slice and worker thread.
struct WindowAggregationConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    WindowAggregationConfiguration() = delete;

    WindowAggregationConfiguration(uint64_t numberOfBuckets, uint64_t pageSize, SliceCacheConfiguration sliceCache)
        : numberOfBuckets(numberOfBuckets), pageSize(pageSize), sliceCache(sliceCache)
    {
    }

    /// Buckets of each hash map, fixed when the query is compiled (the hash maps never rehash).
    uint64_t numberOfBuckets;
    /// Size of the pages that hold the hash map's entries.
    uint64_t pageSize;
    SliceCacheConfiguration sliceCache;

    static WindowAggregationConfiguration fromConfig(const InstantiatedConfig& config);

    /// The options as a plan carries them (relative to the schema, e.g. page_size, slice_cache.enable_slice_cache).
    [[nodiscard]] std::map<std::string, std::string> toOptions() const;
    /// The configuration from a plan's options; fails for an unknown option or an invalid value.
    static WindowAggregationConfiguration fromOptions(const std::map<std::string, std::string>& options);
};

/// The state of a window join (the builds of both sides and the probe): for a hash join, a hash map per side, slice and
/// worker thread, whose rows live on pages; for a nested-loop join, the pages only.
struct WindowJoinConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    WindowJoinConfiguration() = delete;

    WindowJoinConfiguration(
        uint64_t numberOfBuckets, uint64_t pageSize, SliceCacheConfiguration sliceCache, BloomFilterConfiguration bloomFilter)
        : numberOfBuckets(numberOfBuckets), pageSize(pageSize), sliceCache(sliceCache), bloomFilter(bloomFilter)
    {
    }

    /// Buckets of each hash map of a hash join, fixed when the query is compiled (the hash maps never rehash).
    uint64_t numberOfBuckets;
    /// Size of the pages that hold the stored rows; a page must hold one row of each side.
    uint64_t pageSize;
    SliceCacheConfiguration sliceCache;
    /// The in-map bloom filter of a hash join's hash maps.
    BloomFilterConfiguration bloomFilter;

    static WindowJoinConfiguration fromConfig(const InstantiatedConfig& config);

    [[nodiscard]] std::map<std::string, std::string> toOptions() const;
    static WindowJoinConfiguration fromOptions(const std::map<std::string, std::string>& options);
};

/// The parameters of all operators, as the optimizer's configuration holds them (optimizer.operators).
struct OperatorConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    OperatorConfiguration() = delete;

    OperatorConfiguration(WindowAggregationConfiguration windowAggregation, WindowJoinConfiguration windowJoin)
        : windowAggregation(windowAggregation), windowJoin(windowJoin)
    {
    }

    WindowAggregationConfiguration windowAggregation;
    WindowJoinConfiguration windowJoin;

    static OperatorConfiguration fromConfig(const InstantiatedConfig& config);
};

}
