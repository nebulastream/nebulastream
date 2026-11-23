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

#include <OperatorConfiguration.hpp>

#include <cstdint>
#include <expected>
#include <map>
#include <string>
#include <string_view>
#include <vector>
#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigParsing.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Variant.hpp>
#include <fmt/format.h>
#include <BloomFilterConfiguration.hpp>
#include <ErrorHandling.hpp>
#include <SliceCacheConfiguration.hpp>

namespace NES
{

namespace
{

/// A positive count or size in bytes.
ConfigField<uint64_t> positive(std::string_view name, std::string description, const uint64_t defaultValue)
{
    return ConfigField<uint64_t>{
        Identifier::parse(std::string{name}),
        std::move(description),
        [name = std::string{name}](const ConfigLiteral& literal)
        {
            return tryGetOr<int64_t>(literal, expectedType<uint64_t>())
                .and_then(narrowConfigValue<int64_t, uint64_t>)
                .and_then(
                    [&name](const uint64_t value) -> std::expected<uint64_t, Exception>
                    {
                        if (value == 0)
                        {
                            return std::unexpected{InvalidConfigParameter("{} must not be zero", name)};
                        }
                        return value;
                    });
        },
        defaultValue};
}

/// The fields of a hash map's state (and its slice cache). Each operator has its own: a config value belongs to its field.
struct StateFields
{
    ConfigField<uint64_t> numberOfBuckets;
    ConfigField<uint64_t> pageSize;
    ConfigField<bool> enableSliceCache;
    ConfigField<uint64_t> sliceCacheEntries;

    static StateFields create()
    {
        return StateFields{
            .numberOfBuckets = positive(
                "number_of_buckets",
                "Number of buckets in a hash map. Fixed when the query is compiled and never grown: the hash maps do not rehash, so "
                "too few lengthen the chains, while too many cost a chain pointer per hash map, worker thread and slice.",
                1024),
            .pageSize = positive("page_size", "Size in bytes of the pages that hold the entries or stored rows.", 1024),
            .enableSliceCache = ConfigField<
                bool>{Identifier::parse("enable_slice_cache"), "Caches the slices each worker thread accesses. Unless it misbehaves, it should not be necessary to disable it.", true},
            .sliceCacheEntries = positive("number_of_entries", "Number of slices the slice cache holds.", 10)};
    }

    [[nodiscard]] Schema<QualifiedErasedConfigField, Ordered> sliceCacheSchema() const
    {
        return createConfigSchema(Identifier::parse("slice_cache"), enableSliceCache, sliceCacheEntries);
    }

    [[nodiscard]] SliceCacheConfiguration sliceCache(const InstantiatedConfig& config) const
    {
        return {config.get(enableSliceCache), config.get(sliceCacheEntries)};
    }
};

/// NOLINTBEGIN(bugprone-throwing-static-initialization,cert-err58-cpp)
const StateFields AGGREGATION = StateFields::create();
const StateFields JOIN = StateFields::create();

/// NOLINTEND(bugprone-throwing-static-initialization,cert-err58-cpp)

/// The options of the slice cache and the hash map, relative to the operator's schema.
std::map<std::string, std::string>
stateOptions(const uint64_t numberOfBuckets, const uint64_t pageSize, const SliceCacheConfiguration& sliceCache)
{
    return {
        {"number_of_buckets", fmt::format("{}", numberOfBuckets)},
        {"page_size", fmt::format("{}", pageSize)},
        {"slice_cache.enable_slice_cache", fmt::format("{}", sliceCache.enableSliceCache)},
        {"slice_cache.number_of_entries", fmt::format("{}", sliceCache.numberOfEntries)}};
}

/// The configuration T (whose schema is named `root`) from a plan's options, as the command line would pass them.
template <typename T>
T fromPlanOptions(const std::string_view root, const std::map<std::string, std::string>& options)
{
    std::vector<std::string> arguments;
    arguments.reserve(options.size());
    for (const auto& [option, value] : options)
    {
        arguments.push_back(fmt::format("--{}.{}={}", root, option, value));
    }
    auto resolved = resolveConfiguration<T>(parseCommandLineConfig(arguments));
    if (not resolved)
    {
        throw InvalidConfigParameter("invalid {} options in the plan: {}", root, resolved.error());
    }
    return std::move(resolved).value();
}

}

Schema<QualifiedErasedConfigField, Ordered> WindowAggregationConfiguration::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("window_aggregation"), AGGREGATION.numberOfBuckets, AGGREGATION.pageSize, AGGREGATION.sliceCacheSchema());
}

WindowAggregationConfiguration WindowAggregationConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {config.get(AGGREGATION.numberOfBuckets), config.get(AGGREGATION.pageSize), AGGREGATION.sliceCache(config)};
}

std::map<std::string, std::string> WindowAggregationConfiguration::toOptions() const
{
    return stateOptions(numberOfBuckets, pageSize, sliceCache);
}

WindowAggregationConfiguration WindowAggregationConfiguration::fromOptions(const std::map<std::string, std::string>& options)
{
    return fromPlanOptions<WindowAggregationConfiguration>("window_aggregation", options);
}

Schema<QualifiedErasedConfigField, Ordered> WindowJoinConfiguration::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("window_join"),
        JOIN.numberOfBuckets,
        JOIN.pageSize,
        JOIN.sliceCacheSchema(),
        BloomFilterConfiguration::getConfigSchema());
}

WindowJoinConfiguration WindowJoinConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {
        config.get(JOIN.numberOfBuckets), config.get(JOIN.pageSize), JOIN.sliceCache(config), BloomFilterConfiguration::fromConfig(config)};
}

std::map<std::string, std::string> WindowJoinConfiguration::toOptions() const
{
    auto options = stateOptions(numberOfBuckets, pageSize, sliceCache);
    options.emplace("bloom_filter.enable_bloom_filter", fmt::format("{}", bloomFilter.enableBloomFilter));
    options.emplace("bloom_filter.bloom_filter_false_positive_rate", fmt::format("{}", bloomFilter.falsePositiveRate));
    options.emplace("bloom_filter.expected_entries", fmt::format("{}", bloomFilter.expectedEntries));
    return options;
}

WindowJoinConfiguration WindowJoinConfiguration::fromOptions(const std::map<std::string, std::string>& options)
{
    return fromPlanOptions<WindowJoinConfiguration>("window_join", options);
}

Schema<QualifiedErasedConfigField, Ordered> OperatorConfiguration::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("operators"), WindowAggregationConfiguration::getConfigSchema(), WindowJoinConfiguration::getConfigSchema());
}

OperatorConfiguration OperatorConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {WindowAggregationConfiguration::fromConfig(config), WindowJoinConfiguration::fromConfig(config)};
}

}
