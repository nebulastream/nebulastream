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

#include <cstddef>
#include <optional>
#include <string>
#include <utility>

#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Reflection.hpp>
#include <rfl/Generic.hpp>
#include <rfl/json/read.hpp>
#include <ErrorHandling.hpp>

/// The catalog stores resolved connector settings. The worker address and declared schema have their own columns.
namespace NES::CatalogConfig
{

struct ResolvedSourceOptions
{
    static ResolvedSourceOptions create(const GeneralSourceConfig& general, PluginSourceConfiguration plugin)
    {
        return {
            .maxInflightBuffers = general.maxInflightBuffers,
            .boundedness = general.boundedness,
            .refreshable = general.refreshable,
            .pluginSourceConfig = std::move(plugin)};
    }

    std::optional<size_t> maxInflightBuffers;
    SourceBoundedness boundedness;
    bool refreshable;
    PluginSourceConfiguration pluginSourceConfig;
};

struct ResolvedSinkOptions
{
    static ResolvedSinkOptions create(const GeneralSinkConfig& general, PluginSinkConfiguration plugin, OutputFormatterDescriptor formatter)
    {
        return {
            .addTimestamp = general.addTimestamp,
            .backpressureUpperThreshold = general.backpressureUpperThreshold,
            .backpressureLowerThreshold = general.backpressureLowerThreshold,
            .pluginSinkConfig = std::move(plugin),
            .outputFormatterDescriptor = std::move(formatter)};
    }

    bool addTimestamp;
    size_t backpressureUpperThreshold;
    size_t backpressureLowerThreshold;
    PluginSinkConfiguration pluginSinkConfig;
    OutputFormatterDescriptor outputFormatterDescriptor;
};

/// Reads a value from JSON.
/// The reflection context is empty, so a type that needs one, such as a logical operator, throws.
template <typename T>
T fromJson(const std::string& json)
{
    auto parsed = rfl::json::read<rfl::Generic>(json);
    if (!parsed)
    {
        throw CannotDeserialize("Failed to parse JSON from the catalog: {}", parsed.error().what());
    }
    return ReflectionContext{}.unreflect<T>(Reflected{*parsed});
}

}
