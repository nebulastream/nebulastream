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

#include <Sources/SourceDescriptor.hpp>

#include <cstddef>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <variant>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/LogicalSource.hpp>
#include <Util/Any.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <Util/Strings.hpp>
#include <fmt/format.h>
#include <rfl/Generic.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <SourceConfigRegistry.hpp>

namespace NES
{

SourceDescriptor::SourceDescriptor(
    const PhysicalSourceId physicalSourceId,
    Schema<UnqualifiedUnboundField, Ordered> schema,
    Host host,
    const std::optional<size_t> maxInflightBuffers,
    const SourceBoundedness boundedness,
    const bool refreshable,
    PluginSourceConfiguration pluginData,
    InputFormatterDescriptor inputFormatterDescriptor,
    std::optional<Identifier> logicalSourceName)
    : physicalSourceId(physicalSourceId)
    , schema(std::move(schema))
    , host(std::move(host))
    , maxInflightBuffers(maxInflightBuffers)
    , boundedness(boundedness)
    , refreshable(refreshable)
    , pluginSourceConfig(std::move(pluginData))
    , inputFormatterDescriptor(std::move(inputFormatterDescriptor))
    , logicalSourceName(std::move(logicalSourceName))
{
}

const Schema<UnqualifiedUnboundField, Ordered>& SourceDescriptor::getSchema() const
{
    return schema;
}

const Identifier& SourceDescriptor::getSourceType() const
{
    return pluginSourceConfig.getType();
}

SourceBoundedness SourceDescriptor::getBoundedness() const
{
    return boundedness;
}

bool SourceDescriptor::isRefreshable() const
{
    return refreshable;
}

InputFormatterDescriptor SourceDescriptor::getInputFormatterDescriptor() const
{
    return inputFormatterDescriptor;
}

const Identifier& SourceDescriptor::getInputFormatType() const
{
    return inputFormatterDescriptor.getInputFormatterType();
}

Host SourceDescriptor::getHost() const
{
    return host;
}

std::optional<size_t> SourceDescriptor::getMaxInflightBuffers() const
{
    return maxInflightBuffers;
}

const ExplicitAny& SourceDescriptor::getPluginData() const
{
    return pluginSourceConfig.getPluginData();
}

PhysicalSourceId SourceDescriptor::getPhysicalSourceId() const
{
    return physicalSourceId;
}

std::weak_ordering operator<=>(const SourceDescriptor& lhs, const SourceDescriptor& rhs)
{
    return lhs.physicalSourceId <=> rhs.physicalSourceId;
}

std::string SourceDescriptor::explain(ExplainVerbosity verbosity) const
{
    std::stringstream stringstream;
    if (verbosity == ExplainVerbosity::Debug)
    {
        stringstream << *this;
    }
    else if (verbosity == ExplainVerbosity::Short)
    {
        stringstream << logicalSourceName.transform([](const auto& name) { return fmt::format("{}", name); })
                            .value_or(fmt::format("{}", getSourceType()));
    }
    return stringstream.str();
}

std::ostream& operator<<(std::ostream& out, const SourceDescriptor& descriptor)
{
    return out << fmt::format(
               "SourceDescriptor(sourceId: {}, sourceType: {}, logicalSource:{}, host: {}, inputFormatterDescriptor: {})",
               descriptor.getPhysicalSourceId(),
               descriptor.getSourceType(),
               descriptor.logicalSourceName,
               descriptor.getHost(),
               descriptor.getInputFormatterDescriptor());
}

const std::optional<Identifier>& SourceDescriptor::getLogicalSourceName() const
{
    return logicalSourceName;
}

Reflected Reflector<PluginSourceConfiguration>::operator()(const PluginSourceConfiguration& config, const ReflectionContext& context) const
{
    const auto entry = SourceConfigRegistry::instance().find(config.getType().asCanonicalString());
    PRECONDITION(entry.has_value(), "Unknown source type: {}", config.getType());

    const detail::ReflectedPluginSourceConfiguration pluginSourceConfig{
        .type = config.getType(), .pluginData = entry->reflect(config.getPluginData(), context)};

    return context.reflect(pluginSourceConfig);
}

PluginSourceConfiguration Unreflector<PluginSourceConfiguration>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto [type, configData] = context.unreflect<detail::ReflectedPluginSourceConfiguration>(rfl);
    const auto entry = SourceConfigRegistry::instance().find(type.asCanonicalString());
    if (not entry.has_value())
    {
        throw CannotDeserialize("Unknown source type {}", type);
    }

    return PluginSourceConfiguration{std::move(type), ExplicitAny{entry->unreflect(configData, context)}};
}

Reflected Reflector<SourceDescriptor>::operator()(const SourceDescriptor& sourceDescriptor, const ReflectionContext& context) const
{
    const detail::ReflectedSourceDescriptor descriptor{
        .physicalSourceId = sourceDescriptor.physicalSourceId,
        .schema = sourceDescriptor.schema,
        .host = sourceDescriptor.host,
        .maxInflightBuffers = sourceDescriptor.maxInflightBuffers,
        .boundedness = sourceDescriptor.boundedness,
        .refreshable = sourceDescriptor.refreshable,
        .pluginSourceConfig = sourceDescriptor.pluginSourceConfig,
        .inputFormatterDescriptor = sourceDescriptor.inputFormatterDescriptor,
        .logicalSourceName = sourceDescriptor.logicalSourceName};

    return context.reflect(descriptor);
}

SourceDescriptor Unreflector<SourceDescriptor>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto reflectedSourceDescriptor = [&]
    {
        const auto* fields = std::get_if<rfl::Generic::Object>(&rfl->variant());
        if (!fields || (fields->count("boundedness") != 0 && fields->count("refreshable") != 0))
        {
            return context.unreflect<detail::ReflectedSourceDescriptor>(rfl);
        }
        auto withDefaults = *fields;
        if (fields->count("boundedness") == 0)
        {
            withDefaults.insert(std::pair{std::string{"boundedness"}, *context.reflect(SourceBoundedness::Unknown)});
        }
        if (fields->count("refreshable") == 0)
        {
            withDefaults.insert(std::pair{std::string{"refreshable"}, *context.reflect(false)});
        }
        return context.unreflect<detail::ReflectedSourceDescriptor>(Reflected{std::move(withDefaults)});
    }();

    return SourceDescriptor{
        PhysicalSourceId{reflectedSourceDescriptor.physicalSourceId},
        std::move(reflectedSourceDescriptor.schema),
        std::move(reflectedSourceDescriptor.host),
        reflectedSourceDescriptor.maxInflightBuffers,
        reflectedSourceDescriptor.boundedness,
        reflectedSourceDescriptor.refreshable,
        std::move(reflectedSourceDescriptor.pluginSourceConfig),
        std::move(reflectedSourceDescriptor.inputFormatterDescriptor),
        std::move(reflectedSourceDescriptor.logicalSourceName)};
}
}
