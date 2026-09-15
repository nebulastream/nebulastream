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

#include <CatalogBridge.hpp>

#include <cstddef>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Overloaded.hpp>
#include <Util/Reflection.hpp>
#include <rfl/json/write.hpp>
#include <Catalog.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <Model.hpp>
#include <NetworkTopology.hpp>

#include <nes-coordinator-bridge/catalog.h>
#include <CatalogConfig.hpp>

namespace NES
{
CatalogBridge::CatalogBridge(const Bridge::PlanningTransaction& ctx) : ctx{ctx}
{
}

std::unordered_set<SourceDescriptor> CatalogBridge::resolveSource(const Identifier& name) const
{
    const auto sqlName = name.getOriginalString();
    const auto [sourceName, schemaJson, sources] = Bridge::resolve_source(ctx, rust::Str{sqlName.data(), sqlName.size()});
    const auto logicalSourceName = Identifier::parse(std::string{sourceName});
    const auto schema = CatalogConfig::fromJson<Schema<UnqualifiedUnboundField, Ordered>>(std::string{schemaJson});

    std::unordered_set<SourceDescriptor> result;
    for (const auto& source : sources)
    {
        auto options = CatalogConfig::fromJson<CatalogConfig::ResolvedSourceOptions>(std::string{source.source_config_json});
        auto formatter = CatalogConfig::fromJson<InputFormatterDescriptor>(std::string{source.parser_config_json});
        result.emplace(unwrapOrThrow(
            PhysicalSourceBuilder{
                GeneralSourceConfig{.host = Host{std::string{source.host_addr}}, .maxInflightBuffers = options.maxInflightBuffers},
                std::move(options.pluginConfig),
                std::move(formatter)}
                .build(PhysicalSourceId{source.id}, schema, logicalSourceName)));
    }
    return result;
}

SourceDescriptor CatalogBridge::createAnonymousSource(
    const ConnectorKind kind,
    Schema<UnqualifiedUnboundField, Ordered> schema,
    GeneralSourceConfig generalConfig,
    PluginSourceConfiguration pluginConfig,
    InputFormatterDescriptor formatter)
{
    CatalogConfig::ResolvedSourceOptions sourceOptions{
        .maxInflightBuffers = generalConfig.maxInflightBuffers, .pluginConfig = std::move(pluginConfig)};

    const auto sourceType = sourceOptions.pluginConfig.getType().getOriginalString();
    const auto [id, hostAddr] = Bridge::create_anonymous_source(
        ctx,
        kind == ConnectorKind::Internal,
        rust::Str{sourceType.data(), sourceType.size()},
        rfl::json::write(*ReflectionContext{}.reflect(sourceOptions)),
        rfl::json::write(*ReflectionContext{}.reflect(formatter)),
        generalConfig.host.getRawValue());
    generalConfig.host = Host{std::string{hostAddr}};

    return unwrapOrThrow(
        PhysicalSourceBuilder{std::move(generalConfig), std::move(sourceOptions.pluginConfig), std::move(formatter)}.build(
            PhysicalSourceId{id}, std::move(schema)));
}

SinkDescriptor CatalogBridge::getSinkDescriptor(const Identifier& sinkName) const
{
    const auto sqlName = sinkName.getOriginalString();
    const auto [id, name, hostAddr, schemaJson, configJson] = Bridge::get_sink_descriptor(ctx, rust::Str{sqlName.data(), sqlName.size()});

    auto options = CatalogConfig::fromJson<CatalogConfig::ResolvedSinkOptions>(std::string{configJson});
    return SinkDescriptor::createNamed(
        SinkId{id},
        Identifier::parse(std::string{name}),
        CatalogConfig::fromJson<Schema<UnqualifiedUnboundField, Ordered>>(std::string{schemaJson}),
        GeneralSinkConfig{
            .host = Host{std::string{hostAddr}},
            .addTimestamp = options.addTimestamp,
            .backpressureUpperThreshold = options.backpressureUpperThreshold,
            .backpressureLowerThreshold = options.backpressureLowerThreshold},
        std::move(options.pluginConfig),
        std::move(options.outputFormatter));
}

SinkDescriptor CatalogBridge::createAnonymousSink(
    const ConnectorKind kind,
    AnonymousSinkSchema schema,
    GeneralSinkConfig generalConfig,
    PluginSinkConfiguration pluginConfig,
    OutputFormatterDescriptor formatter)
{
    CatalogConfig::ResolvedSinkOptions sinkOptions{
        .addTimestamp = generalConfig.addTimestamp,
        .backpressureUpperThreshold = generalConfig.backpressureUpperThreshold,
        .backpressureLowerThreshold = generalConfig.backpressureLowerThreshold,
        .pluginConfig = std::move(pluginConfig),
        .outputFormatter = std::move(formatter)};

    /// A schema-less anonymous sink (for example INTO Void() with no target schema) is stored with a null schema.
    /// Its schema is inferred later from the query output at the sink operator.
    const auto schemaJson = std::visit(
        Overloaded{
            [](std::monostate) { return std::string{"null"}; },
            [](const auto& fields) { return rfl::json::write(*ReflectionContext{}.reflect(*fields)); }},
        schema);

    const auto sinkType = sinkOptions.pluginConfig.getType().getOriginalString();
    const auto [id, hostAddr] = Bridge::create_anonymous_sink(
        ctx,
        kind == ConnectorKind::Internal,
        rust::Str{sinkType.data(), sinkType.size()},
        schemaJson,
        rfl::json::write(*ReflectionContext{}.reflect(sinkOptions)),
        generalConfig.host.getRawValue());
    generalConfig.host = Host{std::string{hostAddr}};

    return SinkDescriptor::createAnonymous(
        SinkId{id},
        std::move(schema),
        std::move(generalConfig),
        std::move(sinkOptions.pluginConfig),
        std::move(sinkOptions.outputFormatter));
}

PlacementTopology CatalogBridge::getPlacementTopology() const
{
    const auto [records, links] = Bridge::get_placement_topology(ctx);
    std::vector<Host> nodes;
    std::unordered_map<Host, WorkerInfo> workers;
    nodes.reserve(records.size());
    workers.reserve(records.size());
    for (const auto& [hostAddr, dataAddr, freeOperators] : records)
    {
        const auto& host = nodes.emplace_back(std::string{hostAddr});
        const Capacity capacity
            = freeOperators < 0 ? Capacity{CapacityKind::Unlimited{}} : Capacity{CapacityKind::Limited{static_cast<size_t>(freeOperators)}};
        workers.emplace(host, WorkerInfo{.dataAddress = std::string{dataAddr}, .freeCapacity = capacity});
    }
    std::vector<std::pair<Host, Host>> edges;
    edges.reserve(links.size());
    for (const auto& [source, target] : links)
    {
        edges.emplace_back(Host{std::string{source}}, Host{std::string{target}});
    }
    return {.graph = NetworkTopology::create(nodes, edges), .workers = std::move(workers)};
}

RegisteredModel CatalogBridge::getModel(const std::string_view name) const
{
    const auto modelJson = Bridge::get_ml_model(ctx, rust::Str{name.data(), name.size()});
    /// The catalog sends the model as one JSON object with the keys of the reflected model type.
    return CatalogConfig::fromJson<RegisteredModel>(std::string{modelJson});
}

bool CatalogBridge::containsQuery(const Identifier& name) const
{
    const auto sqlName = name.getOriginalString();
    return Bridge::contains_query(ctx, rust::Str{sqlName.data(), sqlName.size()});
}

}
