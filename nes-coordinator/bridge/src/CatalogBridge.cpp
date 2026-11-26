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
#include <iterator>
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
#include <SQLQueryParser/StatementBinder.hpp>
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
#include <SqlPlanner.hpp>

namespace NES
{
std::unordered_set<SourceDescriptor> CatalogBridge::resolveSource(const Identifier& name) const
{
    const auto sqlName = name.getOriginalString();
    auto descriptors = CatalogConfig::fromJson<std::vector<SourceDescriptor>>(
        std::string{Bridge::resolve_source(cx, rust::Str{sqlName.data(), sqlName.size()})});
    return {std::make_move_iterator(descriptors.begin()), std::make_move_iterator(descriptors.end())};
}

std::vector<LogicalOperator> CatalogBridge::getQuerySources(const Identifier& name) const
{
    const auto sqlName = name.getOriginalString();
    const auto statements = Bridge::get_query_sources(cx, rust::Str{sqlName.data(), sqlName.size()});
    const StatementBinder binder{hostConfigDefaults(defaultHost)};
    std::vector<LogicalOperator> fragments;
    fragments.reserve(statements.size());
    for (const auto& sql : statements)
    {
        const auto statement = unwrapOrThrow(binder.parseAndBindSingle(std::string_view{sql.data(), sql.size()}));
        fragments.push_back(std::get<CreateQuerySourceStatement>(statement).fragment);
    }
    return fragments;
}

SourceDescriptor CatalogBridge::createAnonymousSource(
    const ConnectorKind kind,
    Schema<UnqualifiedUnboundField, Ordered> schema,
    GeneralSourceConfig generalConfig,
    PluginSourceConfiguration pluginConfig,
    InputFormatterDescriptor formatter)
{
    CatalogConfig::ResolvedSourceOptions sourceOptions{
        .maxInflightBuffers = generalConfig.maxInflightBuffers, .pluginSourceConfig = std::move(pluginConfig)};

    const auto sourceType = sourceOptions.pluginSourceConfig.getType().getOriginalString();
    const auto [id, hostAddr] = Bridge::create_anonymous_source(
        cx,
        kind == ConnectorKind::Internal,
        rust::Str{sourceType.data(), sourceType.size()},
        rfl::json::write(*ReflectionContext{}.reflect(sourceOptions)),
        rfl::json::write(*ReflectionContext{}.reflect(formatter)),
        generalConfig.host.getRawValue());
    generalConfig.host = Host{std::string{hostAddr}};

    return unwrapOrThrow(
        PhysicalSourceBuilder{std::move(generalConfig), std::move(sourceOptions.pluginSourceConfig), std::move(formatter)}.build(
            PhysicalSourceId{id}, std::move(schema)));
}

SinkDescriptor CatalogBridge::getSinkDescriptor(const Identifier& sinkName) const
{
    const auto sqlName = sinkName.getOriginalString();
    return CatalogConfig::fromJson<SinkDescriptor>(std::string{Bridge::get_sink_descriptor(cx, rust::Str{sqlName.data(), sqlName.size()})});
}

SinkDescriptor CatalogBridge::createAnonymousSink(
    const ConnectorKind kind,
    AnonymousSinkSchema schema,
    GeneralSinkConfig generalConfig,
    PluginSinkConfiguration pluginConfig,
    OutputFormatterDescriptor formatter)
{
    auto sinkOptions = CatalogConfig::ResolvedSinkOptions::create(generalConfig, std::move(pluginConfig), std::move(formatter));

    /// The catalog stores a null schema for an anonymous sink without one, for example `INTO Void()` with no target schema.
    /// The sink operator infers its schema later from the output of the query.
    const auto schemaJson = std::visit(
        Overloaded{
            [](std::monostate) { return std::string{"null"}; },
            [](const auto& fields) { return rfl::json::write(*ReflectionContext{}.reflect(*fields)); }},
        schema);

    const auto sinkType = sinkOptions.pluginSinkConfig.getType().getOriginalString();
    const auto [id, hostAddr] = Bridge::create_anonymous_sink(
        cx,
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
        std::move(sinkOptions.pluginSinkConfig),
        std::move(sinkOptions.outputFormatterDescriptor));
}

PlacementTopology CatalogBridge::getPlacementTopology() const
{
    const auto [records, links] = Bridge::get_placement_topology(cx);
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
        edges.emplace_back(std::string{source}, std::string{target});
    }
    return {.graph = NetworkTopology::create(nodes, edges), .workers = std::move(workers)};
}

RegisteredModel CatalogBridge::getModel(const std::string_view name) const
{
    const auto modelJson = Bridge::get_ml_model(cx, rust::Str{name.data(), name.size()});
    /// The catalog sends the model as one JSON object with the keys of the reflected model type.
    return CatalogConfig::fromJson<RegisteredModel>(std::string{modelJson});
}

bool CatalogBridge::containsQuery(const Identifier& name) const
{
    const auto sqlName = name.getOriginalString();
    return Bridge::contains_query(cx, rust::Str{sqlName.data(), sqlName.size()});
}

}
