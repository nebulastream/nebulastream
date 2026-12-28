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

#include <Placement/QueryDecomposition.hpp>

#include <algorithm>
#include <any>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigResolution.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/NetworkSink.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/NetworkSource.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Traits/OutputOriginIdsTrait.hpp>
#include <Traits/PlacementTrait.hpp>
#include <Util/Any.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Pointers.hpp>
#include <Util/UUID.hpp>
#include <magic_enum/magic_enum.hpp>
#include <Catalog.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <NetworkTopology.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>

namespace NES
{

namespace
{
struct DecompositionContext
{
    std::unordered_map<Host, std::vector<LogicalPlan>> plansByNode;
    /// NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members) deliberate const-ref in local helper struct
    const QueryOptimizerNetworkConfiguration& config;
    std::shared_ptr<Catalog> catalog;
    /// NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members) deliberate const-ref in local helper struct
    const PlacementTopology& topology;

    void addPlanToNode(LogicalOperator op, const Host& nodeId)
    {
        plansByNode[nodeId].emplace_back(INVALID_QUERY_ID, std::vector{std::move(op)});
    }
};

struct NetworkChannel
{
    ChannelId id{ChannelId::INVALID};
    LogicalOperator upstreamOp;
    Host upstreamNode;
    Host downstreamNode;
};

using Bridge = std::pair<LogicalOperator, LogicalOperator>;

Bridge connect(const DecompositionContext& context, const NetworkChannel& channel)
{
    /// Look up connection (data-plane) addresses for the upstream and downstream nodes.
    /// Network sources/sinks use the data-plane address for actual data transfer,
    /// while the Host (gRPC address) is only used for management.
    const auto& downstreamData = context.topology.workers.at(channel.downstreamNode).dataAddress;
    const auto& upstreamData = context.topology.workers.at(channel.upstreamNode).dataAddress;

    auto sourceConfigValues = std::vector<LiteralConfigValue>{
        {QualifiedIdentifier::create(Identifier::parse("channel")), channel.id.getRawValue()},
        {QualifiedIdentifier::create(Identifier::parse("bind")), downstreamData}};
    if (context.config.receiverQueueSize.has_value())
    {
        sourceConfigValues.emplace_back(
            QualifiedIdentifier::create(Identifier::parse("receiver_queue_size")), static_cast<int64_t>(*context.config.receiverQueueSize));
    }
    const auto memoryLayout = channel.upstreamOp.getTraitSet().get<MemoryLayoutTypeTrait>();
    const auto memoryLayoutName = std::string{magic_enum::enum_name(memoryLayout->memoryLayout)};
    if (context.config.codecs.has_value())
    {
        sourceConfigValues.emplace_back(QualifiedIdentifier::create(Identifier::parse("codecs")), *context.config.codecs);
        sourceConfigValues.emplace_back(QualifiedIdentifier::create(Identifier::parse("memory_layout")), memoryLayoutName);
    }

    const auto sourceConfig = Schema<LiteralConfigValue, Ordered>{std::move(sourceConfigValues)};
    auto resolvedSourceConfig = toExpected(resolveConfig(sourceConfig, NetworkSource::getConfigSchema()));
    if (not resolvedSourceConfig.has_value())
    {
        throw InvalidConfigParameter("{}", resolvedSourceConfig.error());
    }
    auto networkSourceConfig = unwrapOrThrow(NetworkSourceConfig::fromConfig(InstantiatedConfig{std::move(resolvedSourceConfig).value()}));
    auto inputFormatterConfig = InputFormatterDescriptor{Identifier::parse("NATIVE"), ExplicitAny{std::any{std::monostate{}}}};

    /// Pass memory layout into NetworkSink config. Network transmits native tuple buffers, so it needs to know the layout of them.
    auto sinkConfigValues = std::vector<LiteralConfigValue>{
        {QualifiedIdentifier::create(Identifier::parse("channel")), channel.id.getRawValue()},
        {QualifiedIdentifier::create(Identifier::parse("bind")), upstreamData},
        {QualifiedIdentifier::create(Identifier::parse("data_endpoint")), downstreamData},
        {QualifiedIdentifier::create(Identifier::parse("memory_layout")), memoryLayoutName}};

    /// Sink and source must agree on layout and codecs, as the source decodes what the sink encoded.
    if (context.config.codecs.has_value())
    {
        sinkConfigValues.emplace_back(QualifiedIdentifier::create(Identifier::parse("codecs")), *context.config.codecs);
    }

    if (context.config.maxPendingAcks.has_value())
    {
        sinkConfigValues.emplace_back(
            QualifiedIdentifier::create(Identifier::parse("max_pending_acks")), static_cast<int64_t>(*context.config.maxPendingAcks));
    }
    if (context.config.senderQueueSize.has_value())
    {
        sinkConfigValues.emplace_back(
            QualifiedIdentifier::create(Identifier::parse("sender_queue_size")), static_cast<int64_t>(*context.config.senderQueueSize));
    }
    const auto sinkConfig = Schema<LiteralConfigValue, Ordered>{std::move(sinkConfigValues)};

    /// The backpressure thresholds are general sink settings, applied directly to the descriptor.
    GeneralSinkConfig generalSinkConfig{.host = channel.upstreamNode};
    if (context.config.backpressureUpperThreshold.has_value())
    {
        generalSinkConfig.backpressureUpperThreshold = *context.config.backpressureUpperThreshold;
    }
    if (context.config.backpressureLowerThreshold.has_value())
    {
        generalSinkConfig.backpressureLowerThreshold = *context.config.backpressureLowerThreshold;
    }
    auto resolvedSinkConfig = toExpected(resolveConfig(sinkConfig, NetworkSink::getConfigSchema()));
    if (not resolvedSinkConfig.has_value())
    {
        throw InvalidConfigParameter("{}", resolvedSinkConfig.error());
    }
    auto networkSinkConfig = unwrapOrThrow(NetworkSinkConfig::fromConfig(InstantiatedConfig{std::move(resolvedSinkConfig).value()}));

    auto orderedUpstreamSchema = channel.upstreamOp->getTraitSet().get<FieldOrderingTrait>()->getOrderedFields();
    const auto networkSourceDescriptor = context.catalog->createAnonymousSource(
        ConnectorKind::Internal,
        orderedUpstreamSchema,
        GeneralSourceConfig{.host = channel.downstreamNode, .maxInflightBuffers = std::nullopt},
        PluginSourceConfiguration{Identifier::parse("Network"), ExplicitAny{std::any{std::move(networkSourceConfig)}}},
        std::move(inputFormatterConfig));

    auto networkSinkDescriptor = context.catalog->createAnonymousSink(
        ConnectorKind::Internal,
        std::make_shared<const Schema<UnqualifiedUnboundField, Ordered>>(orderedUpstreamSchema),
        std::move(generalSinkConfig),
        PluginSinkConfiguration{Identifier::parse("Network"), ExplicitAny{std::any{std::move(networkSinkConfig)}}},
        OutputFormatterDescriptor::native());

    auto outputOriginIds = channel.upstreamOp.getTraitSet().get<OutputOriginIdsTrait>();
    const auto ts = channel.upstreamOp.getTraitSet()
        | std::views::filter([](const auto& trait) { return trait.getTypeInfo() != typeid(PlacementTrait); }) | std::ranges::to<TraitSet>();
    auto upstreamTs = ts;
    auto downstreamTs = ts;

    upstreamTs.insert(PlacementTrait{channel.upstreamNode});
    downstreamTs.insert(PlacementTrait{channel.downstreamNode});

    return Bridge{
        SourceDescriptorLogicalOperator::create(networkSourceDescriptor)->withTraitSet(downstreamTs),
        SinkLogicalOperator::create(channel.upstreamOp, networkSinkDescriptor)->withTraitSet(upstreamTs).withInferredSchema()};
}

LogicalOperator createNetworkChannel(DecompositionContext& context, const LogicalOperator& op, const Host& startNode, const Host& endNode)
{
    /// Ask the topology for the shortest path of nodes that connects upstream and downstream
    const auto path = context.topology.graph.getPath(startNode, endNode);
    if (path.empty())
    {
        throw PlacementFailure("No path from {} to {} found", startNode, endNode);
    }
    INVARIANT(path.size() >= 2, "Path from {} to {} must contain at least 2 nodes", startNode, endNode);

    LogicalOperator currentOp = op;
    for (size_t i = 0; i < path.size() - 1; ++i)
    {
        const auto& upstreamNode = path.at(i);
        const auto& downstreamNode = path.at(i + 1);

        auto [networkSource, networkSink] = connect(
            context,
            NetworkChannel{
                .id = ChannelId(generateUUID()), .upstreamOp = currentOp, .upstreamNode = upstreamNode, .downstreamNode = downstreamNode});

        context.addPlanToNode(std::move(networkSink), upstreamNode);
        currentOp = networkSource;
    }

    return currentOp;
}

LogicalOperator decomposePlanRecursive(DecompositionContext& context, const LogicalOperator& op);

Host getPlacementFor(const LogicalOperator& op)
{
    auto placementTrait = op.getTraitSet().get<PlacementTrait>();
    return placementTrait->onNode;
}

LogicalOperator assignOperator(DecompositionContext& context, const LogicalOperator& op, const LogicalOperator& child)
{
    auto assignedChild = decomposePlanRecursive(context, child);

    const auto opNode = getPlacementFor(op);
    const auto childNode = getPlacementFor(child);

    if (opNode == childNode)
    {
        return assignedChild;
    }
    return createNetworkChannel(context, assignedChild, childNode, opNode);
}

LogicalOperator decomposePlanRecursive(DecompositionContext& context, const LogicalOperator& op)
{
    std::vector<LogicalOperator> assignedChildren;
    assignedChildren.reserve(op.getChildren().size());

    for (const auto& child : op.getChildren())
    {
        assignedChildren.emplace_back(assignOperator(context, op, child));
    }

    return op.withChildren({std::move(assignedChildren)});
}
}

QueryDecomposer::QueryDecomposer(
    std::shared_ptr<Catalog> catalog,
    std::reference_wrapper<const PlacementTopology> placementTopology,
    QueryOptimizerNetworkConfiguration networkConfiguration)
    : catalog{std::move(catalog)}, placementTopology{placementTopology}, networkConfiguration{std::move(networkConfiguration)}
{
}

std::unordered_map<Host, std::vector<LogicalPlan>> QueryDecomposer::decompose(const LogicalPlan& placedPlan) const
{
    PRECONDITION(placedPlan.getRootOperators().size() == 1, "BUG: query decomposition requires a single root operator");
    PRECONDITION(
        std::ranges::all_of(
            BFSRange(placedPlan.getRootOperators().front()), [](const auto& op) { return hasTrait<PlacementTrait>(op.getTraitSet()); }),
        "BUG: query decomposition requires placement of all operators");

    DecompositionContext context{
        .plansByNode = {}, .config = networkConfiguration, .catalog = catalog, .topology = placementTopology.get()};

    auto root = decomposePlanRecursive(context, placedPlan.getRootOperators().front()).withInferredSchema();
    context.addPlanToNode(root, getPlacementFor(root));

    for (const auto& [node, plans] : context.plansByNode)
    {
        for (const auto& plan : plans)
        {
            NES_DEBUG("Plan fragment on node [{}]: {}", node, plan);
        }
    }

    return context.plansByNode;
}

}
