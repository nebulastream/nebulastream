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
#include <stack>
#include <string>
#include <unordered_map>
#include <unordered_set>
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
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/PlanVisitor.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/NetworkSink.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/NetworkSource.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/PlacementTrait.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/Any.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/UUID.hpp>
#include <folly/hash/Hash.h>
#include <Catalog.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <NetworkTopology.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>

namespace NES
{

namespace
{
struct NetworkHopKey
{
    LogicalOperator upstreamOp;
    Host upstreamNode;
    Host downstreamNode;

    bool operator==(const NetworkHopKey&) const = default;
};

struct NetworkHopKeyHash
{
    std::size_t operator()(const NetworkHopKey& key) const noexcept
    {
        return folly::hash::hash_combine(key.upstreamOp, key.upstreamNode, key.downstreamNode);
    }
};

struct DecompositionContext
{
    std::unordered_map<Host, std::vector<LogicalOperator>> rootsByNode;
    std::unordered_map<NetworkHopKey, LogicalOperator, NetworkHopKeyHash> networkSourcesByHop;
    /// NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members) deliberate const-ref in local helper struct
    const QueryOptimizerNetworkConfiguration& config;
    std::shared_ptr<Catalog> catalog;
    /// NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members) deliberate const-ref in local helper struct
    const PlacementTopology& topology;

    void addRootToNode(LogicalOperator root, const Host& nodeId) { rootsByNode[nodeId].emplace_back(std::move(root)); }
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
    const auto sourceConfig = Schema<LiteralConfigValue, Ordered>{std::move(sourceConfigValues)};
    auto resolvedSourceConfig = toExpected(resolveConfig(sourceConfig, NetworkSource::getConfigSchema()));
    if (not resolvedSourceConfig.has_value())
    {
        throw InvalidConfigParameter("{}", resolvedSourceConfig.error());
    }
    auto networkSourceConfig = unwrapOrThrow(NetworkSourceConfig::fromConfig(InstantiatedConfig{std::move(resolvedSourceConfig).value()}));
    auto inputFormatterConfig = InputFormatterDescriptor{Identifier::parse("NATIVE"), ExplicitAny{std::any{std::monostate{}}}};

    auto sinkConfigValues = std::vector<LiteralConfigValue>{
        {QualifiedIdentifier::create(Identifier::parse("channel")), channel.id.getRawValue()},
        {QualifiedIdentifier::create(Identifier::parse("bind")), upstreamData},
        {QualifiedIdentifier::create(Identifier::parse("data_endpoint")), downstreamData}};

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

    const auto ts = channel.upstreamOp.getTraitSet()
        | std::views::filter([](const auto& trait) { return trait.getTypeInfo() != typeid(PlacementTrait); }) | std::ranges::to<TraitSet>();
    auto upstreamTs = ts;
    auto downstreamTs = ts;

    upstreamTs.insert(PlacementTrait{channel.upstreamNode});
    downstreamTs.insert(PlacementTrait{channel.downstreamNode});

    return Bridge{
        SourceDescriptorLogicalOperator::create(networkSourceDescriptor)->withTraitSet(downstreamTs),
        SinkLogicalOperator::create(channel.upstreamOp, networkSinkDescriptor)->withTraitSet(upstreamTs)};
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

        const NetworkHopKey hopKey{.upstreamOp = currentOp, .upstreamNode = upstreamNode, .downstreamNode = downstreamNode};
        if (const auto cached = context.networkSourcesByHop.find(hopKey); cached != context.networkSourcesByHop.end())
        {
            currentOp = cached->second;
            continue;
        }

        auto [networkSource, networkSink] = connect(
            context,
            NetworkChannel{
                .id = ChannelId(generateUUID()), .upstreamOp = currentOp, .upstreamNode = upstreamNode, .downstreamNode = downstreamNode});

        context.addRootToNode(std::move(networkSink), upstreamNode);
        context.networkSourcesByHop.emplace(hopKey, networkSource);
        currentOp = networkSource;
    }

    return currentOp;
}

Host getPlacementFor(const LogicalOperator& op)
{
    auto placementTrait = op.getTraitSet().get<PlacementTrait>();
    return placementTrait->onNode;
}

[[maybe_unused]] bool allOperatorsPlaced(const LogicalPlan& placedPlan)
{
    std::unordered_set<LogicalOperator> visited;
    std::stack<LogicalOperator> toVisit;
    for (const auto& root : placedPlan.getRootOperators())
    {
        toVisit.push(root);
    }
    while (!toVisit.empty())
    {
        auto op = toVisit.top();
        toVisit.pop();
        if (!visited.insert(op).second)
        {
            continue;
        }
        if (!hasTrait<PlacementTrait>(op.getTraitSet()))
        {
            return false;
        }
        for (const auto& child : op.getChildren())
        {
            toVisit.push(child);
        }
    }
    return true;
}

LogicalPlan decomposePlan(DecompositionContext& context, const LogicalPlan& placedPlan)
{
    PlanVisitor<> visitor{
        [&context](const LogicalOperator& op, const std::vector<LogicalOperator>& children) -> PlanVisitor<>::UpResult
        {
            const auto opNode = getPlacementFor(op);
            std::vector<LogicalOperator> assignedChildren;
            assignedChildren.reserve(children.size());
            for (const auto& child : children)
            {
                const auto childNode = getPlacementFor(child);
                assignedChildren.emplace_back(opNode == childNode ? child : createNetworkChannel(context, child, childNode, opNode));
            }
            if (std::ranges::equal(op.getChildren(), assignedChildren))
            {
                return op;
            }
            return op.withChildren(std::move(assignedChildren));
        }};

    return visitor.apply(placedPlan);
}

/// Groups roots placed on the same worker into connected DAG components so roots sharing local operators
/// stay in a single multi-root LogicalPlan while unrelated pass-through fragments remain independent.
std::vector<LogicalPlan> coalesceConnectedRoots(const std::vector<LogicalOperator>& roots)
{
    if (roots.empty())
    {
        return {};
    }
    if (roots.size() == 1)
    {
        return {LogicalPlan{INVALID_QUERY_ID, roots}};
    }

    auto parent = std::views::iota(size_t{0}, roots.size()) | std::ranges::to<std::vector>();

    const auto find = [&parent](size_t idx)
    {
        while (parent.at(idx) != idx)
        {
            parent.at(idx) = parent.at(parent.at(idx));
            idx = parent.at(idx);
        }
        return idx;
    };
    const auto unite = [&parent, &find](size_t lhs, size_t rhs)
    {
        const auto rootLhs = find(lhs);
        const auto rootRhs = find(rhs);
        if (rootLhs != rootRhs)
        {
            if (rootLhs < rootRhs)
            {
                parent.at(rootRhs) = rootLhs;
            }
            else
            {
                parent.at(rootLhs) = rootRhs;
            }
        }
    };

    std::unordered_map<LogicalOperator, size_t> firstSeenRoot;
    for (size_t rootIdx = 0; rootIdx < roots.size(); ++rootIdx)
    {
        std::stack<LogicalOperator> toVisit;
        toVisit.push(roots.at(rootIdx));
        while (!toVisit.empty())
        {
            auto op = toVisit.top();
            toVisit.pop();
            const auto [it, inserted] = firstSeenRoot.emplace(op, rootIdx);
            if (!inserted)
            {
                unite(rootIdx, it->second);
                continue;
            }
            for (const auto& child : op.getChildren())
            {
                toVisit.push(child);
            }
        }
    }

    std::unordered_map<size_t, size_t> componentToPlanIdx;
    std::vector<std::vector<LogicalOperator>> groupedRoots;
    for (size_t rootIdx = 0; rootIdx < roots.size(); ++rootIdx)
    {
        const auto rep = find(rootIdx);
        const auto [it, inserted] = componentToPlanIdx.emplace(rep, groupedRoots.size());
        if (inserted)
        {
            groupedRoots.emplace_back();
        }
        groupedRoots.at(it->second).emplace_back(roots.at(rootIdx));
    }

    std::vector<LogicalPlan> plans;
    plans.reserve(groupedRoots.size());
    for (auto& componentRoots : groupedRoots)
    {
        plans.emplace_back(INVALID_QUERY_ID, std::move(componentRoots));
    }
    return plans;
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
    PRECONDITION(allOperatorsPlaced(placedPlan), "Query decomposition requires placement of all operators");

    DecompositionContext context{
        .rootsByNode = {},
        .networkSourcesByHop = {},
        .config = networkConfiguration,
        .catalog = catalog,
        .topology = placementTopology.get()};

    const auto decomposed = decomposePlan(context, placedPlan);
    for (const auto& root : decomposed.getRootOperators())
    {
        context.addRootToNode(root, getPlacementFor(root));
    }

    std::unordered_map<Host, std::vector<LogicalPlan>> plansByNode;
    for (const auto& [node, roots] : context.rootsByNode)
    {
        auto nodePlans = coalesceConnectedRoots(roots);
        for (const auto& plan : nodePlans)
        {
            NES_DEBUG("Plan fragment on node [{}]: {}", node, plan);
        }
        plansByNode.emplace(node, std::move(nodePlans));
    }

    return plansByNode;
}

}
