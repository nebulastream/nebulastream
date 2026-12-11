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
#include <string_view>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigResolution.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/InferModelLogicalOperator.hpp>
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
#include <Catalog.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <Model.hpp>
#include <NetworkTopology.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>
#include <SinkConfigRegistry.hpp>
#include <SinkConfigSchemaRegistry.hpp>
#include <SourceConfigRegistry.hpp>
#include <SourceConfigSchemaRegistry.hpp>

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

    auto outputOriginIds = channel.upstreamOp.getTraitSet().get<OutputOriginIdsTrait>();
    auto memoryLayout = channel.upstreamOp.getTraitSet().get<MemoryLayoutTypeTrait>();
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

/// Resolves `values` against the config schema of the source or sink plugin `type` and instantiates its config struct through the
/// registries, so that the optimizer does not link the plugin.
template <typename SchemaRegistry, typename ConfigRegistry>
ExplicitAny instantiatePluginConfig(const std::string& type, std::vector<LiteralConfigValue> values)
{
    const auto schema = SchemaRegistry::instance().getSchema(type);
    INVARIANT(schema.has_value(), "The {} plugin is not registered", type);
    auto resolved = toExpected(resolveConfig(Schema<LiteralConfigValue, Ordered>{std::move(values)}, *schema));
    if (not resolved.has_value())
    {
        throw InvalidConfigParameter("{}", resolved.error());
    }
    const auto entry = ConfigRegistry::instance().find(type);
    INVARIANT(entry.has_value(), "The {} plugin has no config entry", type);
    return unwrapOrThrow(entry->instantiate(InstantiatedConfig{std::move(resolved).value()}));
}

/// Position of a field among the fields of the buffers.
uint64_t fieldPosition(const Schema<UnqualifiedUnboundField, Ordered>& fields, const Identifier& name)
{
    const auto found = std::ranges::find_if(fields, [&](const auto& field) { return *field.getFullyQualifiedName().begin() == name; });
    INVARIANT(found != std::ranges::end(fields), "Model operator reads or writes field {}, which its buffers do not hold", name);
    return static_cast<uint64_t>(std::ranges::distance(std::ranges::begin(fields), found));
}

/// Replaces a model operator whose model runs on the GPU or the TPU by an `Inference` sink and source on its node. The sink becomes a plan of its
/// own, and the source takes the operator's place in the current plan. The buffers in between hold the fields of the child and the slots
/// of the outputs, which the source fills in.
LogicalOperator splitInferModelOperator(DecompositionContext& context, const TypedLogicalOperator<InferModelLogicalOperator>& infer)
{
    static const std::string InferenceType = "Inference";
    const auto child = infer->getChild();
    const auto node = getPlacementFor(infer);
    const auto fields = infer.getTraitSet().get<FieldOrderingTrait>()->getOrderedFields();
    const auto& model = infer->getModel();
    const auto& execution = model.getExecution();
    const auto positions = [&](const Schema<UnqualifiedUnboundField, Ordered>& modelFields)
    {
        return fmt::format(
            "{}",
            fmt::join(
                modelFields
                    | std::views::transform([&](const auto& field)
                                            { return fieldPosition(fields, *field.getFullyQualifiedName().begin()); }),
                ","));
    };
    const auto channel = ChannelId(generateUUID()).getRawValue();
    const auto key = [](std::string_view name) { return QualifiedIdentifier::create(Identifier::parse(std::string{name})); };

    auto sinkConfig = instantiatePluginConfig<SinkConfigSchemaRegistry, SinkConfigRegistry>(InferenceType, {{key("channel"), channel}});
    const auto childFields = child.getTraitSet().get<FieldOrderingTrait>()->getOrderedFields();
    const auto sinkDescriptor = context.catalog->createAnonymousSink(
        ConnectorKind::Internal,
        std::make_shared<const Schema<UnqualifiedUnboundField, Ordered>>(childFields),
        GeneralSinkConfig{.host = node},
        PluginSinkConfiguration{Identifier::parse(InferenceType), std::move(sinkConfig)},
        OutputFormatterDescriptor::native());
    /// The sink takes the fields of its child. Its field ordering is the one of the buffers, which also hold the slots of the outputs.
    auto sinkTraitSet = child.getTraitSet()
        | std::views::filter([](const auto& trait) { return trait.getTypeInfo() != typeid(FieldOrderingTrait); })
        | std::ranges::to<TraitSet>();
    sinkTraitSet.insert(FieldOrderingTrait{fields});
    context.addPlanToNode(
        SinkLogicalOperator::create(child, sinkDescriptor)->withTraitSet(std::move(sinkTraitSet)).withInferredSchema(), node);

    std::vector<LiteralConfigValue> sourceValues{
        {key("channel"), channel},
        {key("model"), model.getPath().string()},
        {key("inputs"), positions(model.getSchema().inputs)},
        {key("outputs"), positions(model.getSchema().outputs)},
        {key("concurrent_calls"), static_cast<int64_t>(execution.concurrentCalls)},
        {key("device"), execution.device},
        {key("precision"), execution.precision}};
    if (!execution.shapes.empty())
    {
        sourceValues.emplace_back(key("shapes"), execution.shapes);
    }
    auto sourceConfig = instantiatePluginConfig<SourceConfigSchemaRegistry, SourceConfigRegistry>(InferenceType, std::move(sourceValues));
    const auto sourceDescriptor = context.catalog->createAnonymousSource(
        ConnectorKind::Internal,
        fields,
        /// The source keeps the worker's default limit of buffers that no pipeline has taken yet.
        GeneralSourceConfig{.host = node, .maxInflightBuffers = std::nullopt},
        PluginSourceConfiguration{Identifier::parse(InferenceType), std::move(sourceConfig)},
        InputFormatterDescriptor{Identifier::parse("NATIVE"), ExplicitAny{std::any{std::monostate{}}}});
    return SourceDescriptorLogicalOperator::create(sourceDescriptor)->withTraitSet(infer.getTraitSet());
}

LogicalOperator decomposePlanRecursive(DecompositionContext& context, const LogicalOperator& op)
{
    std::vector<LogicalOperator> assignedChildren;
    assignedChildren.reserve(op.getChildren().size());

    for (const auto& child : op.getChildren())
    {
        assignedChildren.emplace_back(assignOperator(context, op, child));
    }

    auto assigned = op.withChildren({std::move(assignedChildren)});
    if (const auto infer = assigned.tryGetAs<InferModelLogicalOperator>();
        infer.has_value() && infer.value()->getModel().getExecution().onAccelerator())
    {
        /// The Inference source reads and writes the fields of the buffers in the row layout.
        INVARIANT(
            infer.value().getTraitSet().get<MemoryLayoutTypeTrait>()->memoryLayout == MemoryLayoutType::ROW_LAYOUT,
            "A model operator on the GPU or TPU needs the row layout");
        return splitInferModelOperator(context, infer.value());
    }
    return assigned;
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
