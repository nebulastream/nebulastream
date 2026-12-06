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
#include <array>
#include <cstddef>
#include <optional>
#include <ranges>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Sinks/SinkCatalog.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/CheckpointStrategyTrait.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Traits/OutputOriginIdsTrait.hpp>
#include <Traits/PlacementTrait.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/CheckpointStrategy.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Pointers.hpp>
#include <Util/UUID.hpp>
#include <DistributedLogicalPlan.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <NetworkTopology.hpp>
#include <QueryId.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>
#include <RegionAssignment.hpp>
#include <RegionStrategy.hpp>
#include <WorkerCatalog.hpp>
#include <WorkerConfig.hpp>

namespace NES
{

namespace
{
struct DecompositionContext
{
    std::unordered_map<NetworkTopology::NodeId, std::vector<LogicalPlan>> plansByNode;
    /// NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members) deliberate const-ref in local helper struct
    const QueryOptimizerNetworkConfiguration& config;
    SharedPtr<const SourceCatalog> sourceCatalog;
    SharedPtr<const SinkCatalog> sinkCatalog;
    SharedPtr<const WorkerCatalog> workerCatalog;
    const RegionAssignment& regionAssignment;

    void addPlanToNode(LogicalOperator op, const NetworkTopology::NodeId& nodeId)
    {
        plansByNode[nodeId].emplace_back(INVALID_QUERY_ID, std::vector{std::move(op)});
    }
};

struct NetworkChannel
{
    ChannelId id{ChannelId::INVALID};
    LogicalOperator upstreamOp;
    NetworkTopology::NodeId upstreamNode;
    NetworkTopology::NodeId downstreamNode;
};

using Bridge = std::pair<LogicalOperator, LogicalOperator>;

/// Operators in a region using stateful checkpointing take part in aligned checkpoints, all others do not checkpoint.
CheckpointStrategy checkpointStrategyFor(const DecompositionContext& context, const NetworkTopology::NodeId& nodeId)
{
    const auto regionStrategy = context.regionAssignment.getStrategy(context.regionAssignment.getRegion(nodeId));
    return regionStrategy == RegionStrategy::STATEFUL_CHECKPOINTING ? CheckpointStrategy::ALIGNED_CHECKPOINT
                                                                    : CheckpointStrategy::NO_CHECKPOINT;
}

/// Returns the trait set with the checkpoint strategy of the region `nodeId` belongs to, replacing any previous one.
TraitSet withCheckpointStrategyOf(const DecompositionContext& context, const TraitSet& traitSet, const NetworkTopology::NodeId& nodeId)
{
    auto result = traitSet
        | std::views::filter([](const auto& trait) { return trait.getTypeInfo() != typeid(CheckpointStrategyTrait); })
        | std::ranges::to<TraitSet>();
    result.insert(CheckpointStrategyTrait{checkpointStrategyFor(context, nodeId)});
    return result;
}

/// True if the node's worker-configured max-operator capacity is explicitly set to 0, i.e. the node is intended
/// to do no operator work of its own (e.g. a pure forwarding node for a deferred input/output formatter).
bool isZeroCapacityNode(const DecompositionContext& context, const NetworkTopology::NodeId& nodeId)
{
    const auto worker = context.workerCatalog->getWorker(nodeId);
    if (not worker.has_value())
    {
        return false;
    }
    const auto* limited = std::get_if<CapacityKind::Limited>(&worker->maxOperators);
    return limited != nullptr and limited->value == 0;
}

/// `deferInputFormatting`: if true, this hop must forward raw/unformatted buffers verbatim and tag the
/// downstream NetworkSource as deferred, so that the real input formatting happens one hop later instead of here.
/// `deferOutputFormatterToFormat`: if set, this hop's NetworkSink must apply the real sink's output formatting
/// (instead of the default NATIVE passthrough) and tag the downstream NetworkSource as deferred, so that the
/// final sink's own node just forwards the already-formatted bytes verbatim instead of reformatting them.
Bridge connect(
    const DecompositionContext& context,
    const NetworkChannel& channel,
    bool deferInputFormatting,
    const std::optional<std::string>& deferOutputFormatterToFormat)
{
    /// Look up connection (data-plane) addresses for the upstream and downstream nodes.
    /// Network sources/sinks use the data-plane address for actual data transfer,
    /// while the Host (gRPC address) is only used for management.
    const auto downstreamWorker = context.workerCatalog->getWorker(channel.downstreamNode);
    INVARIANT(downstreamWorker.has_value(), "Downstream worker {} not found in catalog", channel.downstreamNode);
    const auto upstreamWorker = context.workerCatalog->getWorker(channel.upstreamNode);
    INVARIANT(upstreamWorker.has_value(), "Upstream worker {} not found in catalog", channel.upstreamNode);

    const auto& downstreamData = downstreamWorker->dataAddress;
    const auto& upstreamData = upstreamWorker->dataAddress;

    const bool isRegionBridge = context.regionAssignment.isRegionBridge(channel.upstreamNode, channel.downstreamNode);
    const bool deduplicateIntraRegion = context.config.enableSubtreeRollbacks.getValue();
    const auto downstreamRegionId = context.regionAssignment.getRegion(channel.downstreamNode);
    const auto downstreamRegionStrategy = context.regionAssignment.getStrategy(downstreamRegionId);
    const auto upstreamRegionStrategy = context.regionAssignment.getStrategy(context.regionAssignment.getRegion(channel.upstreamNode));

    auto sourceConfig = std::unordered_map<Identifier, std::string>{
        {Identifier::parse("channel"), channel.id.getRawValue()},
        {Identifier::parse("bind"), downstreamData},
        {Identifier::parse("is_region_bridge"), isRegionBridge ? "true" : "false"},
        {Identifier::parse("deduplicate"), deduplicateIntraRegion || isRegionBridge ? "true" : "false"},
        {Identifier::parse("region_strategy"), toString(downstreamRegionStrategy)},
        {Identifier::parse("backup_path"), context.config.backupBasePath.getValue() + channel.id.getRawValue() + "/"}};
    if (context.config.receiverQueueSize.isExplicitlySet())
    {
        sourceConfig.emplace(Identifier::parse("receiver_queue_size"), std::to_string(context.config.receiverQueueSize.getValue()));
    }
    if (context.config.checkpointIntervalMs.isExplicitlySet())
    {
        sourceConfig.emplace(Identifier::parse("checkpoint_interval_ms"), std::to_string(context.config.checkpointIntervalMs.getValue()));
    }
    if (context.config.skipBackupWrite.isExplicitlySet())
    {
        sourceConfig.emplace(Identifier::parse("skip_backup_write"), context.config.skipBackupWrite.getValue() ? "true" : "false");
    }
    if (deferOutputFormatterToFormat.has_value())
    {
        /// The real output formatting already happened one hop upstream (on this channel's NetworkSink below);
        /// this hop's NetworkSource must forward the already-formatted bytes verbatim.
        sourceConfig.emplace(Identifier::parse("defer_formatting"), "true");
    }

    /// When this hop defers input formatting, the buffer handed to this NetworkSink is the source's raw,
    /// unparsed read (see TCPSource::fillTupleBuffer/SourceThread::setNumberOfTuples): getNumberOfTuples()
    /// already holds the actual byte count read, not a row count, and can legitimately be less than the
    /// buffer's full capacity (e.g. on a flush-interval timeout). Tagging this as "NATIVE" would make
    /// NetworkSink::execute() multiply that byte count by the sink schema's row size, wildly overcounting
    /// the payload and forwarding trailing garbage bytes whenever the raw read isn't buffer-full -- corrupting
    /// the raw byte stream the deferred input formatter on the next hop reconstructs tuples from. Any
    /// non-"NATIVE" tag makes NetworkSink::execute() use getNumberOfTuples() directly as the byte length.
    auto sinkConfig = std::unordered_map<Identifier, std::string>{
        {Identifier::parse("channel"), channel.id.getRawValue()},
        {Identifier::parse("bind"), upstreamData},
        {Identifier::parse("data_endpoint"), downstreamData},
        {Identifier::parse("output_format"), deferOutputFormatterToFormat.value_or(deferInputFormatting ? "RAW" : "NATIVE")},
        {Identifier::parse("is_region_bridge"), isRegionBridge ? "true" : "false"},
        /// the sender applies the strategy of the region it leaves, the receiver the one of the region it enters
        {Identifier::parse("region_strategy"), toString(upstreamRegionStrategy)}};

    if (context.config.maxPendingAcks.isExplicitlySet())
    {
        sinkConfig.emplace(Identifier::parse("max_pending_acks"), std::to_string(context.config.maxPendingAcks.getValue()));
    }
    if (context.config.senderQueueSize.isExplicitlySet())
    {
        sinkConfig.emplace(Identifier::parse("sender_queue_size"), std::to_string(context.config.senderQueueSize.getValue()));
    }
    if (context.config.backpressureUpperThreshold.isExplicitlySet())
    {
        sinkConfig.emplace(
            Identifier::parse("backpressure_upper_threshold"), std::to_string(context.config.backpressureUpperThreshold.getValue()));
    }
    if (context.config.backpressureLowerThreshold.isExplicitlySet())
    {
        sinkConfig.emplace(
            Identifier::parse("backpressure_lower_threshold"), std::to_string(context.config.backpressureLowerThreshold.getValue()));
    }

    /// If this hop defers input formatting from the real source's own node to this hop's NetworkSource, the
    /// NetworkSource must declare the source's *real* input formatter type instead of NATIVE, so that the
    /// compiler actually inserts the real parsing step here (instead of treating the forwarded raw bytes as
    /// already-formatted NATIVE buffers). Note: only the formatter type is propagated, not its own extra
    /// parameters (e.g. a non-default CSV delimiter) -- those fall back to the formatter's own defaults.
    auto inputFormatterType = std::string{"NATIVE"};
    if (deferInputFormatting)
    {
        if (const auto sourceOperator = channel.upstreamOp.tryGetAs<SourceDescriptorLogicalOperator>(); sourceOperator.has_value())
        {
            inputFormatterType = sourceOperator->get().getSourceDescriptor().getInputFormatType();
        }
    }

    auto orderedUpstreamSchema = channel.upstreamOp->getTraitSet().get<FieldOrderingTrait>()->getOrderedFields();
    const auto networkSourceDescriptorOpt = context.sourceCatalog->getAnonymousSource(
        Identifier::parse("Network"),
        orderedUpstreamSchema,
        Host(channel.downstreamNode.getRawValue()),
        {{Identifier::parse(InputFormatterDescriptor::getTypeString()), inputFormatterType}},
        sourceConfig);
    INVARIANT(networkSourceDescriptorOpt.has_value(), "Failed to add physical source for network channel");
    const auto& networkSourceDescriptor = networkSourceDescriptorOpt.value();

    /// If this hop defers input formatting to the downstream node, the NetworkSink forwards raw/unformatted
    /// buffers as-is; this marker is read back by the compiler via SinkDescriptor::getOutputFormatterConfig()
    /// when deciding whether to skip inserting a (would-be-wrong) formatting step upstream of this NetworkSink.
    auto sinkFormatConfig = std::unordered_map<Identifier, std::string>{};
    if (deferInputFormatting)
    {
        sinkFormatConfig.emplace(Identifier::parse("defer_formatting"), "true");
    }

    auto networkSinkDescriptor = context.sinkCatalog->getAnonymousSink(
        orderedUpstreamSchema, Identifier::parse("Network"), Host(channel.upstreamNode.getRawValue()), sinkConfig, sinkFormatConfig);
    INVARIANT(networkSinkDescriptor.has_value(), "Invalid sink descriptor config for network sink");

    auto outputOriginIds = channel.upstreamOp.getTraitSet().get<OutputOriginIdsTrait>();
    auto memoryLayout = channel.upstreamOp.getTraitSet().get<MemoryLayoutTypeTrait>();
    const auto ts = channel.upstreamOp.getTraitSet()
        | std::views::filter([](const auto& trait) { return trait.getTypeInfo() != typeid(PlacementTrait); }) | std::ranges::to<TraitSet>();
    auto upstreamTs = ts;
    auto downstreamTs = ts;

    upstreamTs.insert(PlacementTrait{channel.upstreamNode});
    downstreamTs.insert(PlacementTrait{channel.downstreamNode});
    /// A network channel may bridge two regions: the sink belongs to the upstream region, the source to the downstream region.
    upstreamTs = withCheckpointStrategyOf(context, upstreamTs, channel.upstreamNode);
    downstreamTs = withCheckpointStrategyOf(context, downstreamTs, channel.downstreamNode);

    return Bridge{
        SourceDescriptorLogicalOperator::create(networkSourceDescriptor)->withTraitSet(downstreamTs),
        SinkLogicalOperator::create(channel.upstreamOp, networkSinkDescriptor.value())->withTraitSet(upstreamTs).withInferredSchema()};
}

LogicalOperator createNetworkChannel(
    DecompositionContext& context,
    const LogicalOperator& op,
    const NetworkTopology::NodeId& startNode,
    const NetworkTopology::NodeId& endNode,
    bool deferInputFormatterAtSource,
    const std::optional<std::string>& deferOutputFormatterAtSinkToFormat)
{
    /// Ask the topology for a path of nodes that connects upstream and downstream, currently we use any of them
    const auto paths = context.workerCatalog->getTopology().findPaths(startNode, endNode, NetworkTopology::Direction::Downstream);
    if (paths.empty())
    {
        throw PlacementFailure("No path from {} to {} found", startNode, endNode);
    }
    const auto path = paths.front().path;
    INVARIANT(path.size() >= 2, "Path from {} to {} must contain at least 2 nodes", startNode, endNode);

    LogicalOperator currentOp = op;
    for (size_t i = 0; i < path.size() - 1; ++i)
    {
        const auto& upstreamNode = path.at(i);
        const auto& downstreamNode = path.at(i + 1);

        /// Only the first hop (leaving the source's own node) can defer input formatting, and only the last hop
        /// (arriving at the sink's own node) can defer output formatting. On a direct single-hop path (source and
        /// sink are immediate network neighbors), both coincide on the very same hop; output deferral takes
        /// priority there, since it requires this hop's node to actually perform the (real) output formatting,
        /// which is incompatible with also forwarding this hop's input completely unformatted.
        const auto deferOutputHere
            = (i == path.size() - 2) ? deferOutputFormatterAtSinkToFormat : std::optional<std::string>{};
        const bool deferInputHere = deferInputFormatterAtSource and i == 0 and not deferOutputHere.has_value();

        auto [networkSource, networkSink] = connect(
            context,
            NetworkChannel{
                .id = ChannelId(generateUUID()), .upstreamOp = currentOp, .upstreamNode = upstreamNode, .downstreamNode = downstreamNode},
            deferInputHere,
            deferOutputHere);

        context.addPlanToNode(std::move(networkSink), upstreamNode);
        currentOp = networkSource;
    }

    return currentOp;
}

LogicalOperator decomposePlanRecursive(DecompositionContext& context, const LogicalOperator& op);

NetworkTopology::NodeId getPlacementFor(const LogicalOperator& op)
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

    /// Defer input formatting away from the source's own node, onto the node immediately downstream, only when
    /// explicitly requested and the source's node is configured to do no operator work of its own (capacity 0).
    const bool deferInputFormatter = context.config.deferInputFormatter.getValue()
        and child.tryGetAs<SourceDescriptorLogicalOperator>().has_value() and isZeroCapacityNode(context, childNode);

    /// Defer output formatting away from the sink's own node, onto the node immediately upstream, only when
    /// explicitly requested, this edge actually terminates at a real sink, and the sink's node is configured to
    /// do no operator work of its own (capacity 0).
    std::optional<std::string> deferOutputFormatterToFormat;
    if (context.config.deferOutputFormatter.getValue() and isZeroCapacityNode(context, opNode))
    {
        if (const auto sinkOperator = op.tryGetAs<SinkLogicalOperator>(); sinkOperator.has_value())
        {
            if (const auto sinkDescriptor = sinkOperator->get().getSinkDescriptor(); sinkDescriptor.has_value())
            {
                deferOutputFormatterToFormat = sinkDescriptor->getFormatType();
            }
        }
    }

    return createNetworkChannel(context, assignedChild, childNode, opNode, deferInputFormatter, deferOutputFormatterToFormat);
}

LogicalOperator decomposePlanRecursive(DecompositionContext& context, const LogicalOperator& op)
{
    std::vector<LogicalOperator> assignedChildren;
    assignedChildren.reserve(op.getChildren().size());

    for (const auto& child : op.getChildren())
    {
        assignedChildren.emplace_back(assignOperator(context, op, child));
    }

    return op.withChildren({std::move(assignedChildren)})
        .withTraitSet(withCheckpointStrategyOf(context, op.getTraitSet(), getPlacementFor(op)));
}
}

QueryDecomposer::QueryDecomposer(
    SharedPtr<const WorkerCatalog> workerCatalog, SharedPtr<const SourceCatalog> sourceCatalog, SharedPtr<const SinkCatalog> sinkCatalog)
    : workerCatalog(std::move(workerCatalog)), sourceCatalog(std::move(sourceCatalog)), sinkCatalog(std::move(sinkCatalog))
{
}

DistributedLogicalPlan QueryDecomposer::decompose(
    const LogicalPlan& placedPlan, const RegionAssignment& regionAssignment, const QueryOptimizerNetworkConfiguration& configuration)
{
    PRECONDITION(placedPlan.getRootOperators().size() == 1, "BUG: query decomposition requires a single root operator");
    PRECONDITION(
        std::ranges::all_of(
            BFSRange(placedPlan.getRootOperators().front()), [](const auto& op) { return hasTrait<PlacementTrait>(op.getTraitSet()); }),
        "BUG: query decomposition requires placement of all operators");

    DecompositionContext context{
        .plansByNode = {},
        .config = configuration,
        .sourceCatalog = copyPtr(sourceCatalog),
        .sinkCatalog = copyPtr(sinkCatalog),
        .workerCatalog = copyPtr(workerCatalog),
        .regionAssignment = regionAssignment};

    auto root = decomposePlanRecursive(context, placedPlan.getRootOperators().front()).withInferredSchema();
    context.addPlanToNode(root, getPlacementFor(root));

    for (const auto& [node, plans] : context.plansByNode)
    {
        for (const auto& plan : plans)
        {
            NES_DEBUG("Plan fragment on node [{}]: {}", node, plan);
        }
    }

    return {std::move(context.plansByNode), placedPlan, std::move(regionAssignment)};
}

}
