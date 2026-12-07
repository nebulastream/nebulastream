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

#include <Sinks/NetworkSink.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <memory>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <Configurations/Descriptor.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sinks/Sink.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sinks/SinkRuntimeConfiguration.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Tracing.hpp>
#include <Util/Variant.hpp>
#include <boost/asio/detail/chrono.hpp>
#include <boost/date_time/posix_time/posix_time_duration.hpp>
#include <fmt/format.h>
#include <nes-network-bindings/lib.h>
#include <rust/cxx.h>

#include <DataTypes/UnboundField.hpp>
#include <DataTypes/UnboundSchema.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <BackpressureChannel.hpp>
#include <ErrorHandling.hpp>
#include <FTRegionStrategy.hpp>
#include <PipelineExecutionContext.hpp>
#include <SequenceWorkloadSimulator.hpp>

namespace NES
{

struct NetworkSink::WorkloadSimulation
{
    explicit WorkloadSimulation(const WorkloadSimulationConfiguration& configuration, const uint64_t seed) : simulator(configuration, seed) { }

    SequenceWorkloadSimulator simulator;
    /// Metadata drawn for a send attempt that did not succeed (channel full). It is used for the next attempt, whichever buffer
    /// that is, so the simulated metadata follows the order in which buffers actually leave the sink.
    std::optional<SequencingMetadata> reserved;
    /// Watermark and epoch of the most recently sent buffer, carried by the closing buffers.
    Timestamp watermark = Timestamp(Timestamp::INITIAL_VALUE);
    Epoch originEpoch = INITIAL<Epoch>;
    /// Closing buffers sent during stop. Populated once on the first stop attempt.
    std::optional<std::vector<SequencingMetadata>> closing;
    size_t sentClosingBuffers = 0;
    std::optional<TupleBuffer> closingBuffer;
};

NetworkSink::NetworkSink(
    BackpressureController backpressureController, const SinkDescriptor& sinkDescriptor, const SinkRuntimeConfiguration& runtimeConfiguration)
    : Sink(std::move(backpressureController))
    , tupleSize(getSizeInBytes(*NES::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(sinkDescriptor.getSchema())))
    , isNativeFormat(sinkDescriptor.getFromConfig(ConfigParametersNetworkSink::OUTPUT_FORMAT) == "NATIVE")
    , backpressureHandler(
          sinkDescriptor.getFromConfig(SinkDescriptor::BACKPRESSURE_UPPER_THRESHOLD),
          sinkDescriptor.getFromConfig(SinkDescriptor::BACKPRESSURE_LOWER_THRESHOLD))
    , channelId(sinkDescriptor.getFromConfig(ConfigParametersNetworkSink::CHANNEL))
    , connectionAddr(sinkDescriptor.getFromConfig(ConfigParametersNetworkSink::DATA_ENDPOINT))
    , thisConnection(sinkDescriptor.getFromConfig(ConfigParametersNetworkSink::BIND))
    , senderQueueSize(sinkDescriptor.getFromConfig(ConfigParametersNetworkSink::SENDER_QUEUE_SIZE))
    , maxPendingAcks(sinkDescriptor.getFromConfig(ConfigParametersNetworkSink::MAX_PENDING_ACKS))
    , isRegionBridge(sinkDescriptor.getFromConfig(ConfigParametersNetworkSink::IS_REGION_BRIDGE))
    , regionStrategy(fromString(sinkDescriptor.getFromConfig(ConfigParametersNetworkSink::REGION_STRATEGY)))
{
    if (runtimeConfiguration.workloadSimulation.enabled)
    {
        /// Seeded with the channel id, so runs are reproducible and different channels get different workloads.
        workloadSimulation
            = std::make_unique<WorkloadSimulation>(runtimeConfiguration.workloadSimulation, std::hash<std::string>{}(channelId));
        NES_INFO(
            "NetworkSink {} simulates a sequencing workload with {} origins, {} chunks per sequence number, out-of-order range {}",
            channelId,
            runtimeConfiguration.workloadSimulation.numberOfOrigins,
            runtimeConfiguration.workloadSimulation.chunksPerSequence,
            runtimeConfiguration.workloadSimulation.outOfOrderRange);
    }
}

NetworkSink::~NetworkSink() = default;

void NetworkSink::start(PipelineExecutionContext&)
{
    this->server = sender_instance(thisConnection);
    const NetworkServiceOptions options{
        .sender_queue_size = static_cast<uint32_t>(senderQueueSize),
        .max_pending_acks = static_cast<uint32_t>(maxPendingAcks),
        .receiver_queue_size = 0,
    };
    auto ftOptions = NetworkSinkFTOptions{.is_region_bridge = isRegionBridge, .region_strategy = toFTRegionStrategy(regionStrategy)};
    this->channel = register_sender_channel(*server.value(), connectionAddr, rust::String(channelId), ftOptions, options);    NES_DEBUG("Sender channel registered: {}", channelId);
}

void NetworkSink::stop(PipelineExecutionContext& pec)
{
    /// A pipeline can be stopped without ever having been started, e.g. when the deployment of a query is cancelled because another
    /// pipeline failed to start. Nothing was registered, so there is nothing to flush or close.
    if (!channel)
    {
        NES_DEBUG("Sender channel {} was never registered, nothing to close", channelId);
        return;
    }
    if (!closed)
    {
        INVARIANT(backpressureHandler.empty(), "BackpressureHandler is not empty");

        if (!sentStop)
        {
            if (workloadSimulation && !sendClosingBuffers(pec))
            {
                pec.repeatTask({}, BACKPRESSURE_RETRY_INTERVAL);
                return;
            }
            if (!flush_sender_channel(*this->channel.value()) || !propagate_stop(*this->channel.value()))
            {
                pec.repeatTask({}, BACKPRESSURE_RETRY_INTERVAL);
                return;
            }
            sentStop = true;
        }

        if (!flush_sender_channel(*this->channel.value()))
        {
            pec.repeatTask({}, BACKPRESSURE_RETRY_INTERVAL);
            return;
        }
    }

    NES_DEBUG("Closing Sender channel {}", channelId);
    close_sender_channel(*std::move(this->channel));
    NES_DEBUG("Sender channel {} closed", channelId);
}

void NetworkSink::execute(const TupleBuffer& inputBuffer, PipelineExecutionContext& pec)
{
    PRECONDITION(channel, "Sender channel is not initialized");
    PRECONDITION(inputBuffer, "Invalid input buffer in NetworkSink.");

    /// Queued buffers are always resent first (FIFO); the new buffer is only sent once the queue is drained.
    /// This prevents a newly arriving buffer from overtaking buffers held back by backpressure.
    const auto retry = backpressureHandler.send(
        inputBuffer,
        backpressureController,
        [this](TupleBuffer& currentBuffer)
        {
            switch (trySend(currentBuffer))
            {
                case SendResult::Ok:
                    NES_TRACE("Sent buffer {}", currentBuffer.getSequenceNumber());
                    return true;
                case SendResult::Full:
                    return false;
                case SendResult::Closed:
                    /// Future buffers are voided.
                    this->closed = true;
                    /// Currently there is no way to propagate a query stop without a failure from a sink.
                    /// There is no operator that propagates a query stop in upstream direction, so receiving a query stop
                    /// from the downstream operator is unexpected, thus failing the query is reasonable.
                    throw CannotOpenSink("NetworkSink was closed by other side (should never happen atm)");
            }
            std::unreachable();
        });

    if (retry)
    {
        pec.repeatTask(*retry, BACKPRESSURE_RETRY_INTERVAL);
    }
}

void NetworkSink::processEpochEndMarker(const TupleBuffer& marker, PipelineExecutionContext& pec)
{
    /// Takes the same path as data buffers, so backpressure is handled alike.
    execute(marker, pec);
}

SendResult NetworkSink::trySend(TupleBuffer& currentBuffer)
{
    /// Epoch end markers keep their invalid sequence number, the sender channel identifies them by it.
    if (!workloadSimulation || currentBuffer.getSequenceNumber() == INVALID_SEQ_NUMBER)
    {
        return sendBuffer(currentBuffer, nullptr);
    }

    /// trySend is only called by the backpressure handler while it holds its lock, so the simulation state is not accessed concurrently.
    auto& simulation = *workloadSimulation;
    if (!simulation.reserved)
    {
        simulation.reserved = simulation.simulator.next();
    }
    const auto result = sendBuffer(currentBuffer, &*simulation.reserved);
    if (result == SendResult::Ok)
    {
        simulation.reserved.reset();
        simulation.watermark = std::max(simulation.watermark, currentBuffer.getWatermark());
        simulation.originEpoch = currentBuffer.getOriginEpoch();
    }
    return result;
}

bool NetworkSink::sendClosingBuffers(PipelineExecutionContext& pec)
{
    auto& simulation = *workloadSimulation;
    if (!simulation.closing)
    {
        /// Metadata that was drawn but never sent would leave a gap in its sequence number, so it is sent as an empty buffer as well.
        std::vector<SequencingMetadata> closing;
        if (simulation.reserved)
        {
            closing.push_back(*simulation.reserved);
            simulation.reserved.reset();
        }
        std::ranges::move(simulation.simulator.finalize(), std::back_inserter(closing));
        NES_DEBUG("NetworkSink {} sends {} closing buffers", channelId, closing.size());
        simulation.closing = std::move(closing);

        if (!simulation.closing->empty())
        {
            auto buffer = pec.allocateTupleBuffer();
            buffer.setNumberOfTuples(0);
            buffer.setWatermark(simulation.watermark);
            buffer.setOriginEpoch(simulation.originEpoch);
            simulation.closingBuffer = std::move(buffer);
        }
    }

    for (; simulation.sentClosingBuffers < simulation.closing->size(); ++simulation.sentClosingBuffers)
    {
        switch (sendBuffer(*simulation.closingBuffer, &(*simulation.closing)[simulation.sentClosingBuffers]))
        {
            case SendResult::Ok:
                continue;
            case SendResult::Full:
                return false;
            case SendResult::Closed:
                this->closed = true;
                throw CannotOpenSink("NetworkSink was closed by other side (should never happen atm)");
        }
        std::unreachable();
    }
    simulation.closingBuffer.reset();
    return true;
}

SendResult NetworkSink::sendBuffer(TupleBuffer& currentBuffer, const SequencingMetadata* metadataOverride)
{
    rust::Vec<rust::String> rust_barriers;

    for (const auto& barrier : currentBuffer.getBarriers()) {
        rust_barriers.push_back(rust::String(barrier));
    }

    Tracing::appendTrace(currentBuffer, "network_sink_attempt");
    rust::Vec<rust::String> rust_trace;
    for (const auto& record : currentBuffer.getTrace()) {
        rust_trace.push_back(rust::String(record));
    }

    /// Set buffer header
    SerializedTupleBufferHeader metadata{
        .sequence_number = currentBuffer.getSequenceNumber().getRawValue(),
        .predecessor = currentBuffer.getPredecessor().getRawValue(),
        .origin_id = currentBuffer.getOriginId().getRawValue(),
        .chunk_number = currentBuffer.getChunkNumber().getRawValue(),
        .origin_epoch = currentBuffer.getOriginEpoch().getRawValue(),
        .number_of_tuples = currentBuffer.getNumberOfTuples(),
        .watermark = currentBuffer.getWatermark().getRawValue(),
        .last_chunk = currentBuffer.isLastChunk(),
        .checkpoint_epoch_origin_id = std::get<0>(currentBuffer.getCheckpointStamp()),
        .checkpoint_epoch = std::get<1>(currentBuffer.getCheckpointStamp()),
        .checkpoint_epoch_ts = std::get<2>(currentBuffer.getCheckpointStamp()),
        .last_in_epoch = std::get<3>(currentBuffer.getCheckpointStamp()),
        .barriers = rust_barriers,
        .trace = rust_trace,};
    if (metadataOverride != nullptr)
    {
        metadata.sequence_number = metadataOverride->sequenceNumber.getRawValue();
        metadata.predecessor = metadataOverride->predecessor.getRawValue();
        metadata.origin_id = metadataOverride->originId.getRawValue();
        metadata.chunk_number = metadataOverride->chunkNumber.getRawValue();
        metadata.last_chunk = metadataOverride->lastChunk;
    }

    /// Set child buffers
    std::vector<rust::Slice<const uint8_t>> children;
    children.reserve(currentBuffer.getNumberOfChildBuffers());
    for (size_t childIdx = 0; childIdx < currentBuffer.getNumberOfChildBuffers(); ++childIdx)
    {
        auto childBuffer = currentBuffer.loadChildBuffer(ChildBufferIndex(childIdx));
        auto childMemory = childBuffer.getAvailableMemoryArea<const uint8_t>();
        const auto usedChildBytes = childBuffer.getNumberOfTuples();
        const auto childPayload
            = (usedChildBytes > 0 and usedChildBytes <= childMemory.size()) ? childMemory.subspan(0, usedChildBytes) : childMemory;
        children.emplace_back(childPayload);
    }

    /// For a NATIVE (fixed-row) buffer, getNumberOfTuples() is a row count and must be multiplied by
    /// tupleSize to get the byte length. For an output-formatted buffer (e.g. CSV, via
    /// defer_output_formatter), there is no fixed row size -- getNumberOfTuples() already holds the
    /// actual byte length written (see OutputFormatterBufferRef/EmitPhysicalOperator::emitRecordBuffer),
    /// so multiplying it by the sink schema's native tupleSize would wildly overcount the payload length.
    const auto usedBufferBytes
        = isNativeFormat ? currentBuffer.getNumberOfTuples() * tupleSize : currentBuffer.getNumberOfTuples();
    const auto availableBufferMemory = currentBuffer.getAvailableMemoryArea<const uint8_t>();
    std::span usedBufferMemory(
        availableBufferMemory.data(),
        (usedBufferBytes > 0 and usedBufferBytes <= availableBufferMemory.size()) ? usedBufferBytes : availableBufferMemory.size());
    /// Set data and send over the network
    return send_buffer(
        *channel.value(), metadata, rust::Slice(usedBufferMemory), rust::Slice<const rust::Slice<const uint8_t>>(children));
}

std::ostream& NetworkSink::toString(std::ostream& str) const
{
    return str << fmt::format("NetworkSink(connectionId: {}, channelId: {})", connectionAddr, channelId);
}

DescriptorConfig::Config NetworkSink::validateAndFormat(std::unordered_map<std::string, std::string> config)
{
    return DescriptorConfig::validateAndFormat<ConfigParametersNetworkSink>(std::move(config), name());
}

}
