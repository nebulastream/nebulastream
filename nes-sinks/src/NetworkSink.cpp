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

#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <ostream>
#include <ranges>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sinks/Sink.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Variant.hpp>
#include <fmt/format.h>
#include <nes-network-bindings/lib.h>
#include <rust/cxx.h>

#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Enums/EnumWrapper.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <DataTypes/UnboundSchema.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/MemoryLayoutType.hpp>
#include <BackpressureChannel.hpp>
#include <ColumnarBufferCodec.hpp>
#include <ErrorHandling.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{

namespace
{
/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<std::string> DATA_ENDPOINT{
    Identifier::parse("DATA_ENDPOINT"), "The data-plane host:port of the worker with corresponding network source."};

const ConfigField<std::string> BIND{
    Identifier::parse("BIND"), "The data-plane host:port of this worker. Must match the data address the worker was started with."};

const ConfigField<std::string> CHANNEL{Identifier::parse("CHANNEL"), "The UUID of the network channel."};

const ConfigField<size_t> SENDER_QUEUE_SIZE{
    Identifier::parse("SENDER_QUEUE_SIZE"),
    "Per-channel sender queue size override. 0 means use the worker-level default.",
    [](const ConfigLiteral& literal)
    { return tryGetOr<int64_t>(literal, expectedType<size_t>()).and_then(narrowConfigValue<int64_t, size_t>); },
    size_t{0}};

const ConfigField<size_t> MAX_PENDING_ACKS{
    Identifier::parse("MAX_PENDING_ACKS"),
    "Per-channel max pending acks override. 0 means use the worker-level default.",
    [](const ConfigLiteral& literal)
    { return tryGetOr<int64_t>(literal, expectedType<size_t>()).and_then(narrowConfigValue<int64_t, size_t>); },
    size_t{0}};

const ConfigField<MemoryLayoutType> MEMORY_LAYOUT{
    Identifier::parse("MEMORY_LAYOUT"),
    "Memory layout of the buffers handed to this sink [ROW_LAYOUT|COLUMNAR_LAYOUT]. Set by the optimizer.",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](const std::string& value) -> std::expected<MemoryLayoutType, Exception>
                {
                    if (const auto parsed = EnumWrapper{value}.asEnum<MemoryLayoutType>())
                    {
                        return *parsed;
                    }
                    return std::unexpected{
                        InvalidConfigParameter("Invalid memory layout, must be ROW_LAYOUT or COLUMNAR_LAYOUT: {}", value)};
                });
    },
    MemoryLayoutType::ROW_LAYOUT,
    "ROW_LAYOUT"};

const ConfigField<std::string> CODECS{
    Identifier::parse("CODECS"),
    "Codec per data type for column-wise encoding, e.g., \"INT64:RLE\". Only applied with COLUMNAR_LAYOUT. Set by the optimizer.",
    [](const ConfigLiteral& literal) { return tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{},
    ""};

/// NOLINTEND(bugprone-throwing-static-initialization)


size_t getLastFieldSizeInBytes(const Schema<UnqualifiedUnboundField, Ordered>& schema)
{
    if (std::ranges::empty(schema))
    {
        return 0;
    }
    return std::ranges::prev(std::ranges::end(schema))->getDataType().getSizeInBytesWithNull();
}

std::optional<ColumnarBufferCodec>
createColumnarCodec(const NetworkSinkConfig& config, const Schema<UnqualifiedUnboundField, Ordered>& schema)
{
    if (config.memoryLayout != MemoryLayoutType::COLUMNAR_LAYOUT || config.codecs.empty())
    {
        return std::nullopt;
    }
    const auto columnTypes
        = schema | std::views::transform([](const auto& field) { return field.getDataType(); }) | std::ranges::to<std::vector<DataType>>();
    return ColumnarBufferCodec{columnTypes, parseCodecPerDataType(config.codecs)};
}
}

Schema<QualifiedErasedConfigField, Ordered> NetworkSink::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("NETWORK_SINK"),
        DATA_ENDPOINT,
        BIND,
        CHANNEL,
        SENDER_QUEUE_SIZE,
        MAX_PENDING_ACKS,
        MEMORY_LAYOUT,
        CODECS,
        SinkDescriptor::BACKPRESSURE_UPPER_THRESHOLD,
        SinkDescriptor::BACKPRESSURE_LOWER_THRESHOLD);
}

std::expected<NetworkSinkConfig, Exception> NetworkSinkConfig::fromConfig(const InstantiatedConfig& config)
{
    return NetworkSinkConfig{
        .dataEndpoint = config.get(DATA_ENDPOINT),
        .bind = config.get(BIND),
        .channel = config.get(CHANNEL),
        .senderQueueSize = config.get(SENDER_QUEUE_SIZE),
        .maxPendingAcks = config.get(MAX_PENDING_ACKS),
        .memoryLayout = config.get(MEMORY_LAYOUT),
        .codecs = config.get(CODECS)};
}

NetworkSink::NetworkSink(
    BackpressureController backpressureController, const NetworkSinkConfig& config, const SinkDescriptor& sinkDescriptor)
    : Sink(std::move(backpressureController))
    , tupleSize(getSizeInBytes(*NES::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(sinkDescriptor.getSchema())))
    , lastFieldSize(
          getLastFieldSizeInBytes(*NES::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(sinkDescriptor.getSchema())))
    , memoryLayout(config.memoryLayout)
    , columnarCodec(createColumnarCodec(
          config, *NES::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(sinkDescriptor.getSchema())))
    , backpressureHandler(sinkDescriptor.getBackpressureUpperThreshold(), sinkDescriptor.getBackpressureLowerThreshold())
    , channelId(config.channel)
    , connectionAddr(config.dataEndpoint)
    , thisConnection(config.bind)
    , senderQueueSize(config.senderQueueSize)
    , maxPendingAcks(config.maxPendingAcks)
{
}

void NetworkSink::start(PipelineExecutionContext&)
{
    this->server = sender_instance(thisConnection);
    const NetworkServiceOptions options{
        .sender_queue_size = static_cast<uint32_t>(senderQueueSize),
        .max_pending_acks = static_cast<uint32_t>(maxPendingAcks),
        .receiver_queue_size = 0,
    };
    this->channel = register_sender_channel(*server.value(), connectionAddr, rust::String(channelId), options);
    NES_DEBUG("Sender channel registered: {} (SENDER_QUEUE_SIZE: {}, MAX_PENDING_ACKS: {})", channelId, senderQueueSize, maxPendingAcks);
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

        switch (flush_sender_channel(*this->channel.value()))
        {
            case FlushResult::Flushed: {
                break;
            }
            case FlushResult::Pending: {
                /// The sender network service has pending buffers to send, keep the pipeline alive by emitting an empty buffer
                pec.repeatTask({}, BACKPRESSURE_RETRY_INTERVAL);
                return;
            }
            case FlushResult::Failed: {
                /// Already sent buffers are lost. Stopping regularly would silently drop them.
                this->closed = true;
                throw CannotWriteToSink("NetworkSink channel failed permanently");
            }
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

    if (closed)
    {
        NES_WARNING("Sink is closed dropping buffer: {}-{}", inputBuffer.getSequenceNumber(), inputBuffer.getChunkNumber());
        return;
    }

    auto currentBuffer = std::optional(inputBuffer);
    while (currentBuffer)
    {
        /// Set buffer header
        const SerializedTupleBufferHeader metadata{
            .sequence_number = currentBuffer->getSequenceNumber().getRawValue(),
            .origin_id = currentBuffer->getOriginId().getRawValue(),
            .chunk_number = currentBuffer->getChunkNumber().getRawValue(),
            .number_of_tuples = currentBuffer->getNumberOfTuples(),
            .watermark = currentBuffer->getWatermark().getRawValue(),
            .last_chunk = currentBuffer->isLastChunk()};

        /// Set child buffers
        std::vector<rust::Slice<const uint8_t>> children;
        children.reserve(currentBuffer->getNumberOfChildBuffers());
        for (size_t childIdx = 0; childIdx < currentBuffer->getNumberOfChildBuffers(); ++childIdx)
        {
            auto childBuffer = currentBuffer->loadChildBuffer(ChildBufferIndex(childIdx));
            auto childMemory = childBuffer.getAvailableMemoryArea<const uint8_t>();
            const auto usedChildBytes = childBuffer.getNumberOfTuples();
            const auto childPayload
                = (usedChildBytes > 0 and usedChildBytes <= childMemory.size()) ? childMemory.subspan(0, usedChildBytes) : childMemory;
            children.emplace_back(childPayload);
        }

        const auto bufferMemory = currentBuffer->getAvailableMemoryArea<const uint8_t>();
        /// send_buffer copies the data, so a per-thread scratch buffer can be reused for writing encoded buffers without further allocations per buffer.
        thread_local std::vector<uint8_t> encodingScratch;
        const auto payload = columnarCodec ? columnarCodec->encode(bufferMemory, currentBuffer->getNumberOfTuples(), encodingScratch)
                                           : bufferMemory.subspan(0, getNumberOfUsedBytes(*currentBuffer));
        /// Set data and send over the network
        const auto sendResult
            = send_buffer(*channel.value(), metadata, rust::Slice(payload), rust::Slice<const rust::Slice<const uint8_t>>(children));
        switch (sendResult)
        {
            case SendResult::Closed: {
                /// Future buffers are voided.
                this->closed = true;
                [[maybe_unused]] auto droppedBuffer = backpressureHandler.onFull(*currentBuffer, backpressureController);
                /// Currently there is no way to propagate a query stop without a failure from a sink.
                /// There is no operator that propagates a query stop in upstream direction, so receiving a query stop
                /// from the downstream operator is unexpected, thus failing the query is reasonable.
                throw CannotWriteToSink("NetworkSink channel was closed by the other side or failed permanently");
            }
            case SendResult::Ok: {
                NES_TRACE("Sending buffer {}", currentBuffer->getSequenceNumber());
                /// Sent a buffer, check the backpressure handler to send another one
                currentBuffer = backpressureHandler.onSuccess(*currentBuffer, backpressureController);
                break;
            }
            case SendResult::Full: {
                if (const auto emit = backpressureHandler.onFull(*currentBuffer, backpressureController))
                {
                    pec.repeatTask(*emit, BACKPRESSURE_RETRY_INTERVAL);
                }
                return;
            }
        }
    }
}

size_t NetworkSink::getNumberOfUsedBytes(const TupleBuffer& buffer) const
{
    const auto numberOfTuples = buffer.getNumberOfTuples();
    switch (memoryLayout)
    {
        case MemoryLayoutType::ROW_LAYOUT:
            /// Tuples are stored one after another, so all bytes after the last tuple are unused.
            return numberOfTuples * tupleSize;
        case MemoryLayoutType::COLUMNAR_LAYOUT: {
            /// Every column has a fixed starting offset within the buffer.
            /// There might be some unsed bytes in between columns that we sadly cannot remove without greater effort.
            /// However, we are able to cut off every byte starting from offsetOfLastField + numberOfTuples * lastFieldSize.
            const auto capacity = buffer.getBufferSize() / tupleSize;
            return ((tupleSize - lastFieldSize) * capacity) + (numberOfTuples * lastFieldSize);
        }
    }
    std::unreachable();
}

std::ostream& NetworkSink::toString(std::ostream& str) const
{
    return str << fmt::format("NetworkSink(connectionId: {}, channelId: {})", connectionAddr, channelId);
}

}
