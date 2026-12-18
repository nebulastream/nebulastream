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

#include <Sources/NetworkSource.hpp>

#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <ostream>
#include <ranges>
#include <span>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Enums/EnumWrapper.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Configurations/Validation/EndpointValidation.hpp>
#include <DataTypes/DataType.hpp>
#include <Identifiers/Identifier.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/Source.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/MemoryLayoutType.hpp>
#include <Util/UUID.hpp>
#include <Util/Variant.hpp>
#include <fmt/format.h>
#include <nes-network-bindings/lib.h>
#include <rust/cxx.h>
#include <ColumnarBufferCodec.hpp>
#include <ErrorHandling.hpp>
#include <NetworkBindings.hpp>

namespace NES
{

namespace
{

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<std::string> CHANNEL{
    Identifier::parse("CHANNEL"),
    "UUID of the network channel",
    [](const ConfigLiteral& literal)
    {
        return NES::tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](const std::string& value) -> std::expected<std::string, Exception>
                {
                    if (!stringToUUID(value))
                    {
                        return std::unexpected{InvalidConfigParameter("NetworkSource: channel must be a valid UUID, got: {}", value)};
                    }
                    return value;
                });
    }};

const ConfigField<std::string> BIND{
    Identifier::parse("BIND"),
    "host:port endpoint the receiver network service binds to",
    [](const ConfigLiteral& literal)
    {
        return NES::tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](const std::string& value) -> std::expected<std::string, Exception>
                {
                    if (!EndpointValidation{}.isValid(value))
                    {
                        return std::unexpected{InvalidConfigParameter("NetworkSource: bind must be host:port format, got: {}", value)};
                    }
                    return value;
                });
    }};

/// Per-channel receiver queue size override. 0 means use the worker-level default.
/// When a user explicitly sets receiver_queue_size=0, the lambda rejects it with an error.
/// The default value (0) is returned directly by the config system, bypassing the lambda.
const ConfigField<size_t> RECEIVER_QUEUE_SIZE{
    Identifier::parse("RECEIVER_QUEUE_SIZE"),
    ""
    "Per-channel receiver queue size override. 0 means use the worker-level default. Cannot be set to 0 explicitly by the user."
    "",
    [](const ConfigLiteral& literal)
    {
        /// Integer literals are always passed down signed; lower into size_t.
        return NES::tryGetOr<int64_t>(literal, expectedType<size_t>())
            .and_then(narrowConfigValue<int64_t, size_t>)
            .and_then(
                [](const size_t value) -> std::expected<size_t, Exception>
                {
                    if (value == 0)
                    {
                        return std::unexpected{
                            InvalidConfigParameter("NetworkSource: receiver_queue_size must be > 0 when explicitly set")};
                    }
                    return value;
                });
    },
    size_t{0}};
const ConfigField<MemoryLayoutType> MEMORY_LAYOUT{
    Identifier::parse("MEMORY_LAYOUT"),
    "Memory layout of the produced buffers [ROW_LAYOUT|COLUMNAR_LAYOUT]. Set by the optimizer if codecs are used.",
    [](const ConfigLiteral& literal)
    {
        return NES::tryGetOr<std::string>(literal, expectedType<std::string>())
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
    "Codec per data type for column-wise decoding, e.g., \"INT64:RLE\". Must match the NetworkSink. Set by the optimizer.",
    [](const ConfigLiteral& literal) { return NES::tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{},
    ""};

/// NOLINTEND(bugprone-throwing-static-initialization)

std::optional<ColumnarBufferCodec>
createColumnarCodec(const NetworkSourceConfig& config, const Schema<UnqualifiedUnboundField, Ordered>& schema)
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

Schema<QualifiedErasedConfigField, Ordered> NetworkSource::getConfigSchema()
{
    return createConfigSchema(Identifier::parse("NETWORK_SOURCE"), CHANNEL, BIND, RECEIVER_QUEUE_SIZE, MEMORY_LAYOUT, CODECS);
}

std::expected<NetworkSourceConfig, Exception> NetworkSourceConfig::fromConfig(const InstantiatedConfig& config)
{
    return NetworkSourceConfig{
        .channel = config.get(CHANNEL),
        .bind = config.get(BIND),
        .receiverQueueSize = config.get(RECEIVER_QUEUE_SIZE),
        .memoryLayout = config.get(MEMORY_LAYOUT),
        .codecs = config.get(CODECS)};
}

NetworkSource::NetworkSource(const NetworkSourceConfig& config, const SourceDescriptor& descriptor)
    : channelId(config.channel)
    , receiverQueueSize(config.receiverQueueSize)
    , receiverServer(receiver_instance(config.bind))
    , columnarCodec(createColumnarCodec(config, descriptor.getSchema()))
{
    if (columnarCodec)
    {
        /// setData is called after setMetadata, so the number of tuples is already set.
        columnarDecoder = [this](const std::span<const uint8_t> data, TupleBuffer& buffer)
        { columnarCodec->decode(data, buffer.getNumberOfTuples(), buffer.getAvailableMemoryArea<uint8_t>()); };
    }
}

std::ostream& NetworkSource::toString(std::ostream& str) const
{
    return str << fmt::format("NetworkSource({})", channelId);
}

void NetworkSource::open(std::shared_ptr<AbstractBufferProvider> provider)
{
    this->bufferProvider = std::move(provider);
    const NetworkServiceOptions options{
        .sender_queue_size = 0,
        .max_pending_acks = 0,
        .receiver_queue_size = static_cast<uint32_t>(receiverQueueSize),
    };
    this->channel = register_receiver_channel(*receiverServer, rust::String(channelId), options);
    NES_DEBUG("Receiver channel registered: {}", channelId);
}

Source::FillTupleBufferResult NetworkSource::fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken)
{
    PRECONDITION(channel, "Network Source was opened multiple times");
    PRECONDITION(bufferProvider, "Network Source was opened without a buffer provider");
    TupleBufferBuilder builder(tupleBuffer, *bufferProvider, columnarCodec ? &columnarDecoder : nullptr);

    /// If the source is requested to shutdown the network channel is closed, which will interrupt the call to receive_buffer.
    const std::stop_callback callback(stopToken, [this] { interrupt_receive(**channel); });

    if (receive_buffer(**channel, builder))
    {
        return FillTupleBufferResult::withBytes(tupleBuffer.getNumberOfTuples()); /// Received one buffer
    }

    /// Receive Buffer has failed, which means that the queue was closed.
    /// The SourceThread logic will figure out if the queue was closed by an external source (i.e. the other side of the network connection)
    /// or because of a stop_request.
    return FillTupleBufferResult::eos(); /// End of Stream
}

void NetworkSource::close()
{
    PRECONDITION(channel.has_value(), "Network Source was closed multiple times or never opened");
    close_receiver_channel(std::move(*channel));
    NES_DEBUG("Receiver channel closed: {}", channelId);
}

}
