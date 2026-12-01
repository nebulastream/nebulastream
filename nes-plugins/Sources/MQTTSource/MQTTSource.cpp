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

#include <MQTTSource.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <ranges>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/Source.hpp>
#include <Util/EventTrace.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/UUID.hpp>
#include <Util/Variant.hpp>
#include <fmt/ranges.h>
#include <magic_enum/magic_enum.hpp>
#include <mqtt/client.h>
#include <mqtt/exception.h>
#include <mqtt/message.h>
#include <mqtt/reason_code.h>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
std::string generateClientId(std::string clientId)
{
    if (clientId == GENERATE_CLIENT_ID_TOKEN)
    {
        return UUIDToString(generateUUID());
    }
    return clientId;
}

std::optional<std::chrono::milliseconds> parseFlushingInterval(int64_t flushingIntervalMs)
{
    if (flushingIntervalMs == 0)
    {
        return std::nullopt;
    }
    return std::chrono::milliseconds(flushingIntervalMs);
}

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<std::string> SERVER_URI{Identifier::parse("SERVER_URI"), "The MQTT broker URI"};

const ConfigField<std::string> CLIENT_ID{
    Identifier::parse("CLIENT_ID"), "The MQTT client ID (leave default to auto-generate)", std::string{GENERATE_CLIENT_ID_TOKEN}};

const ConfigField<std::string> TOPIC{Identifier::parse("TOPIC"), "The MQTT topic to subscribe to"};

const ConfigField<int64_t> FLUSH_INTERVAL_MS{
    Identifier::parse("FLUSH_INTERVAL_MS"),
    "Interval in ms between tuple buffer flushes; 0 disables periodic flushing",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<int64_t>(literal, expectedType<int64_t>())
            .and_then(narrowConfigValue<int64_t, int64_t, std::numeric_limits<int64_t>::max(), 0>);
    },
    int64_t{0}};

const ConfigField<int64_t> QOS{
    Identifier::parse("QOS"),
    "MQTT QoS level (0, 1, or 2)",
    [](const ConfigLiteral& literal) -> std::expected<int64_t, Exception>
    {
        auto value = tryGetOr<int64_t>(literal, expectedType<int64_t>());
        if (!value)
        {
            return std::unexpected{value.error()};
        }
        if (*value != 0 && *value != 1 && *value != 2)
        {
            return std::unexpected{InvalidConfigParameter("MQTTSource: QoS must be 0, 1, or 2")};
        }
        return value;
    },
    int64_t{1}};

const ConfigField<std::string> IMPLICIT_MESSAGE_DELIMITER{
    Identifier::parse("IMPLICIT_MESSAGE_DELIMITER"), "Delimiter appended to each received message", std::string{"\n"}};

const ConfigField<bool> LOG_MESSAGES{Identifier::parse("LOG_MESSAGES"), "Log received messages", false};
/// NOLINTEND(bugprone-throwing-static-initialization)
}

Schema<QualifiedErasedConfigField, Ordered> MQTTSource::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("MQTT_SOURCE"), SERVER_URI, CLIENT_ID, TOPIC, FLUSH_INTERVAL_MS, QOS, IMPLICIT_MESSAGE_DELIMITER, LOG_MESSAGES);
}

std::expected<MQTTSourceConfig, Exception> MQTTSourceConfig::fromConfig(const InstantiatedConfig& config)
{
    return MQTTSourceConfig{
        .serverURI = config.get(SERVER_URI),
        .clientId = config.get(CLIENT_ID),
        .topic = config.get(TOPIC),
        .qos = config.get(QOS),
        .flushIntervalMs = config.get(FLUSH_INTERVAL_MS),
        .implicitMessageDelimiter = config.get(IMPLICIT_MESSAGE_DELIMITER),
        .logMessages = config.get(LOG_MESSAGES),
    };
}

MQTTSource::MQTTSource(const MQTTSourceConfig& config)
    : serverURI(config.serverURI)
    , clientId(generateClientId(config.clientId))
    , topic(config.topic)
    , qos(static_cast<int32_t>(config.qos))
    , flushingInterval(parseFlushingInterval(config.flushIntervalMs))
    , implicitMessageDelimiter(config.implicitMessageDelimiter)
    , logMessages(config.logMessages)
{
}

std::ostream& MQTTSource::toString(std::ostream& str) const
{
    str << "\nMQTTSource(";
    str << "\n  serverURI: " << serverURI;
    str << "\n  clientId: " << clientId;
    str << "\n  topic: " << topic;
    str << "\n  qos: " << qos;
    str << ")\n";
    return str;
}

void MQTTSource::open(std::shared_ptr<AbstractBufferProvider>)
{
    NES_INFO("Opening MQTTSource at {} using clientId: {}.", serverURI, clientId);
    client = std::make_unique<mqtt::client>(serverURI, clientId);

    try
    {
        client->start_consuming();

        const auto connectResponse = client->connect();
        NES_INFO("Connected to MQTT broker: {}. Version: {}", connectResponse.get_server_uri(), connectResponse.get_mqtt_version());

        const auto subscribeResponse = client->subscribe(topic, qos);
        auto codes = subscribeResponse.get_reason_codes()
            | std::views::transform([](const mqtt::ReasonCode& code) { return magic_enum::enum_name(code); });
        NES_INFO("Subscribed to topic response codes: [\"{}\"]", fmt::join(codes, ","));
    }
    catch (const mqtt::exception& e)
    {
        throw CannotOpenSource(e.what());
    }
}

Source::FillTupleBufferResult MQTTSource::fillTupleBuffer(NES::TupleBuffer& tupleBuffer, const std::stop_token& stopToken)
{
    size_t tbOffset = 0;
    const auto tbSize = tupleBuffer.getBufferSize();
    std::string_view payload;
    auto nextFlush = flushingInterval.transform([](auto flush) { return std::chrono::system_clock::now() + flush; });

    /// If there is a stashed payload, consume it first
    if (!payloadStash.empty())
    {
        NES_EVENT(if (EventTrace::sourceState.firstData == 0) { EventTrace::sourceState.firstData = stashReceived; });
        payload = payloadStash.consume(tbSize);
        writePayloadToBuffer(payload, tupleBuffer, tbOffset);
    }

    /// When the stashed payload is larger than a single TB, we skip the loop
    while (tbOffset < tbSize && !stopToken.stop_requested())
    {
        if (nextFlush.transform([](auto flush) { return flush < std::chrono::system_clock::now(); }).value_or(true))
        {
            if (tbOffset == 0)
            {
                nextFlush = flushingInterval.transform([](auto flush) { return std::chrono::system_clock::now() + flush; });
            }
            else
            {
                break;
            }
        }

        if (!client->is_connected())
        {
            throw CannotReadFromSource("Connection lost");
        }

        mqtt::const_message_ptr message;
        if (nextFlush.has_value())
        {
            /// Interrupt the read
            const std::stop_callback stopCallback(stopToken, [&]() { client->stop_consuming(); });
            if (!client->try_consume_message_until(&message, *nextFlush))
            {
                continue;
            }
        }
        else
        {
            /// Interrupt the read
            const std::stop_callback stopCallback(stopToken, [&]() { client->stop_consuming(); });
            message = client->consume_message();
        }

        if (!message)
        {
            NES_DEBUG("Wakeup Signal received");
            continue;
        }

        NES_EVENT(const auto received = EventTrace::now(); if (EventTrace::sourceState.firstData == 0) {
            EventTrace::sourceState.firstData = received;
        });
        const auto& receivedPayload = message->get_payload();
        if (logMessages)
        {
            NES_INFO("Received MQTT message on topic '{}': '{}'", message->get_topic(), receivedPayload);
        }
        if (!implicitMessageDelimiter.empty())
        {
            auto delimitedPayload = receivedPayload;
            delimitedPayload.append(implicitMessageDelimiter);
            writePayloadToBuffer(delimitedPayload, tupleBuffer, tbOffset);
        }
        else
        {
            payload = receivedPayload;
            writePayloadToBuffer(payload, tupleBuffer, tbOffset);
        }
        /// The stash is empty before each message, so a stash now holds the remainder of this message.
        NES_EVENT(if (!payloadStash.empty()) { stashReceived = received; });
    }
    return FillTupleBufferResult::withBytes(std::min(tbOffset, tbSize));
}

/// Write the message payload to the tuple buffer
/// @return the offset in the TB after writing the payload
void MQTTSource::writePayloadToBuffer(const std::string_view payload, TupleBuffer& tb, size_t& tbOffset)
{
    const auto tbSize = tb.getBufferSize();
    /// If the payload fits into the TB, write it
    if (tbOffset + payload.size() <= tbSize)
    {
        std::memcpy(tb.getAvailableMemoryArea().data() + tbOffset, payload.data(), payload.size());
        tbOffset += payload.size();
        return;
    }

    /// Otherwise, split. Write the prefix to the TB and stash the remainder
    const auto prefixSize = tbSize - tbOffset;
    std::memcpy(tb.getAvailableMemoryArea().data() + tbOffset, payload.data(), prefixSize);

    payloadStash.stash(std::string_view{payload.data() + prefixSize, payload.size() - prefixSize});
    tbOffset = tbSize;
}

void MQTTSource::close()
{
    if (!client->is_connected())
    {
        return;
    }
    try
    {
        client->unsubscribe(topic);
        client->disconnect();
    }
    catch (const mqtt::exception& e)
    {
        NES_WARNING("{}", e.what());
    }
}

}
