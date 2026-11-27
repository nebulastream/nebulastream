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

#pragma once

#include <cstddef>
#include <memory>
#include <optional>
#include <ostream>
#include <stop_token>
#include <string>
#include <unordered_map>
#include <Configurations/Descriptor.hpp>
#include <Configurations/Validation/EndpointValidation.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/UUID.hpp>
#include <nes-network-bindings/lib.h>
#include <rust/cxx.h>
#include <RegionStrategy.hpp>

namespace NES
{

class NetworkSource final : public Source
{
public:
    static const std::string& name()
    {
        static const std::string Instance = "Network";
        return Instance;
    }

    explicit NetworkSource(const SourceDescriptor& sourceDescriptor);
    ~NetworkSource() override = default;

    NetworkSource(const NetworkSource&) = delete;
    NetworkSource& operator=(const NetworkSource&) = delete;
    NetworkSource(NetworkSource&&) = delete;
    NetworkSource& operator=(NetworkSource&&) = delete;

    FillTupleBufferResult fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken) override;
    void open(std::shared_ptr<AbstractBufferProvider> provider) override;
    void close() override;

    [[nodiscard]] bool addsMetadata() const override { return true; }

    static DescriptorConfig::Config validateAndFormat(std::unordered_map<std::string, std::string> config);

    [[nodiscard]] std::ostream& toString(std::ostream& str) const override;

private:
    bool fillBuffer(TupleBuffer& tupleBuffer, size_t& numReceivedBytes);

    std::string channelId;
    size_t receiverQueueSize;
    bool isRegionBridge;
    bool deduplicate;
    RegionStrategy regionStrategy;
    std::string backupPath;
    uint32_t checkpointIntervalMs;
    bool skipBackupWrite;
    std::optional<rust::Box<ReceiverDataChannel>> channel;
    rust::Box<ReceiverNetworkService> receiverServer;
    std::shared_ptr<AbstractBufferProvider> bufferProvider;
};

/// NOLINTBEGIN(cert-err58-cpp)
struct ConfigParametersNetworkSource
{
    static inline const DescriptorConfig::ConfigParameter<std::string> CHANNEL{
        "CHANNEL",
        std::nullopt,
        [](const std::unordered_map<std::string, std::string>& config) -> std::optional<std::string>
        {
            auto value = DescriptorConfig::tryGet(CHANNEL, config);
            if (value && !stringToUUID(*value))
            {
                NES_ERROR("NetworkSource: channel must be a valid UUID, got: {}", *value);
                return std::nullopt;
            }
            return value;
        }};

    static inline const DescriptorConfig::ConfigParameter<std::string> BIND{
        "BIND",
        std::nullopt,
        [](const std::unordered_map<std::string, std::string>& config) -> std::optional<std::string>
        {
            auto value = DescriptorConfig::tryGet(BIND, config);
            if (value && !EndpointValidation{}.isValid(*value))
            {
                NES_ERROR("NetworkSource: bind must be host:port format, got: {}", *value);
                return std::nullopt;
            }
            return value;
        }};

    /// Per-channel receiver queue size override. 0 means use the worker-level default.
    /// When a user explicitly sets receiver_queue_size=0, the lambda rejects it with an error.
    /// The default value (0) is returned directly by the config system, bypassing the lambda.
    static inline const DescriptorConfig::ConfigParameter<size_t> RECEIVER_QUEUE_SIZE{
        "RECEIVER_QUEUE_SIZE",
        size_t{0},
        [](const std::unordered_map<std::string, std::string>& config) -> std::optional<size_t>
        {
            auto value = DescriptorConfig::tryGet(RECEIVER_QUEUE_SIZE, config);
            if (value && *value == 0)
            {
                NES_ERROR("NetworkSource: receiver_queue_size must be > 0 when explicitly set");
                return std::nullopt;
            }
            return value;
        }};

    static inline const DescriptorConfig::ConfigParameter<bool> IS_REGION_BRIDGE{
        "IS_REGION_BRIDGE",
        false,
        [](const std::unordered_map<std::string, std::string>& config) -> std::optional<bool>
        { return DescriptorConfig::tryGet(IS_REGION_BRIDGE, config); }};

    static inline const DescriptorConfig::ConfigParameter<bool> DEDUPLICATE{
        "DEDUPLICATE",
        false,
        [](const std::unordered_map<std::string, std::string>& config) -> std::optional<bool>
        { return DescriptorConfig::tryGet(DEDUPLICATE, config); }};

    static inline const DescriptorConfig::ConfigParameter<std::string> REGION_STRATEGY{
        "REGION_STRATEGY",
        std::string(toString(RegionStrategy::BACKUP_ONLY)),
        [](const std::unordered_map<std::string, std::string>& config) -> std::optional<std::string>
        {
            auto value = DescriptorConfig::tryGet(REGION_STRATEGY, config);
            fromString(*value); //check
            return value;
        }};

    static inline const DescriptorConfig::ConfigParameter<std::string> BACKUP_PATH{
        "BACKUP_PATH",
        std::string{},
        [](const std::unordered_map<std::string, std::string>& config) -> std::optional<std::string>
        { return DescriptorConfig::tryGet(BACKUP_PATH, config); }};

    static inline const DescriptorConfig::ConfigParameter<uint32_t> CHECKPOINT_INTERVAL_MS{
        "CHECKPOINT_INTERVAL_MS",
        uint32_t{5000},
        [](const std::unordered_map<std::string, std::string>& config)
        { return DescriptorConfig::tryGet(CHECKPOINT_INTERVAL_MS, config); }};

    static inline const DescriptorConfig::ConfigParameter<bool> SKIP_BACKUP_WRITE{
        "SKIP_BACKUP_WRITE",
        false,
        [](const std::unordered_map<std::string, std::string>& config) { return DescriptorConfig::tryGet(SKIP_BACKUP_WRITE, config); }};

    static inline std::unordered_map<std::string, DescriptorConfig::ConfigParameterContainer> parameterMap
        = DescriptorConfig::createConfigParameterContainerMap(
            SourceDescriptor::parameterMap,
            CHANNEL,
            BIND,
            RECEIVER_QUEUE_SIZE,
            IS_REGION_BRIDGE,
            DEDUPLICATE,
            REGION_STRATEGY,
            BACKUP_PATH,
            CHECKPOINT_INTERVAL_MS,
            SKIP_BACKUP_WRITE);
};

/// NOLINTEND(cert-err58-cpp)

}
