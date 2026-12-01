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

#include <cstdint>
#include <memory>
#include <ostream>
#include <stop_token>
#include <string>
#include <unordered_map>
#include <utility>
#include <Configurations/Descriptor.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Tracing.hpp>
#include <fmt/format.h>
#include <nes-network-bindings/lib.h>
#include <rust/cxx.h>
#include <ErrorHandling.hpp>

namespace NES
{

NetworkSource::NetworkSource(const SourceDescriptor& sourceDescriptor)
    : channelId(sourceDescriptor.getFromConfig(ConfigParametersNetworkSource::CHANNEL))
    , receiverQueueSize(sourceDescriptor.getFromConfig(ConfigParametersNetworkSource::RECEIVER_QUEUE_SIZE))
    , isRegionBridge(sourceDescriptor.getFromConfig(ConfigParametersNetworkSource::IS_REGION_BRIDGE))
    , deduplicate(sourceDescriptor.getFromConfig(ConfigParametersNetworkSource::DEDUPLICATE))
    , regionStrategy(fromString(sourceDescriptor.getFromConfig(ConfigParametersNetworkSource::REGION_STRATEGY)))
    , backupPath(sourceDescriptor.getFromConfig(ConfigParametersNetworkSource::BACKUP_PATH))
    , checkpointIntervalMs(sourceDescriptor.getFromConfig(ConfigParametersNetworkSource::CHECKPOINT_INTERVAL_MS))
    , skipBackupWrite(sourceDescriptor.getFromConfig(ConfigParametersNetworkSource::SKIP_BACKUP_WRITE))
    , receiverServer(receiver_instance(sourceDescriptor.getFromConfig(ConfigParametersNetworkSource::BIND)))
{
}

std::ostream& NetworkSource::toString(std::ostream& str) const
{
    return str << fmt::format("NetworkSource({})", channelId);
}

namespace
{
FTRegionStrategy toFTRegionStrategy(const RegionStrategy strategy)
{
    switch (strategy)
    {
        case RegionStrategy::DEDUPLICATE_ONLY:
            return FTRegionStrategy::DeduplicateOnly;
        case RegionStrategy::BACKUP_ONLY:
            return FTRegionStrategy::BackupOnly;
        case RegionStrategy::ZERO_STATE_CHECKPOINTING:
            return FTRegionStrategy::ZeroStateCheckpointing;
        case RegionStrategy::STATEFUL_CHECKPOINTING:
            return FTRegionStrategy::StatefulCheckpointing;
    }
    throw std::runtime_error("unknown ft region strategy");
}
}

void NetworkSource::open(std::shared_ptr<AbstractBufferProvider> provider)
{
    this->bufferProvider = std::move(provider);
    const NetworkServiceOptions options{
        .sender_queue_size = 0,
        .max_pending_acks = 0,
        .receiver_queue_size = static_cast<uint32_t>(receiverQueueSize),
    };

    const NetworkSourceFTOptions ftOptions{
        .is_region_bridge = isRegionBridge,
        .deduplicate = deduplicate,
        .region_strategy = toFTRegionStrategy(regionStrategy),
        .backup_path = backupPath,
        .checkpoint_interval_ms = checkpointIntervalMs,
        .skip_backup_write = skipBackupWrite,
    };
    this->channel = register_receiver_channel(*receiverServer, rust::String(channelId), ftOptions, options);
    NES_DEBUG("Receiver channel registered: {}", channelId);
}

Source::FillTupleBufferResult NetworkSource::fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken)
{
    PRECONDITION(channel, "Network Source was opened multiple times");
    PRECONDITION(bufferProvider, "Network Source was opened without a buffer provider");
    TupleBufferBuilder builder(tupleBuffer, *bufferProvider);

    /// If the source is requested to shutdown the network channel is closed, which will interrupt the call to receive_buffer.
    const std::stop_callback callback(stopToken, [this] { interrupt_receive(**channel); });

    if (receive_buffer(**channel, builder))
    {
        Tracing::appendTrace(tupleBuffer, "network_source");
        return FillTupleBufferResult::withBytes(tupleBuffer.getNumberOfTuples()); /// Received one buffer
    }

    /// Receive Buffer has failed, which means that the queue was closed.
    /// The SourceThread logic will figure out if the queue was closed by an external source (i.e. the other side of the network connection)
    /// or because of a stop_request.
    NES_INFO(
        "NetworkSource {} received EOS/stop signal (stop_requested: {})",
        channelId,
        stopToken.stop_requested());
    return FillTupleBufferResult::eos(); /// End of Stream
}

void NetworkSource::close()
{
    PRECONDITION(channel.has_value(), "Network Source was closed multiple times or never opened");
    close_receiver_channel(std::move(*channel));
    NES_DEBUG("Receiver channel closed: {}", channelId);
}

DescriptorConfig::Config NetworkSource::validateAndFormat(std::unordered_map<std::string, std::string> config)
{
    return DescriptorConfig::validateAndFormat<ConfigParametersNetworkSource>(std::move(config), name());
}

}
