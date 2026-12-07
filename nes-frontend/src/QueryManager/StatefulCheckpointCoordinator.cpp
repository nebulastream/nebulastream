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

#include <QueryManager/StatefulCheckpointCoordinator.hpp>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Sinks/NetworkSink.hpp>
#include <Sources/NetworkSource.hpp>
#include <Util/Logger/Logger.hpp>
#include <CheckpointEpochs.hpp>

namespace NES
{
namespace
{
/// Time between the completion of a checkpoint and the start of the next one
constexpr std::chrono::milliseconds STATEFUL_CHECKPOINT_INTERVAL{1000};
/// Time between two polls of the sender channels while waiting for a checkpoint to complete
constexpr std::chrono::milliseconds EPOCH_POLLING_INTERVAL{20};
/// Time between two attempts of a failed request
constexpr std::chrono::milliseconds REQUEST_RETRY_INTERVAL{50};

using Clock = std::chrono::system_clock;
using ChannelsByNode = std::unordered_map<Host, std::vector<std::string>>;

struct BridgeChannels
{
    /// Region bridges into the region; their gateways start the checkpoint of an epoch.
    ChannelsByNode receivers;
    /// Region bridges out of the region; an epoch is checkpointed once all of them completed it.
    ChannelsByNode senders;
};

/// Sleeps for `duration`, but wakes up early once a stop is requested. Returns false if a stop was requested.
bool sleepFor(const std::stop_token& stopToken, const std::chrono::milliseconds duration)
{
    std::mutex mutex;
    std::condition_variable_any wakeup;
    std::unique_lock lock(mutex);
    wakeup.wait_for(lock, stopToken, duration, [] { return false; });
    return !stopToken.stop_requested();
}

uint64_t toMillis(const Clock::time_point timePoint)
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(timePoint.time_since_epoch()).count();
}

BridgeChannels collectBridgeChannels(const std::vector<LocalQuery*>& regionQueries)
{
    BridgeChannels channels;
    for (auto* query : regionQueries)
    {
        const auto host = query->getHost();
        for (const auto& source : getOperatorByType<SourceDescriptorLogicalOperator>(query->getLocalPlan()))
        {
            const auto descriptor = source.get().getSourceDescriptor();
            const auto channel = descriptor.tryGetFromConfig(ConfigParametersNetworkSource::CHANNEL);
            if (channel && descriptor.tryGetFromConfig(ConfigParametersNetworkSource::IS_REGION_BRIDGE).value_or(false))
            {
                channels.receivers[host].push_back(*channel);
            }
        }
        for (const auto& sink : getOperatorByType<SinkLogicalOperator>(query->getLocalPlan()))
        {
            const auto descriptor = sink.get().getSinkDescriptor();
            if (!descriptor)
            {
                continue;
            }
            const auto channel = descriptor->tryGetFromConfig(ConfigParametersNetworkSink::CHANNEL);
            if (channel && descriptor->tryGetFromConfig(ConfigParametersNetworkSink::IS_REGION_BRIDGE).value_or(false))
            {
                channels.senders[host].push_back(*channel);
            }
        }
    }
    return channels;
}

/// Rolls `epoch` on all receiver channels, with one helper thread per node. Failed requests are retried until they succeed.
/// Returns false if a stop was requested before all requests succeeded.
bool rollEpoch(
    const std::stop_token& stopToken,
    const RegionAssignment::RegionId region,
    const uint64_t epoch,
    const ChannelsByNode& receivers,
    const BackendLookup& backendLookup)
{
    {
        std::vector<std::jthread> helpers;
        helpers.reserve(receivers.size());
        for (const auto& [host, channels] : receivers)
        {
            helpers.emplace_back(
                [&stopToken, &backendLookup, &host, &channels, region, epoch]
                {
                    std::vector<ChannelEpochRoll> rolls;
                    rolls.reserve(channels.size());
                    for (const auto& channel : channels)
                    {
                        rolls.push_back(ChannelEpochRoll{.channel = channel, .epoch = epoch});
                    }
                    while (!stopToken.stop_requested())
                    {
                        try
                        {
                            auto result = backendLookup(host).rollEpochs(rolls);
                            if (result)
                            {
                                return;
                            }
                            NES_WARNING("Region {}: rolling epoch {} on {} failed, retrying: {}", region, epoch, host, result.error().what());
                        }
                        catch (const std::exception& exception)
                        {
                            NES_WARNING("Region {}: rolling epoch {} on {} failed, retrying: {}", region, epoch, host, exception.what());
                        }
                        sleepFor(stopToken, REQUEST_RETRY_INTERVAL);
                    }
                });
        }
    } /// joins the helpers
    return !stopToken.stop_requested();
}

/// Polls the sender channels of a node once. Returns the latest completion timestamp of its channels if all of them
/// completed `epoch`, otherwise nullopt (also if the request failed; it is retried with the next poll).
std::optional<Clock::time_point> pollNode(
    const RegionAssignment::RegionId region,
    const uint64_t epoch,
    const Host& host,
    const std::vector<std::string>& channels,
    const BackendLookup& backendLookup)
{
    try
    {
        auto collected = backendLookup(host).collectEpochs(channels);
        if (!collected)
        {
            NES_WARNING("Region {}: collecting epochs on {} failed, retrying: {}", region, host, collected.error().what());
            return std::nullopt;
        }
        std::optional<Clock::time_point> latest;
        for (const auto& [channel, completed] : *collected)
        {
            if (!completed || completed->epoch < epoch)
            {
                return std::nullopt;
            }
            latest = std::max(latest.value_or(completed->completedAt), completed->completedAt);
        }
        return latest;
    }
    catch (const std::exception& exception)
    {
        NES_WARNING("Region {}: collecting epochs on {} failed, retrying: {}", region, host, exception.what());
        return std::nullopt;
    }
}

/// Polls all nodes with sender channels in parallel (one helper thread per node) until each of them completed `epoch`.
/// Returns the latest completion timestamp of any sender channel, or nullopt if a stop was requested before.
std::optional<Clock::time_point> awaitEpoch(
    const std::stop_token& stopToken,
    const RegionAssignment::RegionId region,
    const uint64_t epoch,
    const Clock::time_point start,
    const ChannelsByNode& senders,
    const BackendLookup& backendLookup)
{
    std::vector<const std::pair<const Host, std::vector<std::string>>*> pending;
    for (const auto& node : senders)
    {
        pending.push_back(&node);
    }

    Clock::time_point latest = start;
    while (!pending.empty())
    {
        if (!sleepFor(stopToken, EPOCH_POLLING_INTERVAL))
        {
            return std::nullopt;
        }

        /// every helper writes only its own slot
        std::vector<std::optional<Clock::time_point>> completedAt(pending.size());
        {
            std::vector<std::jthread> helpers;
            helpers.reserve(pending.size());
            for (size_t i = 0; i < pending.size(); ++i)
            {
                helpers.emplace_back([&, i] { completedAt[i] = pollNode(region, epoch, pending[i]->first, pending[i]->second, backendLookup); });
            }
        } /// joins the helpers

        std::vector<const std::pair<const Host, std::vector<std::string>>*> stillPending;
        for (size_t i = 0; i < pending.size(); ++i)
        {
            if (completedAt[i])
            {
                latest = std::max(latest, *completedAt[i]);
            }
            else
            {
                stillPending.push_back(pending[i]);
            }
        }
        pending = std::move(stillPending);
    }
    return latest;
}
}

void runStatefulCheckpointCoordinator(
    const std::stop_token& stopToken,
    const RegionAssignment::RegionId region,
    const std::vector<LocalQuery*>& regionQueries,
    const BackendLookup& backendLookup)
{
    /// TODO the protocol only synchronizes the checkpoints of the region; crash recovery from a checkpoint is not supported yet
    const auto [receivers, senders] = collectBridgeChannels(regionQueries);
    NES_INFO(
        "Region {}: stateful checkpoint coordinator started with receiver channels on {} nodes and sender channels on {} nodes",
        region,
        receivers.size(),
        senders.size());

    if (senders.empty())
    {
        /// Nothing could confirm that an epoch of the region completed, so its receiver channels never start a checkpoint.
        NES_INFO("Region {}: no sender bridge channels, no checkpoints are taken", region);
        return;
    }
    if (receivers.empty())
    {
        /// Without receiver channels no checkpoint can be started, so no sender channel would ever complete an epoch.
        NES_INFO("Region {}: no receiver bridge channels, no checkpoints are taken", region);
        return;
    }

    uint64_t epoch = 0;
    while (sleepFor(stopToken, STATEFUL_CHECKPOINT_INTERVAL))
    {
        const auto start = Clock::now();
        NES_INFO("Region {}: starting checkpoint of epoch {} at {}ms", region, epoch, toMillis(start));

        if (!rollEpoch(stopToken, region, epoch, receivers, backendLookup))
        {
            break;
        }
        const auto completed = awaitEpoch(stopToken, region, epoch, start, senders, backendLookup);
        if (!completed)
        {
            break;
        }

        NES_INFO(
            "Region {}: checkpoint of epoch {} completed at {}ms, took {}ms",
            region,
            epoch,
            toMillis(*completed),
            std::chrono::duration_cast<std::chrono::milliseconds>(*completed - start).count());
        ++epoch;
        //std::cout << "epoch " << std::endl;
    }
    NES_INFO("Region {}: stateful checkpoint coordinator stopped at epoch {}", region, epoch);
}

}
