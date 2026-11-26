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

#include <chrono>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <QueryManager/QueryManagementUtils.hpp>
#include <QueryManager/QueryManager.hpp>
#include <QueryManager/QuerySupervisor.hpp>
#include <Rules/PlanVisitor.hpp>
#include <Sinks/NetworkSink.hpp>
#include <Sources/NetworkSource.hpp>
#include <Util/UUID.hpp>
#include <FaultSimulator.hpp>

namespace NES
{
namespace
{
constexpr std::chrono::milliseconds HEARTBEAT_TIMEOUT{1000};

}

void QuerySupervisor::begin()
{
    spawnRepairThread();
    spawnHeartbeatThreads();
}

void QuerySupervisor::spawnHeartbeatThreads()
{
    auto distributedQuery = syncDistributedQuery.wlock();
    for (auto& [worker, localQueries] : distributedQuery->getLocalQueries())
    {
        for (auto& localQuery : localQueries)
        {
            heartbeatThreads.emplace_back(
                [this, &localQuery](std::stop_token st)
                {
                    // TODO this is kinda bad practice because we let the local query objects escape the synchronization
                    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
                    while (!st.stop_requested())
                    {
                        /// periodically check the status of the local query
                        QueryManagementUtils::checkLocalQueryStatus(localQuery, queryManager.backends.at(localQuery.getHost()));
                        std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    }
                });
        }
    }
}

void QuerySupervisor::spawnRepairThread()
{
    repairThread = std::jthread(
        [this](std::stop_token st)
        {
            bool recoveryFlag = false;
            while (!st.stop_requested())
            {
                if (!recoveryFlag)
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                } else
                {
                    // After the first missing query, wait just little longer for more missing queries (clustered failures)
                    std::this_thread::sleep_for(std::chrono::milliseconds(100));
                }

                auto distributedQuery = syncDistributedQuery.tryWLock();

                if (st.stop_requested())
                {
                    // avoid going into another iteration after the query was stopped
                    return;
                }

                if (!distributedQuery)
                {
                    continue;
                }

                /// check if query has finished (either succesful or failed); if so, tear down and stop the supervisor threads
                if (distributedQuery->checkQueryCompletion())
                {
                    std::vector<std::jthread> stopThreads{};
                    for (auto [_, query] : distributedQuery->iterate())
                    {
                        stopThreads.emplace_back(
                            QueryManagementUtils::stopLocalQuery(query, queryManager.backends.at(query.getHost()), false));
                    }
                    stopThreads.clear();
                    heartbeatThreads.clear();
                    return;
                }

                /// check if any queries are missing
                /// missing query = worker crashed and has restarted
                auto missingQueries = findMissingQueries(distributedQuery);
                if (missingQueries.empty())
                {
                    continue;
                }

                if (!recoveryFlag)
                {
                    recoveryFlag = true;
                    continue;
                }
                recoveryFlag = false;

                /// collect recovery set by collecting all local queries in the same regions
                std::unordered_set<LocalQuery*> queriesToRestart = collectQueriesToRestart(distributedQuery, missingQueries);
                rewriteInternalChannels(queriesToRestart);
                restartQueries(std::move(queriesToRestart));
            }
        });
}

std::unordered_set<LocalQuery*> QuerySupervisor::findMissingQueries(DistributedQueryGuard& guard)
{
    std::unordered_set<LocalQuery*> missingQueries;

    for (auto [host, query] : guard->iterate())
    {
        if (query.isMissing() || query.hasTimedOut(HEARTBEAT_TIMEOUT))
        {
            missingQueries.insert(&query);
        }
    }
    return missingQueries;
}

std::unordered_set<LocalQuery*>
QuerySupervisor::collectQueriesToRestart(DistributedQueryGuard& guard, std::unordered_set<LocalQuery*>& missingQueries)
{
    auto& regions = guard->getRegionAssignment();
    std::unordered_set<LocalQuery*> queriesToRestart;

    if (recoveryMode == RecoveryMode::SUBTREE)
    {
        /// Subtree rollback
        for (auto* missingQuery : missingQueries)
        {
            collectQueriesToRestartDFS(guard, missingQuery, queriesToRestart);
        }
        return queriesToRestart;
    } else
    {
        /// Full region rollback
        std::unordered_set<RegionAssignment::RegionId> regionsToRestart;
        for (auto* missingQuery : missingQueries)
        {
            regionsToRestart.insert(regions.getRegion(missingQuery->getHost()));
        }

        for (auto [host, query] : guard->iterate())
        {
            if (regionsToRestart.contains(regions.getRegion(host)))
            {
                queriesToRestart.insert(&query);
            }
        }
        return queriesToRestart;
    }
}

void QuerySupervisor::collectQueriesToRestartDFS(
    DistributedQueryGuard& guard, LocalQuery* root, std::unordered_set<LocalQuery*>& queriesToRestart)
{
    auto& regions = guard->getRegionAssignment();
    if (queriesToRestart.contains(root))
    {
        return;
    }
    queriesToRestart.insert(root);

    // TODO maybe improve host lookup
    auto dataAddr = Host(queryManager.backends.getWorkerCatalog()->getWorker(root->getHost()).value().dataAddress);
    if (!guard->getUpstreamQueries().contains(dataAddr))
    {
        return; // found source node
    }

    for (auto* upstreamQuery : guard->getUpstreamQueries().at(dataAddr))
    {
        if (regions.getRegion(dataAddr) == regions.getRegion(upstreamQuery->getHost()))
        {
            collectQueriesToRestartDFS(guard, upstreamQuery, queriesToRestart);
        }
    }
}


void QuerySupervisor::rewriteInternalChannels(const std::unordered_set<LocalQuery*>& queries)
{
    /// Regions are restarted as a whole, so both endpoints of every region internal (= non-bridge) channel are in `queries`.
    /// Whichever endpoint is visited first assigns the new id; the other one picks it up from the map.
    std::unordered_map<std::string, std::string> newChannelIds;
    auto newChannelId = [&newChannelIds](const std::string& channel)
    {
        auto [it, inserted] = newChannelIds.try_emplace(channel);
        if (inserted)
        {
            it->second = UUIDToString(generateUUID());
        }
        return it->second;
    };

    PlanVisitor<> visitor{PlanVisitor<>::FunctionUpAlt3{
        [&](const LogicalOperator& op, std::vector<LogicalOperator> children) -> PlanVisitor<>::UpResult
        {
            auto rebuilt = op.withChildren(std::move(children));
            if (auto source = rebuilt.tryGetAs<SourceDescriptorLogicalOperator>())
            {
                auto descriptor = source->get().getSourceDescriptor();
                if (descriptor.tryGetFromConfig(ConfigParametersNetworkSource::IS_REGION_BRIDGE) == false)
                {
                    auto channel = newChannelId(descriptor.getFromConfig(ConfigParametersNetworkSource::CHANNEL));
                    return LogicalOperator{source->get().withUpdatedConfig(ConfigParametersNetworkSource::CHANNEL, channel)};
                }
            }
            if (auto sink = rebuilt.tryGetAs<SinkLogicalOperator>(); sink && sink->get().getSinkDescriptor())
            {
                auto descriptor = *sink->get().getSinkDescriptor();
                if (descriptor.tryGetFromConfig(ConfigParametersNetworkSink::IS_REGION_BRIDGE) == false)
                {
                    descriptor.setConfig(ConfigParametersNetworkSink::CHANNEL, newChannelId(descriptor.getFromConfig(ConfigParametersNetworkSink::CHANNEL)));
                    return LogicalOperator{sink->get().withSinkDescriptor(std::move(descriptor))};
                }
            }
            return rebuilt;
        }}};

    for (auto* query : queries)
    {
        query->getLocalPlan() = visitor.apply(query->getLocalPlan());
        for (auto& channel : query->getNetworkSourceChannels())
        {
            if (auto it = newChannelIds.find(channel); it != newChannelIds.end())
            {
                channel = it->second;
            }
        }
    }
}

void QuerySupervisor::restartQueries(const std::unordered_set<LocalQuery*>& queries)
{
    std::vector<std::jthread> repairThreads;
    for (auto query : queries)
    {
        auto& backend = queryManager.backends.at(query->getHost());
        repairThreads.emplace_back(
            std::jthread(
                [query, &backend]
                {
                    QueryManagementUtils::stopLocalQuery(*query, backend, false).join();
                    QueryManagementUtils::restartLocalQuery(*query, backend).join();
                }));
    }
    repairThreads.clear();
}

}
