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
#include <thread>
#include <unordered_set>
#include <vector>
#include <DistributedQuery.hpp>

namespace NES
{

class QueryManager;

enum class RecoveryMode
{
    SUBTREE,
    FULL_REGION,
};

class QuerySupervisor
{
public:
    QuerySupervisor(
        QueryManager& queryManager,
        folly::Synchronized<DistributedQuery>& distributedQuery,
        RecoveryMode recoveryMode = RecoveryMode::SUBTREE)
        : queryManager(queryManager), syncDistributedQuery(distributedQuery), recoveryMode(recoveryMode)
    {
    }

    void begin();

    ~QuerySupervisor()
    {
        coordinatorThread.request_stop();
        if (coordinatorThread.joinable())
        {
            coordinatorThread.join();
        }
        stopRegionSupervisors();
        heartbeatThreads.clear();
    }

private:
    void spawnSupervisor();
    void spawnHeartbeatThreads();
    void spawnRegionSupervisors();
    void regionSupervisor(std::stop_token st, RegionAssignment::RegionId region, std::vector<LocalQuery*>& regionQueries);
    std::unordered_set<LocalQuery*> collectQueriesToRestart(
        DistributedQuery& query,
        RegionAssignment::RegionId region,
        std::vector<LocalQuery*>& members,
        std::unordered_set<LocalQuery*>& missingQueries);
    void collectQueriesToRestartDFS(DistributedQuery& query, LocalQuery* root, std::unordered_set<LocalQuery*>& queriesToRestart);
    void rewriteInternalChannels(const std::unordered_set<LocalQuery*>& queries);
    void restartQueries(const std::unordered_set<LocalQuery*>& queries);
    std::unordered_set<LocalQuery*> findMissingQueries(std::vector<LocalQuery*>& regionQueries);
    void stopRegionSupervisors();

    QueryManager& queryManager;
    folly::Synchronized<DistributedQuery>& syncDistributedQuery;
    std::jthread coordinatorThread;
    std::vector<std::jthread> regionThreads;
    /// One stateful checkpoint coordinator per region with the stateful checkpointing strategy
    std::vector<std::jthread> checkpointThreads;
    std::vector<std::jthread> heartbeatThreads;
    RecoveryMode recoveryMode;
};


}