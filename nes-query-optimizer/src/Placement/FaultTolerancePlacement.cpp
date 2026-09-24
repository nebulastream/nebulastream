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

#include <Placement/FaultTolerancePlacement.hpp>

#include <string>
#include <unordered_map>
#include <RegionAssignment.hpp>
#include <Plans/LogicalPlan.hpp>

namespace NES
{

static const auto DEFAULT_STRATEGY = RegionStrategy::ZERO_STATE_CHECKPOINTING;

RegionAssignment FTPlacer::apply(const LogicalPlan&) const
{
    RegionAssignment assignment;
    RegionAssignment::RegionId regionCounter = 0;
    std::unordered_map<std::string, RegionAssignment::RegionId> regionByTag;

    for (auto& worker : workerCatalog->getAllWorkers())
    {
        RegionAssignment::RegionId regionId = 0;
        if (!worker.regionAffinityTag.has_value())
        {
            regionId = regionCounter++;
        } else
        {
            auto [it, inserted] = regionByTag.try_emplace(*worker.regionAffinityTag, regionCounter);
            if (inserted)
            {
                ++regionCounter;
            }
            regionId = it->second;
        }

        assignment.assignNode(worker.host, regionId);
        assignment.setStrategy(regionId, DEFAULT_STRATEGY);
    }

    return assignment;
}
}
