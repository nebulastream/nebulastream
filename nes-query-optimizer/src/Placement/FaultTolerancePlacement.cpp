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

#include <ranges>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <Iterators/BFSIterator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Traits/PlacementTrait.hpp>
#include <NetworkTopology.hpp>
#include <RegionAssignment.hpp>

namespace NES
{

RegionAssignment FTPlacer::apply(const LogicalPlan& placedPlan) const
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
        }
        else
        {
            auto [it, inserted] = regionByTag.try_emplace(*worker.regionAffinityTag, regionCounter);
            if (inserted)
            {
                ++regionCounter;
            }
            regionId = it->second;
        }

        assignment.assignNode(worker.host, regionId);
        assignment.setStrategy(regionId, defaultStrategy);
    }

    if (lastRegionBackupLogging)
    {
        return assignment;
    }

    /// Regions that host at least one network sink, i.e. whose output leaves the node through a network channel.
    /// The decomposition connects each cross-node edge via the first topology path, so every node on that path
    /// except the last one hosts a network sink.
    std::unordered_set<RegionAssignment::RegionId> regionsWithNetworkSink;
    for (const auto& root : placedPlan.getRootOperators())
    {
        for (const auto& op : BFSRange(root))
        {
            const auto opNode = op.getTraitSet().get<PlacementTrait>()->onNode;
            for (const auto& child : op.getChildren())
            {
                const auto childNode = child.getTraitSet().get<PlacementTrait>()->onNode;
                if (childNode == opNode)
                {
                    continue;
                }
                const auto paths = workerCatalog->getTopology().findPaths(childNode, opNode, NetworkTopology::Direction::Downstream);
                if (paths.empty())
                {
                    continue;
                }
                const auto& path = paths.front().path;
                for (const auto& node : path | std::views::take(path.size() - 1))
                {
                    regionsWithNetworkSink.insert(assignment.getRegion(node));
                }
            }
        }
    }

    /// TODO (temp)) disable backup logging at the last regions
    for (auto& [regionId, strategy] : assignment.getRegionToStrategy())
    {
        if (not regionsWithNetworkSink.contains(regionId))
        {
            strategy = RegionStrategy::DEDUPLICATE_ONLY;
        }
    }

    return assignment;
}
}
