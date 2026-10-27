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

#include <unordered_map>
#include <Identifiers/Identifiers.hpp>
#include <ErrorHandling.hpp>
#include <RegionStrategy.hpp>

namespace NES
{

class RegionAssignment
{
public:
    using RegionId = uint64_t;

    void assignNode(const Host& node, const RegionId region)
    {
        nodeToRegion.insert_or_assign(node, region);
    }

    void setStrategy(const RegionId region, const RegionStrategy strategy)
    {
        regionToStrategy.insert_or_assign(region, strategy);
    }

    RegionId getRegion(const Host& node) const
    {
        const auto it = nodeToRegion.find(node);
        return it->second;
    }

    RegionStrategy getStrategy(const RegionId region) const
    {
        const auto it = regionToStrategy.find(region);
        return it->second;
    }

    bool isRegionBridge(const Host& upstream, const Host& downstream) const
    {
        return getRegion(upstream) != getRegion(downstream);
    }

    std::unordered_map<Host, RegionId>& getNodeToRegion() { return nodeToRegion; }

    std::unordered_map<RegionId, RegionStrategy>& getRegionToStrategy() { return regionToStrategy; }

private:
    std::unordered_map<Host, RegionId> nodeToRegion;
    std::unordered_map<RegionId, RegionStrategy> regionToStrategy;
};

}
