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

#include <NetworkTopology.hpp>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <ostream>
#include <ranges>
#include <unordered_map>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <Identifiers/Identifiers.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{

/// Floyd-Warshall algorithm (see https://en.wikipedia.org/wiki/Floyd%E2%80%93Warshall_algorithm)
/// Time complexity: O(|nodes| ^3) --> Could be a limitation with 1000+ nodes, but other all pairs shortest path algorithms are only
///     in sparse graphs better. When we scale to such deployments, we should switch to greedy algorithms.
std::map<Host, std::map<Host, std::optional<Host>>>
computeShortestPath(const std::vector<Host>& nodes, const std::vector<std::pair<Host, Host>>& edges)
{
    std::map<Host, size_t> indexMap;
    const auto numNodes = nodes.size();

    constexpr auto noPredecessor = std::numeric_limits<size_t>::max();
    std::vector<std::vector<float>> distance(numNodes, std::vector<float>(numNodes, INFINITY));
    std::vector<std::vector<size_t>> prev(numNodes, std::vector<size_t>(numNodes, noPredecessor));

    for (size_t i = 0; i < nodes.size(); i++)
    {
        indexMap[nodes.at(i)] = i;
    }

    for (const auto& [src, dest] : edges)
    {
        distance.at(indexMap.at(src)).at(indexMap.at(dest)) = 1;
        prev.at(indexMap.at(src)).at(indexMap.at(dest)) = indexMap.at(src);
    }

    for (size_t nodeI = 0; nodeI < nodes.size(); nodeI++)
    {
        distance.at(nodeI).at(nodeI) = 0;
        prev.at(nodeI).at(nodeI) = nodeI;
    }

    for (size_t nodeK = 0; nodeK < nodes.size(); nodeK++)
    {
        for (size_t nodeI = 0; nodeI < nodes.size(); nodeI++)
        {
            for (size_t nodeJ = 0; nodeJ < nodes.size(); nodeJ++)
            {
                if (distance.at(nodeI).at(nodeJ) > distance.at(nodeI).at(nodeK) + distance.at(nodeK).at(nodeJ))
                {
                    distance.at(nodeI).at(nodeJ) = distance.at(nodeI).at(nodeK) + distance.at(nodeK).at(nodeJ);
                    prev.at(nodeI).at(nodeJ) = prev.at(nodeK).at(nodeJ);
                }
            }
        }
    }

    std::map<Host, std::map<Host, std::optional<Host>>> predecessorMap;
    for (const auto& nodeI : nodes)
    {
        for (const auto& nodeJ : nodes)
        {
            const auto prevNode = prev.at(indexMap.at(nodeI)).at(indexMap.at(nodeJ));
            predecessorMap[nodeI][nodeJ] = prevNode != noPredecessor ? std::make_optional(nodes.at(prevNode)) : std::nullopt;
        }
    }

    return predecessorMap;
}
}

NetworkTopology NetworkTopology::create(const std::vector<Host>& nodes, const std::vector<std::pair<Host, Host>>& edges)
{
    NetworkTopology topology;

    for (const auto& node : nodes)
    {
        topology.graph.emplace(node, Node{.upstreamNodes = {}, .downstreamNodes = {}});
    }
    for (const auto& [upstream, downstream] : edges)
    {
        if (!topology.graph.contains(upstream))
        {
            throw InvalidTopology("link [[{}] -> [{}]] references node {} which does not exist", upstream, downstream, upstream);
        }

        if (!topology.graph.contains(downstream))
        {
            throw InvalidTopology("link [[{}] -> [{}]] references node {} which does not exist", upstream, downstream, downstream);
        }

        if (upstream == downstream)
        {
            throw InvalidTopology("self reference in link [[{}] -> [{}]] detected", upstream, downstream);
        }

        topology.graph[upstream].downstreamNodes.emplace_back(downstream);
        topology.graph[downstream].upstreamNodes.emplace_back(upstream);
    }


    topology.prev = computeShortestPath(nodes, edges);

    return topology;
}

std::vector<Host> NetworkTopology::getUpstreamNodesOf(const Host& node) const
{
    if (graph.contains(node))
    {
        return graph.at(node).upstreamNodes;
    }
    return {};
}

std::vector<Host> NetworkTopology::getDownstreamNodesOf(const Host& node) const
{
    if (graph.contains(node))
    {
        return graph.at(node).downstreamNodes;
    }
    return {};
}

std::vector<Host> NetworkTopology::getPath(const Host& src, const Host& dest) const
{
    PRECONDITION(graph.contains(src), "The source [{}] must be part of the topology", src);
    PRECONDITION(graph.contains(dest), "The dest [{}] must be part of the topology", dest);

    if (!this->prev.at(src).at(dest).has_value())
    {
        return {};
    }

    Host next = dest;

    std::vector<Host> path;

    path.emplace_back(next);

    while (src != next)
    {
        const auto& predecessor = prev.at(src).at(next);
        INVARIANT(predecessor.has_value(), "Floyd-Warshall guarantees a predecessor on the path from [{}] to [{}]", src, next);
        next = predecessor.value();
        path.emplace_back(next);
    }

    std::ranges::reverse(path);
    return path;
}

bool NetworkTopology::hasPath(const Host& src, const Host& dest) const
{
    PRECONDITION(graph.contains(src), "The source [{}] must be part of the topology", src);
    PRECONDITION(graph.contains(dest), "The dest [{}] must be part of the topology", dest);
    return this->prev.at(src).at(dest).has_value();
}

std::optional<float> NetworkTopology::getDistance(const Host& src, const Host& dest) const
{
    PRECONDITION(graph.contains(src), "The source [{}] must be part of the topology", src);
    PRECONDITION(graph.contains(dest), "The dest [{}] must be part of the topology", dest);

    const auto path = getPath(src, dest);
    if (path.empty())
    {
        return std::nullopt;
    }

    return static_cast<float>(path.size() - 1);
}

}
