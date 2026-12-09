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
#include <cstdint>
#include <functional>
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

NetworkTopology NetworkTopology::create(const std::vector<Host>& nodes, const std::vector<std::pair<Host, Host>>& edges)
{
    NetworkTopology topology;

    std::map<Host, std::map<Host, float>> distance;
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


    /// Floyd-Warshall algorithm (see https://en.wikipedia.org/wiki/Floyd%E2%80%93Warshall_algorithm)
    /// Time complexity: O(|nodes| ^3) --> Could be a limitation with 1000+ nodes, but other all pairs shortest path algorithms are only
    ///     in sparse graphs better. When we scale to such deployments, we should switch to greedy algorithms.

    for (const auto& nodeI : nodes)
    {
        for (const auto& nodeJ : nodes)
        {
            distance[nodeI][nodeJ] = INFINITY;
            topology.prev[nodeI][nodeJ] = std::nullopt;
        }
    }

    for (const auto& [src, dest] : edges)
    {
        distance.at(src).at(dest) = 1;
        topology.prev.at(src).at(dest) = src;
    }

    for (const auto& node : nodes)
    {
        distance.at(node).at(node) = 0;
        topology.prev.at(node).at(node) = node;
    }

    for (const auto& nodeK : nodes)
    {
        for (const auto& nodeI : nodes)
        {
            for (const auto& nodeJ : nodes)
            {
                if (distance.at(nodeI).at(nodeJ) > distance.at(nodeI).at(nodeK) + distance.at(nodeK).at(nodeJ))
                {
                    distance.at(nodeI).at(nodeJ) = distance.at(nodeI).at(nodeK) + distance.at(nodeK).at(nodeJ);
                    topology.prev.at(nodeI).at(nodeJ) = topology.prev.at(nodeK).at(nodeJ);
                }
            }
        }
    }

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
