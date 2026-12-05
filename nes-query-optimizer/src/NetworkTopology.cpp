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
#include <optional>
#include <ostream>
#include <ranges>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <Util/PlanRenderer.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>

#include <Identifiers/Identifiers.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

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


    /// Floyd-Warshall algorithm (see https://en.wikipedia.org/wiki/Floyd%E2%80%93Warshall_algorithm)

    for (const auto& nodeI : nodes)
    {
        for (const auto& nodeJ : nodes)
        {
            topology.dist[nodeI][nodeJ] = INFINITY;
            topology.prev[nodeI][nodeJ] = std::nullopt;
        }
    }

    for (const auto& [src, dest] : edges)
    {
        topology.dist[src][dest] = 1;
        topology.prev[src][dest] = src;
    }

    for (const auto& node : nodes)
    {
        topology.dist[node][node] = 0;
        topology.prev[node][node] = node;
    }

    for (const auto& nodeK : nodes)
    {
        for (const auto& nodeI : nodes)
        {
            for (const auto& nodeJ : nodes)
            {
                if (topology.dist[nodeI][nodeJ] > topology.dist[nodeI][nodeK] + topology.dist[nodeK][nodeJ])
                {
                    topology.dist[nodeI][nodeJ] = topology.dist[nodeI][nodeK] + topology.dist[nodeK][nodeJ];
                    topology.prev[nodeI][nodeJ] = topology.prev[nodeK][nodeJ];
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
    PRECONDITION(graph.contains(src) && graph.contains(dest), "Both source [{}] and dest [{}] must be part of the topology", src, dest);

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
    PRECONDITION(graph.contains(src) && graph.contains(dest), "Both source [{}] and dest [{}] must be part of the topology", src, dest);
    return this->prev.at(src).at(dest).has_value();
}

std::optional<float> NetworkTopology::getDistance(const Host& src, const Host& dest) const
{
    PRECONDITION(graph.contains(src) && graph.contains(dest), "Both source [{}] and dest [{}] must be part of the topology", src, dest);
    if (!prev.at(src).at(dest).has_value())
    {
        return std::nullopt;
    }

    return dist.at(src).at(dest);
}

struct TopologyNodeWrapper
{
    /// Non-owning view into NetworkTopology for PlanRenderer.
    /// Uses pointer instead of reference to allow copy assignment (required by std::deque in PlanRenderer).
    /// Pointer is safe because TopologyNodeWrapper only exists during renderTopology()
    /// where the NetworkTopology is guaranteed to outlive the wrapper.
    const NetworkTopology* graph;
    Host id;
};
}
