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

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <ostream>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongTypeFormat.hpp> ///NOLINT(misc-include-cleaner)
#include <fmt/format.h>
#include <fmt/ranges.h>

namespace NES
{

/// Implements a network graph.
/// For each node, stores upstream and downstream nodes, enabling traversal in both directions.
/// Provides utility methods, such as retrieving paths between two nodes.
class NetworkTopology
{
    struct Node
    {
        std::vector<Host> upstreamNodes;
        std::vector<Host> downstreamNodes;

        friend std::ostream& operator<<(std::ostream& os, const Node& node)
        {
            return os << fmt::format(
                       "Edges(downstream: [{}], upstream: [{}])",
                       fmt::join(node.downstreamNodes, ", "),
                       fmt::join(node.upstreamNodes, ", "));
        }
    };

    std::unordered_map<Host, Node> graph;
    std::map<Host, std::map<Host, float>> dist;
    std::map<Host, std::map<Host, std::optional<Host>>> prev;

public:
    [[nodiscard]] std::vector<Host> getUpstreamNodesOf(const Host& node) const;
    [[nodiscard]] std::vector<Host> getDownstreamNodesOf(const Host& node) const;

    /// Return the shortest path from `src` to `dest` in NetworkTopology if available.
    ///     return an empty list if no path exists between the two hosts.
    [[nodiscard]] std::vector<Host> getPath(const Host& src, const Host& dest) const;

    /// Returns true if a valid path exists from host `src` to Host `dest` in NetworkTopology
    [[nodiscard]] bool hasPath(const Host& src, const Host& dest) const;

    /// Returns distance between `src` and `dest` if path exists, otherwise std::nullopt
    [[nodiscard]] std::optional<float> getDistance(const Host& src, const Host& dest) const;

    [[nodiscard]] size_t size() const { return graph.size(); }

    [[nodiscard]] auto begin() const { return graph.cbegin(); }

    [[nodiscard]] auto end() const { return graph.cend(); }

    [[nodiscard]] bool contains(const Host& id) const { return graph.contains(id); }

    static NetworkTopology create(const std::vector<Host>& nodes, const std::vector<std::pair<Host, Host>>& edges);
};
}
