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

#include <WorkerCatalog.hpp>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <ranges>
#include <string>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <SingleNodeWorkerConfiguration.hpp>
#include <WorkerConfig.hpp>

namespace NES
{

WorkerCatalog::WorkerCatalog(const std::vector<WorkerConfig>& workers)
{
    for (const auto& [host, data, capacity, downstream, config, regionAffinityTag] : workers)
    {
        this->addWorker(host, data, capacity, downstream, config, regionAffinityTag);
    }
}

bool WorkerCatalog::addWorker(
    const Host& host,
    std::string dataAddress,
    Capacity maxOperators,
    const std::vector<Host>& downstream,
    SingleNodeWorkerConfiguration config,
    std::optional<std::string> regionAffinityTag)
{
    const bool added = workers
                           .try_emplace(
                               host,
                               WorkerConfig{
                                   .host = host,
                                   .dataAddress = std::move(dataAddress),
                                   .maxOperators = maxOperators,
                                   .downstream = downstream,
                                   .config = std::move(config),
                                   .regionAffinityTag = std::move(regionAffinityTag)})
                           .second;
    if (added)
    {
        topology.addNode(host, downstream);
        ++version;
    }
    return added;
}

std::optional<WorkerConfig> WorkerCatalog::removeWorker(const Host& hostAddr)
{
    if (const auto node = workers.extract(hostAddr); not node.empty())
    {
        topology.removeNode(hostAddr);
        ++version;
        return std::move(node.mapped());
    }
    return std::nullopt;
}

[[nodiscard]] std::optional<WorkerConfig> WorkerCatalog::getWorker(const Host& hostAddr) const
{
    if (workers.contains(hostAddr))
    {
        return workers.at(hostAddr);
    }
    return std::nullopt;
}

size_t WorkerCatalog::size() const
{
    return workers.size();
}

NetworkTopology WorkerCatalog::getTopology() const
{
    return topology; /// Copy constructor creates a snapshot
}

std::vector<WorkerConfig> WorkerCatalog::getAllWorkers() const
{
    return workers | std::views::values | std::ranges::to<std::vector<WorkerConfig>>();
}

uint64_t WorkerCatalog::getVersion() const
{
    return version;
}

}
