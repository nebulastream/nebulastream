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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <optional>
#include <ostream>
#include <ranges>
#include <string>
#include <unordered_map>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Util/Logger/Formatter.hpp>
#include <ErrorHandling.hpp>
#include <LocalQuery.hpp>
#include <QueryId.hpp>
#include <RegionAssignment.hpp>
#include <QueryStatus.hpp>
#include <WorkerStatus.hpp>

namespace NES
{
using DistributedQueryId = NESStrongStringType<struct DistributedQueryId_, "invalid">;
DistributedQueryId getNextDistributedQueryId();

class DistributedException : public std::exception
{
    std::unordered_map<Host, std::vector<Exception>> errors;
    std::string errorMessage;

public:
    explicit DistributedException(std::unordered_map<Host, std::vector<Exception>> errors);

    std::string& what() noexcept { return errorMessage; }

    [[nodiscard]] const std::unordered_map<Host, std::vector<Exception>>& details() const { return errors; }

    std::unordered_map<Host, std::vector<Exception>>& details() { return errors; }

    [[nodiscard]] const char* what() const noexcept override { return errorMessage.c_str(); }

    friend std::ostream& operator<<(std::ostream& os, const Exception& exc);
};

struct DistributedQueryMetrics
{
    std::optional<std::chrono::system_clock::time_point> start;
    std::optional<std::chrono::system_clock::time_point> running;
    std::optional<std::chrono::system_clock::time_point> stop;
    std::optional<DistributedException> error;
};

/// Computed (not stored) global state of a distributed query, derived from individual
/// local query statuses across all workers. Determined by getGlobalQueryStatus() on each status poll.
enum class DistributedQueryStatus : uint8_t
{
    Registered, /// all local queries have been registered
    Running, /// all local queries have been started and are currently running. none of them has stopped
    PartiallyStopped, /// all local queries have been started and are currently running, and at least one of them has stopped
    Stopped, /// all local queries have stopped
    Failed, /// at least one local query has failed
    Unreachable, /// at least one worker has not responded
};

struct DistributedWorkerStatus
{
    std::unordered_map<Host, std::expected<WorkerStatus, Exception>> workerStatus;
};

struct DistributedQueryStatusSnapshot
{
    /// A Distributed Query is deployed onto multiple Worker nodes, referenced by their Host.
    /// Each worker may host multiple independent local queries for the same distributed query.
    /// There are two kinds of failures per query that are used here. The Expected may contain an exception
    /// encountered when fetching the query status (i.e., the worker is not reachable). The LocalQueryStatusSnapshot
    /// may include a failure encountered by the worker node during query processing (e.g., bad input format)
    std::unordered_map<Host, std::unordered_map<QueryId, std::expected<LocalQueryStatusSnapshot, Exception>>> localStatusSnapshots;
    DistributedQueryId queryId{DistributedQueryId::INVALID};

    /// Reports a distributed query state based on the individual query states. See @DistributedQueryStatus for more information.
    [[nodiscard]] DistributedQueryStatus getGlobalQueryStatus() const;

    /// Reports the encountered exception per worker node. There might be multiple local queries running on a single worker, so there
    /// might be multiple errors per worker.
    [[nodiscard]] std::unordered_map<Host, std::vector<Exception>> getExceptions() const;

    /// Combines all exceptions into a single exception. In the case where there are multiple
    /// exceptions, they are grouped into a single DistributedFailure exception which contains
    /// the individual exceptions. If there is just a single exception, the exception is returned
    /// directly.
    [[nodiscard]] std::optional<DistributedException> coalesceException() const;

    /// Returns the combined query metrics object:
    /// start: minimum of all local start timestamps
    /// running: minimum of all local running timestamps
    /// stop: maximum of all local stop timestamps
    /// errors: coalesceException
    [[nodiscard]] DistributedQueryMetrics coalesceQueryMetrics() const;
};

class DistributedQuery
{
    DistributedQueryId id = DistributedQueryId(DistributedQueryId::INVALID);
    bool completed = false;

    std::unordered_map<Host, std::vector<LocalQuery>> localQueries;

    std::unordered_map<Host, std::vector<LocalQuery*>> upstreamQueries;
    std::vector<LocalQuery*> sinkQueries;
    RegionAssignment regionAssignment;

    /// Query topology is lost after placement and may at some point change at query runtime
    /// iterate over sinks of local queries to reconstruct the graph of local queries
    void reconstructDistributedQueryGraph();

public:

    void setCompleted() { completed = true; }

    bool checkQueryCompletion();

    [[nodiscard]] auto iterate()
    {
        return localQueries
            | std::views::transform(
                   [](auto& queriesPerWorker)
                   {
                       return queriesPerWorker.second
                           | std::views::transform(
                                  [&queriesPerWorker](auto& query) -> decltype(auto) { return std::tie(queriesPerWorker.first, query); });
                   })
            | std::views::join;
    }

    auto getDistributedQueryId() const { return id; }

    auto& getLocalQueries() { return localQueries; }

    auto& getUpstreamQueries() { return upstreamQueries; }

    auto& getSinkQueries() { return sinkQueries; }

    [[nodiscard]] const RegionAssignment& getRegionAssignment() const { return regionAssignment; }

    friend std::ostream& operator<<(std::ostream& os, const DistributedQuery& query);
    DistributedQuery() = default;

    explicit DistributedQuery(
        DistributedQueryId id, std::unordered_map<Host, std::vector<LocalQuery>> localQueries, RegionAssignment regionAssignment = {});
};

std::ostream& operator<<(std::ostream& ostream, const DistributedQuery& query);
std::ostream& operator<<(std::ostream& ostream, const DistributedQueryStatus& status);
}

FMT_OSTREAM(NES::DistributedQueryStatus);
FMT_OSTREAM(NES::DistributedQuery);
