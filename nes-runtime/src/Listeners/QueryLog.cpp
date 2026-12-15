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

#include <Listeners/QueryLog.hpp>

#include <chrono>
#include <optional>
#include <ostream>
#include <ranges>
#include <string>
#include <utility>
#include <vector>
#include <algorithm>

#include <magic_enum/magic_enum.hpp>

#include <Identifiers/Identifiers.hpp>
#include <Runtime/QueryTerminationType.hpp>
#include <ErrorHandling.hpp>
#include <QueryStatus.hpp>

namespace NES
{

QueryStatusChange::QueryStatusChange(Exception exception, std::chrono::system_clock::time_point timestamp)
    : state(QueryStatus::Failed), timestamp(timestamp), exception(exception)
{
}

inline std::ostream& operator<<(std::ostream& os, const QueryStatusChange& statusChange)
{
    os << magic_enum::enum_name(statusChange.state) << " : " << std::chrono::system_clock::to_time_t(statusChange.timestamp);
    if (statusChange.exception.has_value())
    {
        os << " with exception: " + std::string(statusChange.exception.value().what());
    }
    return os;
}

bool QueryLog::logSourceTermination(QueryId, OriginId, QueryTerminationType, std::chrono::system_clock::time_point)
{
    /// TODO #34: part of redesign of single node worker
    return true; /// nop
}

bool QueryLog::logQueryFailure(const QueryId queryId, const Exception exception, const std::chrono::system_clock::time_point timestamp)
{
    QueryStatusChange statusChange(exception, timestamp);

    if (const auto log = queryStatusLog.wlock(); log->contains(queryId))
    {
        auto& changes = (*log)[queryId];
        const auto pos = std::ranges::upper_bound(
            changes,
            statusChange,
            [](const QueryStatusChange& lhs, const QueryStatusChange& rhs) { return lhs.timestamp < rhs.timestamp; });
        changes.emplace(pos, std::move(statusChange));
        return true;
    }
    return false;
}

bool QueryLog::logQueryStatusChange(const QueryId queryId, QueryStatus status, const std::chrono::system_clock::time_point timestamp)
{
    QueryStatusChange statusChange(std::move(status), timestamp);

    const auto log = queryStatusLog.wlock();
    auto& changes = (*log)[queryId];
    const auto pos = std::ranges::upper_bound(
        changes, statusChange, [](const QueryStatusChange& lhs, const QueryStatusChange& rhs) { return lhs.timestamp < rhs.timestamp; });
    changes.emplace(pos, std::move(statusChange));
    return true;
}

bool QueryLog::registerQuery(const QueryId& queryId, const std::chrono::system_clock::time_point timestamp)
{
    const auto log = queryStatusLog.wlock();
    return log->try_emplace(queryId, Log{QueryStatusChange{QueryStatus::Registered, timestamp}}).second;
}

void QueryLog::removeQuery(const QueryId& queryId)
{
    queryStatusLog.wlock()->erase(queryId);
}

std::optional<QueryLog::Log> QueryLog::getLogForQuery(QueryId queryId) const
{
    const auto log = queryStatusLog.rlock();
    if (const auto it = log->find(queryId); it != log->end())
    {
        return it->second;
    }
    return std::nullopt;
}

namespace
{
std::optional<LocalQueryStatusSnapshot> getQueryStatusImpl(const auto& log, const QueryId& queryId)
{
    if (const auto queryLog = log->find(queryId); queryLog != log->end())
    {
        /// Unfortunately the multithreaded nature of the query engine cannot guarantee event ordering.
        /// We handle out-of-order events by keeping the most recent timestamp for each event type.
        /// Final state is determined by priority: Failed > Stopped > Running > Started > Registered.
        LocalQueryStatusSnapshot status;
        status.queryId = queryId;

        for (const auto& statusChange : queryLog->second)
        {
            switch (statusChange.state)
            {
                case QueryStatus::Failed:
                    status.metrics.stop = statusChange.timestamp;
                    status.metrics.error = statusChange.exception;
                    break;
                case QueryStatus::Stopped:
                    status.metrics.stop = statusChange.timestamp;
                    break;
                case QueryStatus::Started:
                    status.metrics.start = statusChange.timestamp;
                    break;
                case QueryStatus::Running:
                    status.metrics.running = statusChange.timestamp;
                    break;
                case QueryStatus::Registered:
                    break;
            }
        }

        /// Determine state based on available metrics and timestamps
        auto state = QueryStatus::Registered;
        if (status.metrics.error.has_value())
        {
            state = QueryStatus::Failed;
        }
        else if (status.metrics.stop.has_value())
        {
            state = QueryStatus::Stopped;
        }
        else if (status.metrics.running.has_value())
        {
            state = QueryStatus::Running;
        }
        else if (status.metrics.start.has_value())
        {
            state = QueryStatus::Started;
        }
        status.state = state;
        return status;
    }
    return std::nullopt;
}
}

std::optional<LocalQueryStatusSnapshot> QueryLog::getQueryStatus(const QueryId& queryId) const
{
    const auto log = queryStatusLog.rlock();
    return getQueryStatusImpl(log, queryId);
}

std::vector<LocalQueryStatusSnapshot> QueryLog::getStatus() const
{
    const auto queryStatusLogLocked = queryStatusLog.rlock();
    std::vector<LocalQueryStatusSnapshot> summaries;
    summaries.reserve(queryStatusLogLocked->size());
    for (const auto& id : std::views::keys(*queryStatusLogLocked))
    {
        summaries.emplace_back(getQueryStatusImpl(queryStatusLogLocked, id).value());
    }
    return summaries;
}

std::vector<std::pair<QueryId, QueryStatusChange>> QueryLog::getQueryChangesBetween(const std::chrono::system_clock::time_point after, const std::chrono::system_clock::time_point until) const
{
    std::vector<std::pair<QueryId, QueryStatusChange>> changes;
    {
        const auto log = queryStatusLog.rlock();
        for (const auto& [queryId, queryChanges] : *log)
        {
            /// The changes of a query are sorted by timestamp, so the window is one contiguous range.
            const auto first = std::ranges::lower_bound(queryChanges, after, {}, &QueryStatusChange::timestamp);
            const auto last = std::ranges::lower_bound(queryChanges, until, {}, &QueryStatusChange::timestamp);
            for (const auto& change : std::ranges::subrange(first, last))
            {
                changes.emplace_back(queryId, change);
            }
        }
    }
    std::ranges::sort(changes, {}, [](const auto& entry) { return entry.second.timestamp; });
    return changes;
}
}
