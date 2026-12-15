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

#include <algorithm>
#include <chrono>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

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
LocalQueryStatusSnapshot summarize(const QueryId& queryId, const QueryLog::Log& changes)
{
    /// Engine threads can report events out of order.
    /// The log sorts them by timestamp, so the last event of each kind supplies its time.
    LocalQueryStatusSnapshot status{.queryId = queryId};

    for (const auto& statusChange : changes)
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

    /// A late start or stop event must never hide a failure.
    if (status.metrics.error.has_value())
    {
        status.state = QueryStatus::Failed;
    }
    else if (status.metrics.stop.has_value())
    {
        status.state = QueryStatus::Stopped;
    }
    else if (status.metrics.running.has_value())
    {
        status.state = QueryStatus::Running;
    }
    else if (status.metrics.start.has_value())
    {
        status.state = QueryStatus::Started;
    }
    return status;
}
}

std::vector<LocalQueryStatusSnapshot> QueryLog::getStatus() const
{
    const auto queryStatusLogLocked = queryStatusLog.rlock();
    std::vector<LocalQueryStatusSnapshot> summaries;
    summaries.reserve(queryStatusLogLocked->size());
    for (const auto& [id, changes] : *queryStatusLogLocked)
    {
        summaries.push_back(summarize(id, changes));
    }
    return summaries;
}
}
