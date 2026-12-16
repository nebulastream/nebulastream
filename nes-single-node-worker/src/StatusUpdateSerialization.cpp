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

#include <StatusUpdateSerialization.hpp>

#include <chrono>
#include <cstdint>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Listeners/QueryLog.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>
#include <QueryStatus.hpp>
#include <SingleNodeWorkerRPCService.pb.h>

namespace NES
{
namespace
{
uint64_t toUnixMillis(const std::chrono::system_clock::time_point timePoint)
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(timePoint.time_since_epoch()).count();
}

/// The same as the error part of serializeWorkerStatus in WorkerStatus.cpp.
Error serializeError(const Exception& exception)
{
    Error error;
    error.set_message(exception.what());
    error.set_stacktrace(exception.trace().to_string());
    error.set_code(exception.code());
    error.set_location(
        fmt::format(
            "{}:{}",
            exception.where().transform([](const auto& where) { return where.filename; }).value_or("unknown"),
            exception.where().transform([](const auto& where) { return where.line.value_or(-1); }).value_or(-1)));
    return error;
}

/// GrpcService.cpp checks with static_asserts that both enums have the same numbering.
::QueryState toProto(const QueryStatus status)
{
    return static_cast<::QueryState>(status);
}
}

WorkerStatusUpdate serializeHeartbeat(
    const std::chrono::system_clock::time_point after,
    const std::chrono::system_clock::time_point until,
    const QueryLog::QueryStatusLog& changes)
{
    WorkerStatusUpdate update;
    update.set_until_unix_timestamp_in_milli_seconds(toUnixMillis(until));
    /// mutable_heartbeat() selects the heartbeat in the oneof, also when there are no changes.
    auto* heartbeat = update.mutable_heartbeat();
    heartbeat->set_after_unix_timestamp_in_milli_seconds(toUnixMillis(after));
    for (const auto& [queryId, queryChanges] : changes)
    {
        auto* query = heartbeat->add_queries();
        *query->mutable_query_id() = QueryPlanSerializationUtil::serializeQueryId(queryId);
        for (const auto& change : queryChanges)
        {
            auto* event = query->add_changes();
            event->set_state(toProto(change.state));
            event->set_unix_timestamp_in_milli_seconds(toUnixMillis(change.timestamp));
            if (change.exception.has_value())
            {
                *event->mutable_error() = serializeError(change.exception.value());
            }
        }
    }
    return update;
}

WorkerStatusUpdate
serializeFullState(const std::chrono::system_clock::time_point until, const std::vector<LocalQueryStatusSnapshot>& queries)
{
    WorkerStatusUpdate update;
    update.set_until_unix_timestamp_in_milli_seconds(toUnixMillis(until));
    /// mutable_full_state() selects the full state in the oneof, also when the worker has no queries.
    auto* fullState = update.mutable_full_state();
    for (const auto& [queryId, state, metrics] : queries)
    {
        auto* query = fullState->add_queries();
        *query->mutable_query_id() = QueryPlanSerializationUtil::serializeQueryId(queryId);
        query->set_state(toProto(state));
        auto* metricsProto = query->mutable_metrics();
        if (metrics.start.has_value())
        {
            metricsProto->set_startunixtimeinms(toUnixMillis(metrics.start.value()));
        }
        if (metrics.running.has_value())
        {
            metricsProto->set_runningunixtimeinms(toUnixMillis(metrics.running.value()));
        }
        if (metrics.stop.has_value())
        {
            metricsProto->set_stopunixtimeinms(toUnixMillis(metrics.stop.value()));
        }
        if (metrics.error.has_value())
        {
            *metricsProto->mutable_error() = serializeError(metrics.error.value());
        }
    }
    return update;
}

}
