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

#include <EventTraceStatisticListener.hpp>

#include <string>
#include <string_view>
#include <Listeners/SystemEventListener.hpp>
#include <QueryEngineStatisticListener.hpp>
#ifdef NES_EVENT_TRACE_ENABLED
    #include <cstddef>
    #include <cstdint>
    #include <random>
    #include <unordered_map>
    #include <variant>
    #include <Identifiers/Identifiers.hpp>
    #include <Identifiers/NESStrongTypeFormat.hpp> ///NOLINT(misc-include-cleaner)
    #include <Util/EventTrace.hpp>
    #include <Util/Overloaded.hpp>
    #include <fmt/format.h>
#endif

namespace NES
{

#ifdef NES_EVENT_TRACE_ENABLED

namespace
{
/// Task events arrive for every task, so each thread keeps the tags of the queries it has seen instead of formatting the QueryId
/// every time. The cache has a fixed size, so its memory does not grow with the number of queries.
constexpr size_t TAG_CACHE_SIZE = 256;

uint64_t tagOf(const QueryId& queryId)
{
    thread_local std::unordered_map<QueryId, uint64_t> tags;
    thread_local std::minstd_rand random{std::random_device{}()};
    if (const auto it = tags.find(queryId); it != tags.end())
    {
        return it->second;
    }
    if (tags.size() >= TAG_CACHE_SIZE)
    {
        /// Evicts the first entry from a random bucket on.
        for (auto bucket = random() % tags.bucket_count();; bucket = (bucket + 1) % tags.bucket_count())
        {
            if (tags.bucket_size(bucket) > 0)
            {
                const auto victim = tags.begin(bucket)->first;
                tags.erase(victim);
                break;
            }
        }
    }
    return tags.emplace(queryId, EventTrace::queryTag(fmt::format("{}", queryId))).first->second;
}

/// Names the query in the plan, so scripts can map the tag back to the QueryId. Written for the rare lifecycle events only;
/// scripts ignore duplicates.
uint64_t namedTagOf(const QueryId& queryId)
{
    const auto printed = fmt::format("{}", queryId);
    const auto tag = EventTrace::queryTag(printed);
    EventTrace::writePlan(fmt::format("query-id {} {}\n", tag, printed));
    return tag;
}

/// Keeps the query text on one plan line: backslashes and line breaks are escaped.
std::string escapeLine(std::string_view text)
{
    std::string escaped;
    escaped.reserve(text.size());
    for (const char character : text)
    {
        switch (character)
        {
            case '\\':
                escaped += "\\\\";
                break;
            case '\n':
                escaped += "\\n";
                break;
            case '\r':
                escaped += "\\r";
                break;
            default:
                escaped += character;
        }
    }
    return escaped;
}
}

void EventTraceStatisticListener::onEvent(Event event)
{
    if (!EventTrace::isRecording())
    {
        return;
    }
    std::visit(
        Overloaded{
            [](const TaskExecutionStart& start)
            {
                EventTrace::instant(
                    EventTrace::TaskStarted{
                        .query = tagOf(start.queryId),
                        .pipeline = start.pipelineId.getRawValue(),
                        .task = start.taskId.getRawValue(),
                        .tuples = start.numberOfTuples,
                        .thread = start.threadId.getRawValue()});
            },
            [](const TaskExecutionComplete& complete)
            {
                EventTrace::instant(
                    EventTrace::TaskCompleted{
                        .query = tagOf(complete.queryId),
                        .pipeline = complete.pipelineId.getRawValue(),
                        .task = complete.taskId.getRawValue(),
                        .thread = complete.threadId.getRawValue()});
            },
            [](const TaskEmit& emit)
            {
                EventTrace::instant(
                    EventTrace::TaskEmitted{
                        .query = tagOf(emit.queryId),
                        .fromPipeline = emit.fromPipeline.getRawValue(),
                        .toPipeline = emit.toPipeline.getRawValue(),
                        .task = emit.taskId.getRawValue(),
                        .tuples = emit.numberOfTuples,
                        .thread = emit.threadId.getRawValue()});
            },
            [](const TaskExpired& expired)
            {
                EventTrace::instant(
                    EventTrace::TaskExpired{
                        .query = tagOf(expired.queryId),
                        .pipeline = expired.pipelineId.getRawValue(),
                        .task = expired.taskId.getRawValue(),
                        .thread = expired.threadId.getRawValue()});
            },
            [](const PipelineStart& start)
            {
                EventTrace::instant(
                    EventTrace::PipelineStarted{
                        .query = tagOf(start.queryId), .pipeline = start.pipelineId.getRawValue(), .thread = start.threadId.getRawValue()});
            },
            [](const PipelineStop& stop)
            {
                EventTrace::instant(
                    EventTrace::PipelineStopped{
                        .query = tagOf(stop.queryId), .pipeline = stop.pipelineId.getRawValue(), .thread = stop.threadId.getRawValue()});
            },
            [](const QueryStart& start)
            { EventTrace::instant(EventTrace::QueryStarted{.query = namedTagOf(start.queryId), .thread = start.threadId.getRawValue()}); },
            [](const QueryStopRequest& request)
            {
                EventTrace::instant(
                    EventTrace::QueryStopRequested{.query = tagOf(request.queryId), .thread = request.threadId.getRawValue()});
            },
            [](const QueryStop& stop)
            {
                EventTrace::instant(
                    EventTrace::QueryStopped{.query = tagOf(stop.queryId), .thread = stop.threadId.getRawValue(), .failed = 0});
            },
            [](const QueryFail& fail)
            {
                EventTrace::instant(
                    EventTrace::QueryStopped{.query = tagOf(fail.queryId), .thread = fail.threadId.getRawValue(), .failed = 1});
            }},
        event);
}

void EventTraceStatisticListener::onEvent(SystemEvent event)
{
    if (!EventTrace::isRecording())
    {
        return;
    }
    std::visit(
        Overloaded{
            [](const SubmitQuerySystemEvent& submit)
            {
                const auto tag = namedTagOf(submit.queryId);
                EventTrace::writePlan(fmt::format("query-text {} {}\n", tag, escapeLine(submit.query)));
                EventTrace::instant(EventTrace::SystemSubmitQuery{.query = tag});
            },
            [](const StartQuerySystemEvent& start)
            { EventTrace::instant(EventTrace::SystemStartQuery{.query = namedTagOf(start.queryId)}); },
            [](const StopQuerySystemEvent& stop) { EventTrace::instant(EventTrace::SystemStopQuery{.query = tagOf(stop.queryId)}); }},
        event);
}

#else

void EventTraceStatisticListener::onEvent(Event)
{
}

void EventTraceStatisticListener::onEvent(SystemEvent)
{
}

#endif

}
