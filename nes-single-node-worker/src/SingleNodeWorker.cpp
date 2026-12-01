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

#include <SingleNodeWorker.hpp>

#include <chrono>
#include <cstddef>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Identifiers/NESStrongTypeFormat.hpp>
#include <Listeners/QueryLog.hpp>
#include <Listeners/SystemEventListener.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Sources/SourceProvider.hpp>

#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Pointers.hpp>
#include <Util/UUID.hpp>
#include <cpptrace/from_current.hpp>
#include <fmt/format.h>
#include <CompositeStatisticListener.hpp>
#include <ErrorHandling.hpp>
#include <ExecutableQueryPlan.hpp>
#include <NetworkOptions.hpp>
#include <QueryCompiler.hpp>
#include <QueryEngine.hpp>
#include <QueryStatus.hpp>
#include <SingleNodeWorkerConfiguration.hpp>
#include <WorkerStatus.hpp>
#include <scope_guard.hpp>
#ifdef NES_EVENT_TRACE_ENABLED
    #include <algorithm>
    #include <mutex>
    #include <sstream>
    #include <vector>
    #include <Sources/SourceHandle.hpp>
    #include <Util/EventTrace.hpp>
    #include <EventTraceStatisticListener.hpp>
    #include <ExecutablePipelineStage.hpp>
#endif

extern void initNetworkServices(const std::string& connectionAddr, const NES::Host& host, const NES::NetworkOptions& options);

namespace NES
{

#ifdef NES_EVENT_TRACE_ENABLED
namespace
{
/// One line per source and pipeline: `<kind> <id> <comma separated successor ids or -> <description>`. The description of a
/// pipeline lists its operators separated by tabs.
std::string tracePlan(const ExecutableQueryPlan& plan)
{
    auto successorIds = [](const std::vector<std::weak_ptr<ExecutablePipeline>>& successors)
    {
        std::string ids;
        for (const auto& successor : successors)
        {
            if (const auto pipeline = successor.lock())
            {
                ids += (ids.empty() ? "" : ",") + std::to_string(pipeline->id.getRawValue());
            }
        }
        return ids.empty() ? std::string("-") : ids;
    };
    auto operators = [](const ExecutablePipelineStage& stage)
    {
        std::string text;
        for (const auto& line : stage.describeOperators())
        {
            text += (text.empty() ? "" : "\t") + line;
        }
        return text;
    };

    std::stringstream out;
    out << "query " << plan.queryId << '\n';
    for (const auto& [source, successors] : plan.sources)
    {
        out << "source " << source->getSourceId() << ' ' << successorIds(successors) << ' ' << *source << '\n';
    }
    for (const auto& pipeline : plan.pipelines)
    {
        out << "pipeline " << pipeline->id << ' ' << successorIds(pipeline->successors) << ' ' << operators(*pipeline->stage) << '\n';
    }
    return out.str();
}
}
#endif

SingleNodeWorker::~SingleNodeWorker()
{
    queryEngine = nullptr;
    sourceProvider = nullptr;
    /// A leaked buffer keeps the manager alive, so its destructor alone cannot detect leaks.
    bufferManager->destroy();
}

SingleNodeWorker::SingleNodeWorker(const SingleNodeWorkerConfiguration& configuration, const Host& host)
    : listener{std::make_shared<CompositeStatisticListener>()}
    , compiler{configuration.workerConfiguration.defaultQueryExecution}
    , dumpMode{configuration.workerConfiguration.dumpQueryCompilationIR, configuration.workerConfiguration.dumpGraph}
{
    NES_INFO("Starting SingleNodeWorker {}", host.getRawValue());
    const auto& eventTrace = configuration.workerConfiguration.eventTrace;
#ifdef NES_EVENT_TRACE_ENABLED
    listener->addListener(std::make_shared<EventTraceStatisticListener>());
    EventTrace::setQueryFilter(eventTrace.query);
    EventTrace::setFilePrefix(eventTrace.prefix);
    if (eventTrace.enabled)
    {
        EventTrace::setRecording(true);
    }
#else
    if (eventTrace.enabled)
    {
        throw InvalidConfigParameter("worker.event_trace.enabled needs a build with -DNES_EVENT_TRACE_BACKENDS");
    }
#endif

    const auto& workerConfig = configuration.workerConfiguration;
    bufferManager = BufferManager::create(
        workerConfig.totalMemoryInBytes,
        workerConfig.unpooledMemoryFraction,
        BufferAlignment{workerConfig.bufferAlignmentInBytes},
        workerConfig.defaultQueryExecution.operatorBufferSize,
        std::make_shared<NesDefaultMemoryAllocator>());
    queryLog = std::make_shared<QueryLog>();
    sourceProvider = std::make_unique<SourceProvider>(workerConfig.defaultMaxInflightBuffers, copyPtr(bufferManager));
    queryEngine
        = std::make_unique<QueryEngine>(workerConfig.queryEngine, copyPtr(listener), copyPtr(queryLog), copyPtr(bufferManager), host);

    if (!configuration.dataAddress.empty())
    {
        const auto& networkConfig = workerConfig.network;
        initNetworkServices(
            configuration.dataAddress,
            host,
            NetworkOptions{
                .senderQueueSize = networkConfig.senderQueueSize,
                .maxPendingAcks = networkConfig.maxPendingAcks,
                .receiverQueueSize = networkConfig.receiverQueueSize,
                .senderIOThreads = networkConfig.senderIOThreads,
                .receiverIOThreads = networkConfig.receiverIOThreads,
            });
    }
}

std::expected<QueryId, Exception> SingleNodeWorker::startQuery(LogicalPlan plan) noexcept
{
    CPPTRACE_TRY
    {
        const auto queryId = plan.getQueryId();
        if (queryId == INVALID_QUERY_ID)
        {
            throw QueryInvalid("Plan must have a valid QueryId");
        }

        const LogContext context{"queryId", queryId};

        /// A coordinator repeats a start when the reply was lost.
        /// A start with a known query id is rejected, so the worker never runs two instances of one query.
        /// The query log gets its first entry before compilation, so this also holds for a request that arrives during compilation.
        if (not queryLog->registerQuery(queryId, std::chrono::system_clock::now()))
        {
            throw QueryAlreadyRegistered("{}", queryId);
        }
        /// A query that could not be compiled or handed to the engine was never started, so a later start may try again.
        SCOPE_FAIL
        {
            queryLog->removeQuery(queryId);
        };

        const auto planStr = explain(plan, ExplainVerbosity::Debug);
        NES_INFO("Registering query {} with plan:\n{}", queryId, planStr);
        listener->onEvent(SubmitQuerySystemEvent{queryId, planStr});
        auto request = std::make_unique<QueryCompilation::QueryCompilationRequest>(std::move(plan));
        request->dumpCompilationResult = dumpMode;
        const auto result = compiler.compileQuery(std::move(request));
        INVARIANT(result, "expected successful query compilation or exception, but got nothing");
        listener->onEvent(StartQuerySystemEvent{queryId});
        auto executableQueryPlan = ExecutableQueryPlan::instantiate(*result, *sourceProvider);
        NES_INFO("Starting {}:\n{}", executableQueryPlan->queryId, *executableQueryPlan);
#ifdef NES_EVENT_TRACE_ENABLED
        {
            /// Kept until the query ends, because recording can be turned on while it runs.
            const std::scoped_lock lock(tracePlansMutex);
            tracePlans.insert_or_assign(executableQueryPlan->queryId, TracePlan{.text = tracePlan(*executableQueryPlan)});
        }
        writeTracePlans();
#endif
        queryEngine->start(std::move(executableQueryPlan));
        return queryId;
    }
    CPPTRACE_CATCH(...)
    {
        return std::unexpected{wrapExternalException()};
    }
    std::unreachable();
}

std::expected<void, Exception> SingleNodeWorker::stopQuery(QueryId queryId) noexcept
{
    CPPTRACE_TRY
    {
        PRECONDITION(queryId != INVALID_QUERY_ID, "QueryId must be not invalid!");
        NES_INFO("Stop {}", queryId);
        listener->onEvent(StopQuerySystemEvent{queryId});
        queryEngine->stop(queryId);
        return {};
    }
    CPPTRACE_CATCH(...)
    {
        return std::unexpected{wrapExternalException()};
    }
    std::unreachable();
}

std::expected<void, Exception> SingleNodeWorker::setTracing(std::optional<QueryId> queryId, bool enabled) noexcept
{
    CPPTRACE_TRY
    {
#ifdef NES_EVENT_TRACE_ENABLED
        if (queryId.has_value())
        {
            /// Turning a query on also turns recording on, so its events are recorded.
            /// Turning it off leaves recording on for the other queries.
            queryEngine->setTraced(*queryId, enabled);
            if (enabled && !EventTrace::isRecording())
            {
                EventTrace::setRecording(true);
            }
        }
        else
        {
            EventTrace::setRecording(enabled);
        }
        writeTracePlans();
        return {};
#else
        throw NotImplemented("Tracing needs a build with -DNES_EVENT_TRACE_BACKENDS");
#endif
    }
    CPPTRACE_CATCH(...)
    {
        return std::unexpected{wrapExternalException()};
    }
    std::unreachable();
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) the trace backends are chosen at build time
void SingleNodeWorker::writeTracePlans()
{
#ifdef NES_EVENT_TRACE_ENABLED
    const std::scoped_lock lock(tracePlansMutex);
    std::erase_if(
        tracePlans,
        [this](const auto& entry)
        {
            const auto log = queryLog->getLogForQuery(entry.first);
            return !log.has_value()
                || std::ranges::any_of(
                    *log,
                    [](const QueryStatusChange& change)
                    { return change.state == QueryStatus::Stopped || change.state == QueryStatus::Failed; });
        });
    if (!EventTrace::isRecording())
    {
        return;
    }
    for (auto& [queryId, plan] : tracePlans)
    {
        if (!plan.written)
        {
            EventTrace::writePlan(plan.text);
            plan.written = true;
        }
    }
#endif
}

WorkerStatus SingleNodeWorker::getStatus(std::chrono::system_clock::time_point after) const
{
    /// Take `until` before the snapshots, so that the next status lists a query that terminates in between.
    const auto until = std::chrono::system_clock::now();
    WorkerStatus status{.after = after, .until = until, .activeQueries = {}, .terminatedQueries = {}};
    for (const auto& [queryId, state, metrics] : queryLog->getStatus())
    {
        switch (state)
        {
            /// A query that is still compiling is listed, so a caller does not start it a second time.
            case QueryStatus::Registered:
            case QueryStatus::Started:
            case QueryStatus::Running:
                status.activeQueries.emplace_back(queryId, metrics.running);
                break;
            case QueryStatus::Stopped:
            case QueryStatus::Failed:
                INVARIANT(metrics.stop.has_value(), "If query has terminated, it should have a stop timestamp");
                if (const auto stop = metrics.stop.value(); stop >= after)
                {
                    status.terminatedQueries.emplace_back(queryId, metrics.running, stop, metrics.error);
                }
                break;
        }
    }
    return status;
}

}
