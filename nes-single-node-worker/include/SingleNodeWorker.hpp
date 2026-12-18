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
#include <expected>
#include <string_view>

#include <Identifiers/Identifiers.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Util/DumpMode.hpp>
#include <Util/Pointers.hpp>
#include <CompositeStatisticListener.hpp>
#include <ErrorHandling.hpp>
#include <QueryCompiler.hpp>
#include <QueryStatus.hpp>
#include <SingleNodeWorkerConfiguration.hpp>
#include <WorkerStatus.hpp>

namespace NES
{

class BufferManager;
class QueryEngine;
struct QueryLog;
class SourceProvider;

/// Binary name reported by `nes-single-node-worker --version` and by the RequestVersion RPC.
/// Both have to agree, so the literal lives in exactly one place.
inline constexpr std::string_view SingleNodeWorkerBinaryName{"nes-single-node-worker"};

/// Compiles and runs logical plans for both remote and embedded workers.
class SingleNodeWorker
{
    SharedPtr<CompositeStatisticListener> listener;
    SharedPtr<QueryLog> queryLog;
    SharedPtr<BufferManager> bufferManager;
    UniquePtr<SourceProvider> sourceProvider;
    UniquePtr<QueryEngine> queryEngine;
    QueryCompilation::QueryCompiler compiler;
    const DumpMode dumpMode;

public:
    SingleNodeWorker(const SingleNodeWorkerConfiguration&, const Host&);
    ~SingleNodeWorker();

    SingleNodeWorker(const SingleNodeWorker&) = delete;
    SingleNodeWorker& operator=(const SingleNodeWorker&) = delete;
    SingleNodeWorker(SingleNodeWorker&&) = delete;
    SingleNodeWorker& operator=(SingleNodeWorker&&) = delete;

    /// Compiles the LogicalPlan and immediately starts the query asynchronously. Query execution errors are only reported
    /// during runtime of the query.
    /// A plan with the QueryId of an earlier accepted plan is not started again, and the call returns an error.
    /// @param plan Fully Specified LogicalQueryPlan.
    /// @return QueryId which identifies the started query
    [[nodiscard]] std::expected<QueryId, Exception> startQuery(LogicalPlan plan) noexcept;

    /// Stops the Query and moves it into the StoppedState.
    /// @param queryId identifies the registered query
    std::expected<void, Exception> stopQuery(QueryId queryId) noexcept;

    /// Summary structure for query.
    [[nodiscard]] std::expected<LocalQueryStatusSnapshot, Exception> getQueryStatus(QueryId queryId) const noexcept;
    [[nodiscard]] WorkerStatus getWorkerStatus(std::chrono::system_clock::time_point after) const;
};
}
