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
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <Identifiers/Identifiers.hpp>
#include <Listeners/QueryLog.hpp>
#include <Listeners/SystemEventListener.hpp>
#include <Runtime/BufferManager.hpp>

#include <Sources/SourceProvider.hpp>
#include <CompiledQueryPlan.hpp>
#include <QueryEngine.hpp>
#include <QueryId.hpp>

namespace NES
{
/// @brief this class represents the interface and entrance point into the
/// query processing part of NES. It provides basic functionality
/// such as starting and stopping.
class NodeEngine
{
    friend class NodeEngineBuilder;

public:
    NodeEngine() = delete;
    NodeEngine(const NodeEngine&) = delete;
    NodeEngine& operator=(const NodeEngine&) = delete;
    ~NodeEngine();

    NodeEngine(
        std::shared_ptr<BufferManager> bufferManager,
        std::shared_ptr<SystemEventListener> systemEventListener,
        std::shared_ptr<QueryLog> queryLog,
        std::unique_ptr<QueryEngine> queryEngine,
        std::unique_ptr<SourceProvider> sourceProvider);

    /// The caller adds the query to the query log before this call, so the query has a status from then on.
    void startQuery(QueryId queryId, std::unique_ptr<CompiledQueryPlan> compiledQueryPlan);
    /// Termination will happen asynchronously, thus the query might very well be running for an indeterminate time after this method has
    /// been called.
    void stopQuery(QueryId queryId);
    /// Turns tracing of a running query on or off. Turning it on also turns recording on, so the query's events are recorded;
    /// turning it off leaves recording on for the other queries. Throws NotImplemented if no trace backend is compiled in.
    void setTracing(QueryId queryId, bool enabled);
    /// Turns recording of the event trace on or off for the whole process; turning it on writes the plans of the running queries.
    /// Throws NotImplemented if no trace backend is compiled in.
    void setRecording(bool enabled);

    [[nodiscard]] std::shared_ptr<BufferManager> getBufferManager() { return bufferManager; }

    [[nodiscard]] std::shared_ptr<QueryLog> getQueryLog() { return queryLog; }

    [[nodiscard]] std::shared_ptr<const QueryLog> getQueryLog() const { return queryLog; }

private:
    std::shared_ptr<BufferManager> bufferManager;
    std::shared_ptr<QueryLog> queryLog;

    std::shared_ptr<SystemEventListener> systemEventListener;
    std::unique_ptr<QueryEngine> queryEngine;
    std::unique_ptr<SourceProvider> sourceProvider;

    /// Plan of a started query for the event trace, written once while recording is on.
    struct TracePlan
    {
        std::string text;
        bool written = false;
    };

    /// Writes the plans that are not written yet while recording is on, and forgets the plans of queries that ended.
    void writeTracePlans();

    std::mutex tracePlansMutex;
    std::unordered_map<QueryId, TracePlan> tracePlans;
};
}
