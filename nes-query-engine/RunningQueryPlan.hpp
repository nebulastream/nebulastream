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
#include <atomic>
#include <functional>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <folly/Synchronized.h>
#include <BackpressureManager.hpp>
#include <Callback.hpp>
#include <ErrorHandling.hpp>
#include <ExecutablePipelineStage.hpp>
#include <ExecutableQueryPlan.hpp>
#include <Interfaces.hpp>
#include <RunningSource.hpp>
#include <StopRequestType.hpp>

namespace NES
{

/// Running Query Plan represents a ExecutableQueryPlan which is currently running.
/// The lifetime of the RunningQueryPlan is tied to the lifetime of the query. As long as the RunningQueryPlan object
/// is alive the query is conceptional (at least partially) running.
/// If the lifetime of the RunningQueryPlan object ends, all sources, pipelines are terminated.

struct RunningQueryPlan;

/// As long as the Node is alive the corresponding Pipeline is running. Once the lifetime of a Node ends the pipeline
/// is terminated. Nodes in the running query plan contain forward reference counts, if the lifetime of a node ends
/// the reference count of the successor nodes is decremented, potentially causing them to be destroyed as well.
/// This also guarantees, that a node will always be alive if any of its predecessors is alive.
struct RunningQueryPlanNode
{
    struct RunningQueryPlanNodeDeleter
    {
        WorkEmitter& emitter; ///NOLINT The WorkEmitter (a.k.a. ThreadPool) always outlives the RunningQueryPlan and its nodes
        QueryId queryId = INVALID_QUERY_ID;

        void operator()(RunningQueryPlanNode* ptr);
    };

    static std::shared_ptr<RunningQueryPlanNode> create(
        QueryId queryId,
        PipelineId pipelineId,
        WorkEmitter& emitter,
        std::vector<std::shared_ptr<RunningQueryPlanNode>> successors,
        std::unique_ptr<ExecutablePipelineStage> stage,
        std::shared_ptr<const BackpressureManager> backpressure,
        std::function<void(Exception)> unregisterWithError,
        CallbackRef planRef,
        CallbackRef setupCallback,
        std::shared_ptr<const std::atomic_bool> hardStopped = nullptr);


    ~RunningQueryPlanNode();

    RunningQueryPlanNode(
        PipelineId id,
        std::vector<std::shared_ptr<RunningQueryPlanNode>> successors,
        std::unique_ptr<ExecutablePipelineStage> stage,
        std::shared_ptr<const BackpressureManager> backpressure,
        std::function<void(Exception)> unregisterWithError,
        CallbackRef planRef,
        std::shared_ptr<const std::atomic_bool> hardStopped)
        : id(id)
        , planRef(std::move(planRef))
        , successors(std::move(successors))
        , stage(std::move(stage))
        , backpressure(std::move(backpressure))
        , unregisterWithError(std::move(unregisterWithError))
        , hardStopped(std::move(hardStopped))
    {
    }

    void fail(Exception exception) const;

    /// A hard stop of the query drops the pipeline's tasks and skips its stop, as does a failure or a shutdown during a graceful stop.
    [[nodiscard]] bool isHardStopped() const { return hardStopped && hardStopped->load(); }

    PipelineId id;
    /// The query of the pipeline, which its work tasks do not hold themselves, see WorkTask
    QueryId queryId = INVALID_QUERY_ID;

    std::atomic_bool requiresTermination = false;
    std::atomic<ssize_t> pendingTasks = 0;
    /// Declared before `successors` and `stage` so C++ destroys the stage and downstream nodes before releasing `planRef`
    /// and reporting the query as stopped.
    CallbackRef planRef;
    std::vector<std::shared_ptr<RunningQueryPlanNode>> successors;
    std::unique_ptr<ExecutablePipelineStage> stage;
    /// Shared, as a start task can still run while the running query plan is destroyed, before the sources release the node.
    /// Set in the constructor, as `create` already submits the start task, which another worker thread can run at once.
    std::shared_ptr<const BackpressureManager> backpressure;

    std::function<void(Exception)> unregisterWithError;
    std::shared_ptr<const std::atomic_bool> hardStopped;
};

struct QueryLifetimeListener
{
    virtual ~QueryLifetimeListener() = default;
    virtual void onRunning() = 0;
    virtual void onFailure(Exception) = 0;
    virtual void onDestruction() = 0;
};

struct StoppingQueryPlan
{
    static std::unique_ptr<ExecutableQueryPlan> dispose(std::unique_ptr<StoppingQueryPlan> stoppingQueryPlan);

    /// The plan is already stopping gracefully, so only a hard stop changes it.
    /// A hard stop ends the graceful stop, e.g. one that waits for a lost receiver.
    void requestStop(StopRequestType type) const
    {
        if (type == StopRequestType::HardStop)
        {
            hardStopped->store(true);
        }
    }

    /// A failure or a shutdown destroys the plan while its graceful stop still runs, and the query then has no pipeline left to stop.
    /// The graceful stop has released the pipelines, so this flag is the only way to reach them.
    /// At the end of a graceful stop no pipeline is left, so the flag has no effect.
    ~StoppingQueryPlan()
    {
        if (hardStopped)
        {
            hardStopped->store(true);
        }
    }

    std::unique_ptr<ExecutableQueryPlan> plan;
    std::vector<std::shared_ptr<QueryLifetimeListener>> listeners;
    CallbackOwner allPipelinesExpired;
    std::shared_ptr<std::atomic_bool> hardStopped;
};

/// It is possible to attach callbacks to the RunningQueryPlan
struct RunningQueryPlan final
{
    /// Returns a RunningQueryPlan alongside a CallbackRef.
    /// The CallbackRef prevents the RunningQueryPlan from completing its setup:
    /// AS LONG AS THE CallbackRef IS ALIVE onRunning WILL NOT BE CALLED.
    /// The main purpose is to allow the owner of the RQP to release locks before the listeners can be called.
    static std::pair<std::unique_ptr<RunningQueryPlan>, CallbackRef> start(
        QueryId queryId,
        std::unique_ptr<ExecutableQueryPlan> plan,
        QueryLifetimeController&,
        WorkEmitter&,
        std::shared_ptr<QueryLifetimeListener>);

    /// Stopping a RunningQueryPlan will return:
    /// The stopped query plan which keeps the pipelines alive until the graceful stop was propagated.
    /// The callback to initialize the graceful stop, by destroying sources. This callback must be called outside the AtomicState transition,
    /// otherwise destroying the sources (if stop fails) or their successor pipelines might try to acquire the AtomicState lock again, causing a deadlock.
    /// A hard stop takes effect before the callback destroys the sources, so no pipeline stop that they trigger runs.
    static std::pair<std::unique_ptr<StoppingQueryPlan>, absl::AnyInvocable<void()>>
    stop(std::unique_ptr<RunningQueryPlan> runningQueryPlan, StopRequestType type);

    /// Disposing a RunningQueryPlan will:
    /// 1. Not notify any listeners. `onDestruction` will not be called.
    /// 2. Pipelines are not terminated, just destroyed.
    static std::unique_ptr<ExecutableQueryPlan> dispose(std::unique_ptr<RunningQueryPlan> runningQueryPlan);

    /// Destroying a RunningQueryPlan will:
    /// 1. Will invoke listeners!
    /// 2. Pipelines are not terminated, just destroyed.
    /// 3. Block until all sources are terminated.
    ~RunningQueryPlan();

private:
    struct Internal
    {
        Internal(
            std::vector<std::shared_ptr<QueryLifetimeListener>> listeners,
            std::unordered_map<OriginId, std::shared_ptr<RunningSource>> sources,
            std::vector<std::weak_ptr<RunningQueryPlanNode>> pipelines,
            std::unique_ptr<ExecutableQueryPlan> qep,
            CallbackOwner all_pipelines_expired,
            CallbackOwner pipeline_setup_done)
            : listeners(std::move(listeners))
            , sources(std::move(sources))
            , pipelines(std::move(pipelines))
            , qep(std::move(qep))
            , allPipelinesExpired(std::move(all_pipelines_expired))
            , allPipelinesStarted(std::move(pipeline_setup_done))
        {
        }

        /// ORDER OF MEMBER IS IMPORTANT!
        /// The destructor of the Callbacks could potentially cause
        /// the `onDestruct` callback of the listeners to be called
        /// Thus it is important that when the callbacks are destroyed
        /// all potentially used members are still alive.
        /// The order of destruction is bottom up.
        std::vector<std::shared_ptr<QueryLifetimeListener>> listeners;
        std::unordered_map<OriginId, std::shared_ptr<RunningSource>> sources;
        std::vector<std::weak_ptr<RunningQueryPlanNode>> pipelines;
        std::unique_ptr<ExecutableQueryPlan> qep;
        bool stopping = false;

        /// The entire graph of the query has been destroyed.
        CallbackOwner allPipelinesExpired;
        /// All pipelines have been initialized
        CallbackOwner allPipelinesStarted;
    };

    folly::Synchronized<Internal, std::recursive_mutex> internal;
    /// Shared with the pipelines of the plan.
    const std::shared_ptr<std::atomic_bool> hardStopped = std::make_shared<std::atomic_bool>(false);

    explicit RunningQueryPlan(CallbackOwner allPipelinesExpired, CallbackOwner pipelineSetupDone)
        : internal(Internal(
              std::vector<std::shared_ptr<QueryLifetimeListener>>{},
              std::unordered_map<OriginId, std::shared_ptr<RunningSource>>{},
              std::vector<std::weak_ptr<RunningQueryPlanNode>>{},
              nullptr,
              std::move(allPipelinesExpired),
              std::move(pipelineSetupDone)))
    {
    }
};

}
