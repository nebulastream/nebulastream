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

#include <RunningQueryPlan.hpp>

#include <algorithm>
#include <cassert>
#include <functional>
#include <iterator>
#include <memory>
#include <ranges>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Sources/SourceHandle.hpp>
#include <Sources/SourceReturnType.hpp>
#include <absl/functional/any_invocable.h>
#include <CompiledQueryPlan.hpp>
#include <EngineLogger.hpp>
#include <ErrorHandling.hpp>
#include <ExecutablePipelineStage.hpp>
#include <ExecutableQueryPlan.hpp>
#include <Interfaces.hpp>
#include <RunningSource.hpp>

namespace NES
{

/// The RunningQueryPlanNodeDeleter ensures that a RunningQueryPlan Node properly stopped.
/// If a node has been started the requiresTermination flag will be set. In a graceful stop this requires
/// the engine to stop the pipeline. Since a pipeline stop is potentially an expensive operation this is moved into
/// the task queue.
/// Because we use shared ptr to implement the reference counting, we can create a custom deleter, that instead of deleting the
/// resource of the shared_ptr rescues it in a unique_ptr. At this point there cannot be references onto the pipeline only the PipelineStop
/// task keeps the Node alive. The node however keeps all of its successors alive. If the pipeline stop has been performed the onSuccess
/// callback emits PendingPipelineStops for all successors and is destroyed.
void RunningQueryPlanNode::RunningQueryPlanNodeDeleter::operator()(RunningQueryPlanNode* ptr)
{
    std::unique_ptr<RunningQueryPlanNode> node(ptr);
    ENGINE_LOG_DEBUG("Node {} will be deleted", node->id);
    if (ptr->isHardStopped())
    {
        ptr->requiresTermination = false;
    }
    if (ptr->requiresTermination)
    {
        emitter.emitPipelineStop(
            queryId,
            std::move(node),
            TaskCallback{
                TaskCallback::OnComplete(
                    [ptr, &emitter = this->emitter, queryId = this->queryId]() mutable
                    {
                        ENGINE_LOG_DEBUG("Pipeline {}-{} was stopped", queryId, ptr->id);
                        ptr->requiresTermination = false;
                        for (auto& successor : ptr->successors)
                        {
                            emitter.emitPendingPipelineStop(queryId, std::move(successor), TaskCallback{});
                        }
                    }),
                TaskCallback::OnFailure(
                    [ENGINE_IF_LOG_DEBUG(queryId = queryId, ) ptr](Exception)
                    {
                        ENGINE_LOG_DEBUG("Failed to stop {}-{}", queryId, ptr->id);
                        ptr->requiresTermination = false;
                    })});
    }
    else
    {
        ENGINE_LOG_TRACE("Skipping {}-{} stop", queryId, ptr->id);
    }
}

std::shared_ptr<RunningQueryPlanNode> RunningQueryPlanNode::create(
    QueryId queryId,
    PipelineId pipelineId,
    WorkEmitter& emitter,
    std::vector<std::shared_ptr<RunningQueryPlanNode>> successors,
    std::unique_ptr<ExecutablePipelineStage> stage,
    std::shared_ptr<const BackpressureManager> backpressure,
    std::function<void(Exception)> unregisterWithError,
    CallbackRef planRef,
    CallbackRef setupCallback,
    std::shared_ptr<const std::atomic_bool> hardStopped)
{
    auto node = std::shared_ptr<RunningQueryPlanNode>(
        new RunningQueryPlanNode(
            pipelineId,
            std::move(successors),
            std::move(stage),
            std::move(backpressure),
            std::move(unregisterWithError),
            std::move(planRef),
            std::move(hardStopped)),
        RunningQueryPlanNodeDeleter{.emitter = emitter, .queryId = queryId});
    node->queryId = queryId;
    emitter.emitPipelineStart(
        queryId,
        node,
        /// A skipped or failed setup task still drops its callback reference, but leaves the node unstarted.
        /// Only OnSuccess marks the node as started, so an unstarted node is not stopped later and does not let the sources start.
        TaskCallback{TaskCallback::OnSuccess(
            [ENGINE_IF_LOG_TRACE(queryId, pipelineId, ) setupCallback = std::move(setupCallback), weakRef = std::weak_ptr(node)]
            {
                if (const auto nodeLocked = weakRef.lock())
                {
                    setupCallback.invokeUnlessCancelled(
                        [&]
                        {
                            ENGINE_LOG_TRACE("Pipeline {}-{} was initialized", queryId, pipelineId);
                            nodeLocked->requiresTermination = true;
                        });
                }
            })});

    return node;
}

RunningQueryPlanNode::~RunningQueryPlanNode()
{
    assert(!requiresTermination && "Node was destroyed without termination. This should not happen");
}

void RunningQueryPlanNode::fail(Exception exception) const
{
    unregisterWithError(std::move(exception));
}

std::
    pair<std::vector<std::pair<std::unique_ptr<SourceHandle>, std::vector<std::shared_ptr<RunningQueryPlanNode>>>>, std::vector<std::weak_ptr<RunningQueryPlanNode>>> static createRunningNodes(
        QueryId queryId,
        ExecutableQueryPlan& queryPlan,
        std::function<void(Exception)> unregisterWithError,
        const CallbackRef& terminationCallbackRef,
        const CallbackRef& pipelineSetupCallbackRef,
        const std::shared_ptr<const std::atomic_bool>& hardStopped,
        WorkEmitter& emitter)
{
    std::vector<std::pair<std::unique_ptr<SourceHandle>, std::vector<std::shared_ptr<RunningQueryPlanNode>>>> sources;
    std::vector<std::weak_ptr<RunningQueryPlanNode>> pipelines;
    std::unordered_map<ExecutablePipeline*, std::shared_ptr<RunningQueryPlanNode>> cache;
    std::function<std::shared_ptr<RunningQueryPlanNode>(ExecutablePipeline*)> getOrCreate = [&](ExecutablePipeline* pipeline)
    {
        INVARIANT(pipeline, "Pipeline should not be nullptr");
        if (auto it = cache.find(pipeline); it != cache.end())
        {
            return it->second;
        }
        std::vector<std::shared_ptr<RunningQueryPlanNode>> successors;
        std::ranges::transform(
            pipeline->successors,
            std::back_inserter(successors),
            [&](const auto& successor) { return getOrCreate(successor.lock().get()); });
        auto node = RunningQueryPlanNode::create(
            queryId,
            pipeline->id,
            emitter,
            std::move(successors),
            std::move(pipeline->stage),
            queryPlan.backpressure,
            unregisterWithError,
            terminationCallbackRef,
            pipelineSetupCallbackRef,
            hardStopped);
        pipelines.emplace_back(node);
        cache[pipeline] = std::move(node);
        return cache[pipeline];
    };

    for (auto& [source, successors] : queryPlan.sources)
    {
        std::vector<std::shared_ptr<RunningQueryPlanNode>> successorNodes;
        for (const auto& successor : successors)
        {
            successorNodes.push_back(getOrCreate(successor.lock().get()));
        }
        sources.emplace_back(std::move(source), std::move(successorNodes));
    }

    return {std::move(sources), pipelines};
}

std::pair<std::unique_ptr<RunningQueryPlan>, CallbackRef> RunningQueryPlan::start(
    QueryId queryId,
    std::unique_ptr<ExecutableQueryPlan> plan,
    QueryLifetimeController& controller,
    WorkEmitter& emitter,
    std::shared_ptr<QueryLifetimeListener> listener)
{
    PRECONDITION(not plan->pipelines.empty(), "Cannot start an empty query plan");
    PRECONDITION(not plan->sources.empty(), "Cannot start a query plan without sources");

    /// Callback to track lifetime of all pipelines.
    auto [terminationCallbackOwner, terminationCallbackRef] = Callback::create();
    terminationCallbackOwner.setCallback([listener] { listener->onDestruction(); });

    /// Callback to track the lifetime of all setup tasks.
    auto [pipelineSetupCallbackOwner, pipelineSetupCallbackRef] = Callback::create();

    /// The RunningQueryPlan object is the owner of both callbacks. If the RunningQueryPlan object is destroyed (i.e., stopped from a user,
    /// or because of a failure). The Callbacks are cancelled, as they have become meaningless.
    auto runningPlan = std::unique_ptr<RunningQueryPlan>(
        new RunningQueryPlan(std::move(terminationCallbackOwner), std::move(pipelineSetupCallbackOwner)));

    auto lock = runningPlan->internal.lock();

    auto& internal = *lock;
    internal.qep = std::move(plan);
    auto [sources, pipelines] = createRunningNodes(
        queryId,
        *internal.qep,
        [ENGINE_IF_LOG_DEBUG(queryId, ) listener](Exception exception)
        {
            ENGINE_LOG_DEBUG("Fail PipelineNode called for QueryId: {}", queryId)
            listener->onFailure(std::move(exception));
        },
        terminationCallbackRef,
        pipelineSetupCallbackRef,
        runningPlan->hardStopped,
        emitter);
    internal.pipelines = std::move(pipelines);

    /// The QueryEngine uses the setup callback to start the sources once all pipelines have been set up, effectively starting the query.
    /// The setup callback tracks the lifetimes of all pipeline setup tasks. Either a task will fail and terminate the query, which will cancel the setup callback.
    /// Or the setup task completes and destroys the callback reference.
    /// When the last setup task is destroyed, it sets the guard counter of the callback reference to 0, triggering the execution of setup callback.
    internal.allPipelinesStarted.setCallback(
        [
                /// This reference is guaranteed to be alive. As the running callback holds the Callbacks owner object. The callback
                /// guarantees, that its owner is either alive during the callback execution or that the callback will never execute
                & runningPlan = *runningPlan,
                queryId,
                listener = std::move(listener),
                &controller,
                &emitter,
                sources = std::move(sources)]() mutable
        {
            /// Setup tasks that a terminating worker skips also drop their reference,
            /// so this callback does not imply that all pipelines started.
            /// Starting the sources then lets data reach a pipeline whose stage was never started.
            const auto allPipelinesStarted = std::ranges::all_of(
                runningPlan.internal.lock()->pipelines,
                [](const auto& weakPipeline)
                {
                    const auto pipeline = weakPipeline.lock();
                    return pipeline && pipeline->requiresTermination;
                });
            if (!allPipelinesStarted)
            {
                /// The query ends as Stopped through onDestruction, without onRunning or onFailure.
                ENGINE_LOG_WARNING("Query {}: not all pipelines were started, the sources are not started", queryId);
                /// Release the sources and their pipelines here, without holding the plan's lock.
                /// Releasing the last pipeline ends the query, which disposes this RunningQueryPlan.
                /// That is safe while the callback runs, but not when the callback object is destroyed later,
                /// because it then holds its mutex and the plan's destructor cancels this callback.
                sources.clear();
                return;
            }

            {
                auto lock = runningPlan.internal.lock();
                auto& internal = *lock;

                if (internal.stopping)
                {
                    return;
                }

                ENGINE_LOG_DEBUG("Pipeline Setup Completed");
                for (auto& [source, successors] : sources)
                {
                    auto sourceId = source->getSourceId();
                    internal.sources.emplace(
                        sourceId,
                        RunningSource::create(
                            queryId,
                            std::move(source),
                            std::move(successors),
                            [&emitter, queryId](std::vector<std::shared_ptr<RunningQueryPlanNode>>&& successors)
                            {
                                /// On source unregistration all successor pipelines are stopped gracefully.
                                ENGINE_LOG_INFO("Source unregistered, emitting pending pipeline stops");
                                for (auto& successor : successors)
                                {
                                    emitter.emitPendingPipelineStop(queryId, std::move(successor), TaskCallback{});
                                }
                                return true;
                            },
                            [listener](const Exception& exception) { listener->onFailure(exception); },
                            controller,
                            emitter));
                }
                /// release lock
            }

            listener->onRunning();
        });

    return {std::move(runningPlan), pipelineSetupCallbackRef};
}

std::pair<std::unique_ptr<StoppingQueryPlan>, absl::AnyInvocable<void()>>
RunningQueryPlan::stop(std::unique_ptr<RunningQueryPlan> runningQueryPlan, StopRequestType type)
{
    ENGINE_LOG_DEBUG("Stopping Query Plan ({})", type == StopRequestType::HardStop ? "hard stop" : "graceful");
    if (type == StopRequestType::HardStop)
    {
        runningQueryPlan->hardStopped->store(true);
    }

    auto lock = runningQueryPlan->internal.lock();
    auto& internal = *lock;
    internal.stopping = true;

    return {
        std::make_unique<StoppingQueryPlan>(
            std::move(internal.qep), std::move(internal.listeners), std::move(internal.allPipelinesExpired), runningQueryPlan->hardStopped),
        [callbackOwner = std::move(internal.allPipelinesStarted),
         pipelines = std::move(internal.pipelines),
         sources = std::move(internal.sources),
         runningQueryPlan = std::move(runningQueryPlan)]() mutable
        {
            /// Destroying the sources needs to ensure that there is no concurrency on the sources vector.
            /// The setup callback may run concurrently so it is essential that the callback owner is destroyed before
            /// however the callback owner will block until the callback is either cancelled or completed. Completing the callback requires
            /// a lock on the AtomicState. Therefore, this callback needs to be called from outside the atomic state.
            /// The setup callback captures the RunningQueryPlan, so keep it alive until the callback is disarmed. The stopping flag makes
            /// a late callback return before accessing the state moved out above.
            callbackOwner = {};
            pipelines.clear();
            sources.clear();
            runningQueryPlan.reset();
        }

    };
}

std::unique_ptr<ExecutableQueryPlan> StoppingQueryPlan::dispose(std::unique_ptr<StoppingQueryPlan> stoppingQueryPlan)
{
    ENGINE_LOG_DEBUG("Disposing Stopping Query Plan");
    return std::move(stoppingQueryPlan->plan);
}

std::unique_ptr<ExecutableQueryPlan> RunningQueryPlan::dispose(std::unique_ptr<RunningQueryPlan> runningQueryPlan)
{
    ENGINE_LOG_DEBUG("Disposing Running Query Plan");

    CallbackOwner allPipelinesExpired;
    std::unique_ptr<ExecutableQueryPlan> plan;
    {
        auto lock = runningQueryPlan->internal.lock();
        auto& internal = *lock;
        internal.stopping = true;
        internal.listeners.clear();
        allPipelinesExpired = std::move(internal.allPipelinesExpired);
        plan = std::move(internal.qep);
    }

    /// A destruction callback may be waiting for the plan lock. Cancel it outside that lock.
    allPipelinesExpired = {};
    return plan;
}

RunningQueryPlan::~RunningQueryPlan()
{
    CallbackOwner allPipelinesStarted;
    std::vector<std::shared_ptr<RunningQueryPlanNode>> pipelines;
    {
        auto lock = internal.lock();
        lock->stopping = true;
        allPipelinesStarted = std::move(lock->allPipelinesStarted);
        /// Cancelling setup releases its captured source successors. Retain the pipelines until hard-stop flags are set.
        for (const auto& weakRef : lock->pipelines)
        {
            if (auto pipeline = weakRef.lock())
            {
                pipelines.emplace_back(std::move(pipeline));
            }
        }
    }
    /// Cancellation waits for an in-flight setup callback, which may need the plan lock.
    /// Keep the plan alive, but release its lock before waiting, just as in stop().
    allPipelinesStarted = {};

    /// Joining source threads can also re-enter the query state, so destroy sources outside the plan lock.
    std::unordered_map<OriginId, std::shared_ptr<RunningSource>> sources;
    {
        auto lock = this->internal.lock();
        auto& internal = *lock;

        for (const auto& pipeline : pipelines)
        {
            pipeline->requiresTermination = false;
        }
        sources = std::move(internal.sources);
    }
    sources.clear();
    pipelines.clear();
}
}
