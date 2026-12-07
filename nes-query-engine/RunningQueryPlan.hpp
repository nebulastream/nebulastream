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
#include <cstddef>
#include <cstdint>
#include <limits>
#include <functional>
#include <memory>
#include <random>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sequencing/EpochCompletionTracker.hpp>
#include <Util/CheckpointStrategy.hpp>
#include <folly/Synchronized.h>
#include <Callback.hpp>
#include <ErrorHandling.hpp>
#include <ExecutablePipelineStage.hpp>
#include <ExecutableQueryPlan.hpp>
#include <Interfaces.hpp>
#include <RunningSource.hpp>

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
struct RunningQueryPlanNode final : CheckpointParticipant, std::enable_shared_from_this<RunningQueryPlanNode>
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
        CheckpointStrategy checkpointStrategy,
        WorkEmitter& emitter,
        std::vector<std::shared_ptr<RunningQueryPlanNode>> successors,
        std::unique_ptr<ExecutablePipelineStage> stage,
        std::function<void(Exception)> unregisterWithError,
        CallbackRef planRef,
        CallbackRef setupCallback);


    ~RunningQueryPlanNode() override;

    RunningQueryPlanNode(
        PipelineId id,
        CheckpointStrategy checkpointStrategy,
        std::vector<std::shared_ptr<RunningQueryPlanNode>> successors,
        std::unique_ptr<ExecutablePipelineStage> stage,
        std::function<void(Exception)> unregisterWithError,
        CallbackRef planRef)
        : id(id)
        , checkpointStrategy(checkpointStrategy)
        , successors(std::move(successors))
        , stage(std::move(stage))
        , unregisterWithError(std::move(unregisterWithError))
        , planRef(std::move(planRef))
        , checkpointOriginId(randomCheckpointOriginId())
        , epochCompletionTracker(
              checkpointStrategy == CheckpointStrategy::ALIGNED_CHECKPOINT ? std::make_unique<Sequencing::EpochCompletionTracker>() : nullptr)
        , operatorHandlers(collectOperatorHandlers(*this->stage))
    {
    }

    void fail(Exception exception) const;

    /// Returns true if the buffer may be processed by this pipeline now. Pipelines without checkpointing accept every buffer.
    /// With aligned checkpointing, the buffer's checkpoint epoch has to equal the pipeline's current checkpoint epoch.
    [[nodiscard]] bool attempt(const TupleBuffer& buffer);

    /// Called once the pipeline was started. Registers the pipeline as parent of its successors and with all operator handlers it references.
    void onStart();

    /// Called by a parent pipeline when it stops. Decrements the number of parent pipelines, forgets the parent's checkpoint origin id
    /// and re-checks whether the epoch is complete.
    void onParentStop(uint64_t parentOriginId);

    /// Number of checkpoint origin ids whose epochs have to complete before the pipeline's epoch is complete.
    [[nodiscard]] size_t expectedCheckpointOrigins() const;

    /// Called once the pipeline was stopped. Unregisters the pipeline as parent of its successors and from all operator handlers it references.
    void onStop();

    /// Called once the pipeline finished executing the buffer. Records the buffer's checkpoint stamp and detects completed epochs.
    void onComplete(const TupleBuffer& buffer);

    /// Called by every operator handler referenced by the pipeline once it took the checkpoint of the completed epoch.
    /// The pipeline waits for one call per referenced operator handler, then starts a new epoch.
    void onEpochComplete() override;

    /// Returns the checkpoint stamp for the next buffer emitted by this pipeline: its origin id, the pipeline epoch and the next timestamp.
    [[nodiscard]] CheckpointStamp nextCheckpointStamp();

    /// Once a pipeline completed an epoch, it emits an epoch end marker to its successors: an empty buffer with an invalid sequence
    /// number, stamped as the pipeline's last buffer of the epoch. Downstream pipelines track it for the epoch completion (attempt and
    /// onComplete), but never execute it. Only stages that forward buffers out of the query (network sinks) handle it.
    [[nodiscard]] bool isEpochEndMarker(const TupleBuffer& buffer) const
    {
        return checkpointStrategy != CheckpointStrategy::NO_CHECKPOINT && buffer.getSequenceNumber() == INVALID_SEQ_NUMBER;
    }

    /// Every pipeline starts in this epoch and increments its epoch by one whenever it completed one.
    static constexpr uint64_t INITIAL_CHECKPOINT_EPOCH = 0;

    PipelineId id;
    CheckpointStrategy checkpointStrategy;

    std::atomic_bool requiresTermination = false;
    std::atomic<ssize_t> pendingTasks = 0;
    std::vector<std::shared_ptr<RunningQueryPlanNode>> successors;
    std::unique_ptr<ExecutablePipelineStage> stage;

    std::function<void(Exception)> unregisterWithError;
    CallbackRef planRef;

    uint64_t checkpointOriginId;
    /// Next checkpoint_epoch_ts this pipeline assigns to an emitted buffer. Starts at 0 in every epoch.
    std::atomic<uint64_t> nextCheckpointEpochTs = 0;
    /// Checkpoint epoch this pipeline currently accepts buffers of, and assigns to the buffers it emits.
    /// Starts at INITIAL_CHECKPOINT_EPOCH and is incremented by startNewEpoch.
    std::atomic<uint64_t> currentCheckpointEpoch = INITIAL_CHECKPOINT_EPOCH;
    /// Tracks which checkpoint stamps of the current epoch were processed. Only exists with aligned checkpointing.
    std::unique_ptr<Sequencing::EpochCompletionTracker> epochCompletionTracker;
    /// Set by the single thread that detects the completion of the current epoch.
    std::atomic_bool epochCompletionClaimed = false;
    /// Operator handlers referenced by the pipeline (empty if the stage is not a compiled pipeline stage).
    std::vector<std::shared_ptr<OperatorHandler>> operatorHandlers;
    /// Number of started pipelines that emit into this pipeline. Incremented by each parent pipeline during its start.
    std::atomic<size_t> numberOfParentPipelines = 0;
    /// Number of onEpochComplete calls received for the completed epoch.
    std::atomic<size_t> receivedEpochCompletions = 0;
    /// Set while the pipeline is counted as parent by its successors.
    std::atomic_bool registeredWithSuccessors = false;
    /// Set while the pipeline is registered with its operator handlers.
    std::atomic_bool registeredWithHandlers = false;
    /// Emits an epoch end marker with the given stamp to the successors. Set on creation.
    std::function<void(CheckpointStamp)> emitEpochEndMarker;

private:
    /// Emits the epoch end marker to the successors. Called by the thread that claims the epoch completion, i.e. as soon as the pipeline
    /// completed the epoch, before the operator handlers checkpoint and before the pipeline is released into the next epoch.
    void emitEpochEnd();

    /// Resets the progress tracking of all checkpoint origin ids and moves the pipeline into the next epoch.
    void startNewEpoch();

    /// Must only be called with checkpointing enabled. If the epoch is complete for all expected origin ids, exactly one caller enqueues
    /// the pipeline at its operator handlers (or starts the new epoch right away if there are none).
    void checkEpochCompletion();

    static std::vector<std::shared_ptr<OperatorHandler>> collectOperatorHandlers(const ExecutablePipelineStage& stage);

    static uint64_t randomCheckpointOriginId()
    {
        thread_local std::mt19937_64 generator{std::random_device{}()};
        std::uniform_int_distribution<uint64_t> distribution(1);
        return distribution(generator);
    }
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

    std::unique_ptr<ExecutableQueryPlan> plan;
    std::vector<std::shared_ptr<QueryLifetimeListener>> listeners;
    CallbackOwner allPipelinesExpired;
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
    /// The stopped query plan which keeps the pipelines alive until the soft stop was propagated.
    /// The callback to initialize the soft stop, by destroying sources. This callback must be called outside the AtomicState transition,
    /// otherwise destroying the sources (if stop fails) or their successor pipelines might try to acquire the AtomicState lock again, causing a deadlock.
    static std::pair<std::unique_ptr<StoppingQueryPlan>, absl::AnyInvocable<void()>>
    stop(std::unique_ptr<RunningQueryPlan> runningQueryPlan);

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

        /// The entire graph of the query has been destroyed.
        CallbackOwner allPipelinesExpired;
        /// All pipelines have been initialized
        CallbackOwner allPipelinesStarted;
    };

    folly::Synchronized<Internal, std::recursive_mutex> internal;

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
