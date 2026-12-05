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
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>
#include <Identifiers/NESStrongType.hpp>
#include <Runtime/QueryTerminationType.hpp>

namespace NES
{
/// Forward declaration of PipelineExecutionContext, which directly includes OperatorHandler
class PipelineExecutionContext;

using OperatorHandlerId = NESStrongType<uint64_t, struct OperatorHandlerId_, 0, 1>;
static constexpr OperatorHandlerId INVALID_OPERATOR_HANDLER_ID = INVALID<OperatorHandlerId>;
static constexpr OperatorHandlerId INITIAL_OPERATOR_HANDLER_ID = INITIAL<OperatorHandlerId>;

inline OperatorHandlerId getNextOperatorHandlerId()
{
    static std::atomic_uint64_t id = INITIAL_OPERATOR_HANDLER_ID.getRawValue();
    return OperatorHandlerId(id++);
}

/// A running pipeline that takes part in the checkpoints of the operator handlers it references.
class CheckpointParticipant
{
public:
    virtual ~CheckpointParticipant() = default;
    /// Called after an operator handler referenced by the pipeline took the checkpoint of the pipeline's completed epoch.
    virtual void onEpochComplete() = 0;
};

/**
 * @brief Interface to handle specific operator state.
 */
class OperatorHandler
{
public:
    OperatorHandler() = default;

    virtual ~OperatorHandler() = default;

    virtual void start(PipelineExecutionContext& pipelineExecutionContext) = 0;

    virtual void stop(QueryTerminationType terminationType, PipelineExecutionContext& pipelineExecutionContext) = 0;

    /// Called once by every (checkpointing) pipeline referencing this handler when it starts.
    void registerReferencingPipeline()
    {
        const std::scoped_lock lock(pendingPipelinesMutex);
        ++numberOfReferencingPipelines;
    }

    /// Called once by every registered pipeline when it stops. Atomically decrements the number of referencing pipelines and removes
    /// the pipeline from the pending pipelines. If the remaining pending pipelines now complete the set, the checkpoint is taken.
    void unregisterReferencingPipeline(const CheckpointParticipant* pipeline)
    {
        std::vector<std::weak_ptr<CheckpointParticipant>> completed;
        {
            const std::scoped_lock lock(pendingPipelinesMutex);
            --numberOfReferencingPipelines;
            std::erase_if(pendingPipelines, [pipeline](const auto& pending) { return pending.id == pipeline; });
            completed = takeCompletedSet();
        }
        checkpointAndRelease(completed);
    }

    /// Enqueues a pipeline that completed its current epoch. Once all referencing pipelines are pending, the thread that completed the
    /// set takes the checkpoint, and afterwards calls onEpochComplete on each pending pipeline.
    void enqueuePendingPipeline(const CheckpointParticipant* pipeline, std::weak_ptr<CheckpointParticipant> weakPipeline)
    {
        std::vector<std::weak_ptr<CheckpointParticipant>> completed;
        {
            const std::scoped_lock lock(pendingPipelinesMutex);
            pendingPipelines.push_back(PendingPipeline{.id = pipeline, .pipeline = std::move(weakPipeline)});
            completed = takeCompletedSet();
        }
        checkpointAndRelease(completed);
    }

private:
    struct PendingPipeline
    {
        /// Identifies the pipeline on unregistration, even if the weak pointer already expired.
        const CheckpointParticipant* id;
        std::weak_ptr<CheckpointParticipant> pipeline;
    };

    /// Must hold pendingPipelinesMutex. If all referencing pipelines are pending, moves them out of the pending pipelines and returns them.
    /// As this happens under the lock, one and only one thread obtains each completed set.
    std::vector<std::weak_ptr<CheckpointParticipant>> takeCompletedSet()
    {
        if (pendingPipelines.empty() || pendingPipelines.size() != numberOfReferencingPipelines)
        {
            return {};
        }
        std::vector<std::weak_ptr<CheckpointParticipant>> completed;
        completed.reserve(pendingPipelines.size());
        for (auto& pending : pendingPipelines)
        {
            completed.push_back(std::move(pending.pipeline));
        }
        pendingPipelines.clear();
        return completed;
    }

    static void checkpointAndRelease(const std::vector<std::weak_ptr<CheckpointParticipant>>& completed)
    {
        if (completed.empty())
        {
            return;
        }
        checkpoint();
        for (const auto& weakPipeline : completed)
        {
            if (const auto completedPipeline = weakPipeline.lock())
            {
                completedPipeline->onEpochComplete();
            }
        }
    }

    /// Dummy checkpoint for now.
    static void checkpoint() { std::this_thread::sleep_for(std::chrono::milliseconds(1)); }

    /// Both guarded by pendingPipelinesMutex, so that registration changes and the pending pipelines are updated atomically.
    std::mutex pendingPipelinesMutex;
    size_t numberOfReferencingPipelines = 0;
    std::vector<PendingPipeline> pendingPipelines;
};

}
