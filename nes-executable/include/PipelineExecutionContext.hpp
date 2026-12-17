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
#include <cstdint>
#include <functional>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <BackpressureManager.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
class PipelineExecutionContext
{
public:
    /// Policy whether an emitted TupleBuffer is able to process immediately or
    /// needs to be dispatched as a new Task.
    enum class ContinuationPolicy : uint8_t
    {
        POSSIBLE, /// It is possible for the emitted tuple buffer to be processed immediately. This is not a guarantee that that will happen
        NEVER /// The tuple buffer should never be processed immediately
    };

    virtual ~PipelineExecutionContext() = default;

    /// Returns success, if the buffer was emitted successfully.
    bool emitBuffer(const TupleBuffer& buffer) { return emitBuffer(buffer, ContinuationPolicy::POSSIBLE); };

    /// Please be aware of how you are setting the continuation policy, as this will/can lead to deadlocks and no progress in our system.
    /// We advise to use ContinuationPolicy::POSSIBLE, as this will ensure no deadlock arising.
    /// Returns success, if the buffer was emitted successfully.

    virtual bool emitBuffer(const TupleBuffer&, ContinuationPolicy) = 0;

    /// This method can only be called once per pipeline execution! The Pipeline should immediately finish its execution as the exact same task could be executed
    /// immediately.
    virtual void repeatTask(const TupleBuffer&, std::chrono::milliseconds) = 0;

    /// Runs `callback` on a worker thread after at least `delay`.
    /// Buffers it emits go to the successors of this pipeline.
    /// It never runs during or after the pipeline's stop, and engine shutdown drops it.
    /// A stopping pipeline must therefore finish in its stop what a pending callback would have done.
    /// Its context has no operator handlers and cannot repeat a task.
    /// The callback can run concurrently with the pipeline's tasks and other callbacks.
    /// Callbacks that keep scheduling themselves without delay block the admission queue.
    virtual void scheduleCallback(std::chrono::microseconds delay, std::function<void(PipelineExecutionContext&)> callback) = 0;

    virtual TupleBuffer allocateTupleBuffer() = 0;
    [[nodiscard]] virtual WorkerThreadId getWorkerThreadId() const = 0;
    [[nodiscard]] virtual uint64_t getNumberOfWorkerThreads() const = 0;
    [[nodiscard]] virtual std::shared_ptr<AbstractBufferProvider> getBufferManager() const = 0;
    [[nodiscard]] virtual PipelineId getPipelineId() const = 0;

    /// Returns a new external voter of the backpressure manager of the running query.
    /// Call it in `start` and keep the voter while its votes must hold.
    [[nodiscard]] virtual ExternalBackpressureVoter newExternalBackpressureVoter()
    {
        INVARIANT(false, "This pipeline execution context does not support backpressure");
        std::unreachable();
    }

    /// Returns a new internal voter, for the operator that produces `outputOrigin`.
    [[nodiscard]] virtual InternalBackpressureVoter newInternalBackpressureVoter(OriginId /*outputOrigin*/)
    {
        INVARIANT(false, "This pipeline execution context does not support backpressure");
        std::unreachable();
    }

    /// TODO #30 Remove OperatorHandler from the pipeline execution context
    virtual std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& getOperatorHandlers() = 0;
    virtual void setOperatorHandlers(std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>&) = 0;
};
}
