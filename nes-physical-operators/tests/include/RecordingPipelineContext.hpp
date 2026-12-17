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
#include <cstddef>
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
#include <folly/Synchronized.h>
#include <ErrorHandling.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{

struct PipelineRecording
{
    using Clock = std::chrono::steady_clock;

    struct ScheduledCallback
    {
        std::chrono::microseconds delay;
        Clock::time_point dueAt;
        std::function<void(PipelineExecutionContext&)> callback;
    };

    folly::Synchronized<std::vector<TupleBuffer>> emitted;
    folly::Synchronized<std::vector<ScheduledCallback>> callbacks;
};

/// Mocks `PipelineExecutionContext` for tests that run operators without a query engine.
/// It writes every emitted buffer and scheduled callback into a `PipelineRecording`.
class RecordingPipelineContext final : public PipelineExecutionContext
{
public:
    RecordingPipelineContext(std::shared_ptr<PipelineRecording> recording, std::shared_ptr<AbstractBufferProvider> bufferProvider)
        : RecordingPipelineContext(std::move(recording), std::move(bufferProvider), INITIAL<WorkerThreadId>, 1)
    {
    }

    RecordingPipelineContext(
        std::shared_ptr<PipelineRecording> recording,
        std::shared_ptr<AbstractBufferProvider> bufferProvider,
        const WorkerThreadId workerThreadId,
        const uint64_t numberOfWorkerThreads)
        : recording(std::move(recording))
        , bufferProvider(std::move(bufferProvider))
        , workerThreadId(workerThreadId)
        , numberOfWorkerThreads(numberOfWorkerThreads)
    {
    }

    bool emitBuffer(const TupleBuffer& buffer, ContinuationPolicy) override
    {
        recording->emitted.wlock()->push_back(buffer);
        return true;
    }

    void scheduleCallback(const std::chrono::microseconds delay, std::function<void(PipelineExecutionContext&)> callback) override
    {
        recording->callbacks.wlock()->push_back(
            {.delay = delay, .dueAt = PipelineRecording::Clock::now() + delay, .callback = std::move(callback)});
    }

    size_t runDueCallbacks(const PipelineRecording::Clock::time_point now)
    {
        std::vector<std::function<void(PipelineExecutionContext&)>> due;
        {
            const auto callbacks = recording->callbacks.wlock();
            for (auto scheduled = callbacks->begin(); scheduled != callbacks->end();)
            {
                if (scheduled->dueAt > now)
                {
                    ++scheduled;
                    continue;
                }
                due.push_back(std::move(scheduled->callback));
                scheduled = callbacks->erase(scheduled);
            }
        }
        for (auto& callback : due)
        {
            callback(*this);
        }
        return recording->callbacks.rlock()->size();
    }

    void repeatTask(const TupleBuffer&, std::chrono::milliseconds) override { INVARIANT(false, "This function should not be called"); }

    TupleBuffer allocateTupleBuffer() override { return bufferProvider->getBufferBlocking(); }

    [[nodiscard]] WorkerThreadId getWorkerThreadId() const override { return workerThreadId; }

    [[nodiscard]] uint64_t getNumberOfWorkerThreads() const override { return numberOfWorkerThreads; }

    [[nodiscard]] std::shared_ptr<AbstractBufferProvider> getBufferManager() const override { return bufferProvider; }

    [[nodiscard]] PipelineId getPipelineId() const override { return PipelineId(1); }

    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& getOperatorHandlers() override
    {
        INVARIANT(operatorHandlers != nullptr, "The test did not set the operator handlers");
        return *operatorHandlers;
    }

    void setOperatorHandlers(std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& handlers) override
    {
        operatorHandlers = &handlers;
    }

private:
    std::shared_ptr<PipelineRecording> recording;
    std::shared_ptr<AbstractBufferProvider> bufferProvider;
    WorkerThreadId workerThreadId;
    uint64_t numberOfWorkerThreads;
    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>* operatorHandlers = nullptr;
};

}
