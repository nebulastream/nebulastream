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

#include <Pipelines/PipelineStageDecoder.hpp>

#include <chrono>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <utility>

#include <Codecs/Decoder.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <ErrorHandling.hpp>
#include <ExecutablePipelineStage.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{

namespace
{

/// The pipeline's view of the source thread, which is its only worker thread.
class SourceThreadPipelineContext final : public PipelineExecutionContext
{
public:
    SourceThreadPipelineContext(PipelineId pipelineId, DecoderContext& decoderContext)
        : pipelineId(pipelineId), decoderContext(decoderContext)
    {
    }

    bool emitBuffer(const TupleBuffer& buffer, ContinuationPolicy) override
    {
        /// A raw buffer that completes no tuple yields an empty buffer, which would only cost the query a task.
        if (buffer.getNumberOfTuples() > 0)
        {
            decoderContext.emit(buffer);
        }
        return true;
    }

    void repeatTask(const TupleBuffer&, std::chrono::milliseconds) override
    {
        INVARIANT(false, "A pipeline in the source thread processes each buffer once, in stream order");
    }

    TupleBuffer allocateTupleBuffer() override { return decoderContext.allocateBuffer(); }

    [[nodiscard]] WorkerThreadId getWorkerThreadId() const override { return WorkerThreadId(0); }

    [[nodiscard]] uint64_t getNumberOfWorkerThreads() const override { return 1; }

    [[nodiscard]] std::shared_ptr<AbstractBufferProvider> getBufferManager() const override { return decoderContext.getBufferProvider(); }

    [[nodiscard]] PipelineId getPipelineId() const override { return pipelineId; }

    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& getOperatorHandlers() override { return operatorHandlers; }

    void setOperatorHandlers(std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& handlers) override
    {
        operatorHandlers = handlers;
    }

private:
    PipelineId pipelineId;
    /// NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members) the context exists only during one call of the decoder
    DecoderContext& decoderContext;
    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>> operatorHandlers;
};

}

PipelineStageDecoder::PipelineStageDecoder(PipelineId pipelineId, std::unique_ptr<ExecutablePipelineStage> stage)
    : pipelineId(pipelineId), stage(std::move(stage))
{
    PRECONDITION(this->stage != nullptr, "The source thread needs a pipeline stage to run");
}

void PipelineStageDecoder::decode(const TupleBuffer& encoded, DecoderContext& context)
{
    SourceThreadPipelineContext pipelineContext{pipelineId, context};
    if (not started)
    {
        stage->start(pipelineContext);
        started = true;
    }
    TupleBuffer input = encoded;
    input.setSequenceNumber(SequenceNumber(nextSequenceNumber++));
    input.setChunkNumber(INITIAL_CHUNK_NUMBER);
    input.setLastChunk(true);
    stage->execute(input, pipelineContext);
}

void PipelineStageDecoder::flush(DecoderContext& context)
{
    /// The formatter drops a tuple that the stream leaves unfinished, as the parallel formatter does, so stopping emits nothing.
    if (started)
    {
        SourceThreadPipelineContext pipelineContext{pipelineId, context};
        stage->stop(pipelineContext);
        started = false;
    }
}

}
