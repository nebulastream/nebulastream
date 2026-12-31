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
#include <ExecutionContext.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <DataTypes/DataTypesUtil.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Interface/NESStrongTypeRef.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/Logger.hpp>
#include <nautilus/effects.hpp>
#include <nautilus/function.hpp>
#include <ErrorHandling.hpp>
#include <OperatorState.hpp>
#include <PipelineExecutionContext.hpp>
#include <inline.hpp>
#include <val.hpp>
#include <val_ptr.hpp>

namespace NES
{
namespace
{
AbstractBufferProvider* getBufferProviderProxy(const PipelineExecutionContext* pipelineCtx)
{
    return pipelineCtx->getBufferManager().get();
}

WorkerThreadId getWorkerThreadIdProxy(const PipelineExecutionContext* pec) noexcept
{
    return pec->getWorkerThreadId();
}

PipelineId getPipelineIdProxy(const PipelineExecutionContext* pec) noexcept
{
    return pec->getPipelineId();
}
}

ExecutionContext::ExecutionContext(
    const nautilus::val<PipelineExecutionContext*>& pipelineContext,
    const nautilus::val<Arena*>& arena,
    const OperatorHandlers* operatorHandlers)
    : pipelineContext(pipelineContext)
    , workerThreadId(nautilus::invoke<nautilus::readonly, nautilus::no_throw>(getWorkerThreadIdProxy, pipelineContext))
    , pipelineId(nautilus::invoke<nautilus::readonly, nautilus::no_throw>(getPipelineIdProxy, pipelineContext))
    , pipelineMemoryProvider(arena, invoke(getBufferProviderProxy, pipelineContext))
    , originId(INVALID<OriginId>)
    , watermarkTs(uint64_t{0})
    , currentTs(uint64_t{0})
    , sequenceNumber(INVALID<SequenceNumber>)
    , chunkNumber(INVALID<ChunkNumber>)
    , lastChunk(true)
    , operatorHandlers(operatorHandlers)
{
}

NautilusBuffer ExecutionContext::allocateBuffer() const
{
    OwnedNautilusBuffer buffer;
    nautilus::invoke(
        +[](PipelineExecutionContext* pec, TupleBuffer* buffer)
        {
            PRECONDITION(pec, "pipeline execution context should not be null");
            *buffer = pec->allocateTupleBuffer();
        },
        pipelineContext,
        buffer.asArg());
    return buffer;
}

nautilus::val<int8_t*> ExecutionContext::allocateMemory(const nautilus::val<size_t>& sizeInBytes)
{
    return pipelineMemoryProvider.arena.allocateMemory(sizeInBytes);
}

NAUTILUS_INLINE void emitBufferProxy(PipelineExecutionContext* pipelineCtx, TupleBuffer* tb)
{
    NES_TRACE("Emitting buffer with SequenceData = {}", tb->getSequenceDataAsString());

    /* We have to emit all buffer, regardless of their number of tuples. This is due to the fact, that we expect all
     * sequence numbers to reach any operator. Sending empty buffers will have some overhead. As we are performing operator
     * fusion, this should only happen occasionally.
     */
    pipelineCtx->emitBuffer(*tb);
}

void ExecutionContext::emitBuffer(const RecordBuffer& buffer) const
{
    nautilus::invoke(emitBufferProxy, pipelineContext, buffer.getReference());
}

void ExecutionContext::repeatTask(const RecordBuffer& inputBuffer) const
{
    nautilus::invoke(
        +[](PipelineExecutionContext* pec, const TupleBuffer* buffer) { pec->repeatTask(*buffer, std::chrono::milliseconds(0)); },
        pipelineContext,
        inputBuffer.getReference());
}

OperatorState* ExecutionContext::getLocalState(const OperatorId operatorId)
{
    const auto stateEntry = localStateMap.find(operatorId);
    INVARIANT(stateEntry != localStateMap.end(), "No local state registered for operator");
    return stateEntry->second.get();
}

void ExecutionContext::setLocalOperatorState(const OperatorId operatorId, std::unique_ptr<OperatorState> state)
{
    localStateMap.emplace(operatorId, std::move(state));
}

static OperatorHandler* getGlobalOperatorHandlerProxy(PipelineExecutionContext* pipelineCtx, const OperatorHandlerId index)
{
    /// Called per pipeline invocation, so read the map in place: copying it allocates and bumps every handler's reference count.
    const auto& handlers = pipelineCtx->getOperatorHandlers();
    const auto handler = handlers.find(index);
    INVARIANT(handler != handlers.end(), "No operator handler registered for the requested handler id");
    return handler->second.get();
}

nautilus::val<OperatorHandler*> ExecutionContext::getGlobalOperatorHandler(const OperatorHandlerId handlerIndex) const
{
    if (operatorHandlers != nullptr)
    {
        /// The handler is known while tracing. Nautilus links the code of an equal pipeline with other addresses, but not with other ids,
        /// and the id differs between two runs of a query.
        const auto handler = operatorHandlers->find(handlerIndex);
        INVARIANT(handler != operatorHandlers->end(), "No operator handler registered for the requested handler id");
        return nautilus::val<OperatorHandler*>(handler->second.get());
    }
    const auto handlerIndexValue = nautilus::val<uint64_t>(handlerIndex.getRawValue());
    return nautilus::invoke<nautilus::readonly, nautilus::no_throw>(getGlobalOperatorHandlerProxy, pipelineContext, handlerIndexValue);
}

}
