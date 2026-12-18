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

#include <EmitPhysicalOperator.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/NESStrongTypeRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/Logger.hpp>
#include <nautilus/inline.hpp>
#include <nautilus/val.hpp>
#include <EmitOperatorHandler.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <InternalEncoder.hpp>
#include <InternalEncoderProvider.hpp>
#include <OperatorState.hpp>
#include <PhysicalOperator.hpp>
#include <function.hpp>
#include <val_ptr.hpp>

namespace NES
{

class EmitState : public OperatorState
{
public:
    explicit EmitState(
        const RecordBuffer& resultBuffer,
        const std::vector<Record::RecordFieldIdentifier>& fieldNames,
        const std::vector<DataType>& fieldTypes,
        const std::vector<std::string>& fieldInternalEncoders)
        : resultBuffer(resultBuffer), bufferMemoryArea(resultBuffer.getMemArea())
    {
        /// For each field, fetch internal encoder type, construct it, and store in the map.
        /// We need to maintain the InternalEncoder objects within the EmitState, since the Encoders themselves also maintain state.
        /// The state needs to be cleaned up with the rest of the EmitState, once this operator closes.
        for (size_t i = 0; i < fieldInternalEncoders.size(); ++i)
        {
            std::shared_ptr<InternalEncoder> encoder = createInternalEncoder(fieldTypes.at(i), fieldInternalEncoders.at(i));
            internalEncoderMap[fieldNames.at(i)] = std::move(encoder);
        }
    }

    nautilus::val<uint64_t> outputIndex = 0;
    RecordBuffer resultBuffer;
    nautilus::val<int8_t*> bufferMemoryArea;
    std::unordered_map<Record::RecordFieldIdentifier, std::shared_ptr<InternalEncoder>> internalEncoderMap;
};

void EmitPhysicalOperator::open(ExecutionContext& ctx, RecordBuffer&) const
{
    /// initialize state variable and create new buffer
    const RecordBuffer resultBuffer{ctx.allocateBuffer()};
    auto emitState = std::make_unique<EmitState>(
        resultBuffer, bufferRef->getAllFieldNames(), bufferRef->getAllDataTypes(), bufferRef->getAllInternalEncoders());
    ctx.setLocalOperatorState(id, std::move(emitState));
}

void EmitPhysicalOperator::execute(ExecutionContext& ctx, Record& record) const
{
    auto* const emitState = dynamic_cast<EmitState*>(ctx.getLocalState(id));

    /// We need to first check if the buffer has to be emitted and then write to it. Otherwise, it can happen that we will
    /// emit a tuple twice. Once in the execute() and then again in close(). This happens only for buffers that are filled
    /// to the brim, i.e., have no more space left.
    auto writeResult = bufferRef->writeRecord(
        emitState->outputIndex, emitState->resultBuffer, record, ctx.pipelineMemoryProvider.bufferProvider, emitState->internalEncoderMap);
    /// An unsuccessful writeResult means, that the current record buffer is filled up completely and needs to be emitted first.
    /// We emit and create a new record buffer
    if (!writeResult.successful)
    {
        emitRecordBuffer(ctx, emitState->resultBuffer, emitState->outputIndex, false);
        emitState->resultBuffer = RecordBuffer{ctx.allocateBuffer()};
        emitState->bufferMemoryArea = emitState->resultBuffer.getMemArea();
        emitState->outputIndex = uint64_t{0};

        /// This write record call should succeed since a newly allocated tuple buffer should be able to store at least one record
        writeResult = bufferRef->writeRecord(
            emitState->outputIndex,
            emitState->resultBuffer,
            record,
            ctx.pipelineMemoryProvider.bufferProvider,
            emitState->internalEncoderMap);
    }
    emitState->outputIndex = emitState->outputIndex + writeResult.writtenRecords;
}

void EmitPhysicalOperator::close(ExecutionContext& ctx, RecordBuffer&) const
{
    /// emit current buffer and set the metadata
    auto* const emitState = dynamic_cast<EmitState*>(ctx.getLocalState(id));
    emitRecordBuffer(ctx, emitState->resultBuffer, emitState->outputIndex, true);
}

namespace
{
NAUTILUS_INLINE void setChunkNumberProxy(
    OperatorHandler* ptrOpHandler,
    bool closesChunk,
    ChunkNumber currentChunkNumber,
    bool isCurrentBufferTheLastChunk,
    TupleBuffer* newBuffer)
{
    PRECONDITION(ptrOpHandler != nullptr, "Expects a valid handler");
    PRECONDITION(newBuffer != nullptr, "Expects a valid buffer");
    PRECONDITION(currentChunkNumber != INVALID<ChunkNumber>, "Expects a valid chunkNumber");

    dynamic_cast<EmitOperatorHandler*>(ptrOpHandler)
        ->setChunkNumber(closesChunk, currentChunkNumber, isCurrentBufferTheLastChunk, *newBuffer);
}
}

void EmitPhysicalOperator::emitRecordBuffer(
    ExecutionContext& ctx,
    RecordBuffer& recordBuffer,
    const nautilus::val<uint64_t>& numRecords,
    const nautilus::val<bool>& potentialLastChunk) const
{
    recordBuffer.setNumRecords(numRecords);
    recordBuffer.setWatermarkTs(ctx.watermarkTs);
    recordBuffer.setOriginId(ctx.originId);
    recordBuffer.setSequenceNumber(ctx.sequenceNumber);
    recordBuffer.setCreationTs(ctx.currentTs);

    invoke(
        setChunkNumberProxy,
        ctx.getGlobalOperatorHandler(operatorHandlerId),
        potentialLastChunk,
        ctx.chunkNumber,
        ctx.lastChunk,
        recordBuffer.getReference());

    ctx.emitBuffer(recordBuffer);
}

EmitPhysicalOperator::EmitPhysicalOperator(OperatorHandlerId operatorHandlerId, std::shared_ptr<TupleBufferRef> memoryProvider)
    : bufferRef(std::move(memoryProvider)), operatorHandlerId(operatorHandlerId)
{
}

[[nodiscard]] uint64_t EmitPhysicalOperator::getMaxRecordsPerBuffer() const
{
    return bufferRef->getCapacity();
}

std::optional<PhysicalOperator> EmitPhysicalOperator::getChild() const
{
    return child;
}

void EmitPhysicalOperator::setChild(PhysicalOperator child)
{
    this->child = std::move(child);
}

std::string EmitPhysicalOperator::describe() const
{
    return bufferRef->describe();
}

}
