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

#include <Join/NestedLoopStreamTableJoin/NestedLoopStreamTableJoinPhysicalOperator.hpp>

#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include <DataTypes/UnboundSchema.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/NESStrongTypeRef.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/TimestampRef.hpp>
#include <Join/NestedLoopStreamTableJoin/NestedLoopStreamTableJoinOperatorHandler.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sequencing/SequenceData.hpp>
#include <Time/Timestamp.hpp>
#include <Arena.hpp>
#include <ExecutionContext.hpp>
#include <OperatorState.hpp>
#include <PhysicalOperator.hpp>
#include <function.hpp>
#include <static.hpp>
#include <val_arith.hpp>

namespace NES
{

namespace
{
struct NestedLoopStreamTableJoinOutputState final : OperatorState
{
    explicit NestedLoopStreamTableJoinOutputState(const nautilus::val<Timestamp>& watermark) : watermark(watermark) { }

    nautilus::val<Timestamp> watermark;
};

uint64_t getPublishedOutputWatermark(OperatorHandler* handler)
{
    return dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*handler).getPublishedOutputWatermark().getRawValue();
}

void lockHandler(OperatorHandler* handler)
{
    dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*handler).lock();
}

void unlockHandler(OperatorHandler* handler)
{
    dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*handler).unlock();
}

TupleBuffer* getTableBuffer(OperatorHandler* handler, AbstractBufferProvider* bufferProvider, const uint64_t tupleSize)
{
    return dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*handler).getOrCreateTableBuffer(bufferProvider, tupleSize);
}

TupleBuffer* getPendingBuffer(OperatorHandler* handler, AbstractBufferProvider* bufferProvider, const uint64_t tupleSize)
{
    return dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*handler).getOrCreatePendingBuffer(bufferProvider, tupleSize);
}

}

NestedLoopStreamTableJoinPhysicalOperator::NestedLoopStreamTableJoinPhysicalOperator(
    const OperatorHandlerId operatorHandlerId,
    PhysicalFunction joinFunction,
    std::shared_ptr<TupleBufferRef> streamInputBufferRef,
    std::shared_ptr<TupleBufferRef> tableInputBufferRef,
    std::shared_ptr<PagedVectorTupleLayout> streamTupleLayout,
    std::shared_ptr<PagedVectorTupleLayout> tableTupleLayout,
    std::vector<Record::RecordFieldIdentifier> streamPredicateFields,
    std::vector<Record::RecordFieldIdentifier> tablePredicateFields,
    const OriginId outputOriginId,
    const bool refreshable)
    : operatorHandlerId(operatorHandlerId)
    , joinFunction(std::move(joinFunction))
    , streamInputBufferRef(std::move(streamInputBufferRef))
    , tableInputBufferRef(std::move(tableInputBufferRef))
    , streamTupleLayout(std::move(streamTupleLayout))
    , tableTupleLayout(std::move(tableTupleLayout))
    , streamInputFields(this->streamInputBufferRef->getAllFieldNames())
    , tableInputFields(this->tableInputBufferRef->getAllFieldNames())
    , streamPredicateFields(std::move(streamPredicateFields))
    , tablePredicateFields(std::move(tablePredicateFields))
    , outputOriginId(outputOriginId)
    , refreshable(refreshable)
{
}

void NestedLoopStreamTableJoinPhysicalOperator::open(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    executionCtx.originId = outputOriginId;
    executionCtx.currentTs = recordBuffer.getCreatingTs();
    executionCtx.chunkNumber = nautilus::val<ChunkNumber>{INITIAL_CHUNK_NUMBER};
    executionCtx.lastChunk = true;

    const auto handler = executionCtx.getGlobalOperatorHandler(operatorHandlerId);
    const auto isTable = invoke(
        +[](OperatorHandler* ptr, const OriginId originId)
        { return dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*ptr).isTableOrigin(originId); },
        handler,
        recordBuffer.getOriginId());
    invoke(lockHandler, handler);
    executionCtx.sequenceNumber = nautilus::val<SequenceNumber>{invoke(
        +[](OperatorHandler* ptr)
        { return dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*ptr).reserveOutputSequence().getRawValue(); },
        handler)};
    const nautilus::val<Timestamp> initialOutputWatermark{invoke(getPublishedOutputWatermark, handler)};
    invoke(unlockHandler, handler);
    executionCtx.watermarkTs = initialOutputWatermark;
    executionCtx.setLocalOperatorState(id, std::make_unique<NestedLoopStreamTableJoinOutputState>(initialOutputWatermark));

    openChild(executionCtx, recordBuffer);
    const auto numberOfRecords = recordBuffer.getNumRecords();
    if (refreshable)
    {
        if (numberOfRecords > 0)
        {
            OwnedNautilusBuffer pin;
            invoke(
                +[](OperatorHandler* ptr, PipelineExecutionContext* ctx, TupleBuffer* out)
                { *out = dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*ptr).pinFileTable(*ctx); },
                handler,
                executionCtx.pipelineContext,
                pin.asArg());
            const PagedVectorRef snapshot{BorrowedNautilusBuffer::from(pin.asArg()), tableTupleLayout};
            for (nautilus::val<uint64_t> index = 0; index < numberOfRecords; ++index)
            {
                const auto record = streamInputBufferRef->readRecord(streamInputFields, recordBuffer, index);
                probeStreamRecord(executionCtx, snapshot, record);
            }
        }
    }
    else if (isTable)
    {
        for (nautilus::val<uint64_t> index = 0; index < numberOfRecords; ++index)
        {
            auto record = tableInputBufferRef->readRecord(tableInputFields, recordBuffer, index);
            processTableRecord(executionCtx, record);
        }
    }
    else
    {
        for (nautilus::val<uint64_t> index = 0; index < numberOfRecords; ++index)
        {
            auto record = streamInputBufferRef->readRecord(streamInputFields, recordBuffer, index);
            processStreamRecord(executionCtx, record);
        }
    }
}

void NestedLoopStreamTableJoinPhysicalOperator::processTableRecord(ExecutionContext& executionCtx, Record& record) const
{
    const auto handler = executionCtx.getGlobalOperatorHandler(operatorHandlerId);
    invoke(lockHandler, handler);
    auto tableState = getTableState(executionCtx);
    tableState.pushBack(record, executionCtx.pipelineMemoryProvider.bufferProvider);
    invoke(unlockHandler, handler);
}

void NestedLoopStreamTableJoinPhysicalOperator::processStreamRecord(ExecutionContext& executionCtx, Record& record) const
{
    const auto handler = executionCtx.getGlobalOperatorHandler(operatorHandlerId);
    invoke(lockHandler, handler);
    const auto tableComplete = invoke(
        +[](OperatorHandler* ptr) { return dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*ptr).isTableComplete(); }, handler);
    if (tableComplete)
    {
        const auto tableState = getTableState(executionCtx);
        invoke(unlockHandler, handler);
        probeStreamRecord(executionCtx, tableState, record);
        return;
    }

    const auto buffer = invoke(
        getPendingBuffer,
        handler,
        executionCtx.pipelineMemoryProvider.bufferProvider,
        nautilus::val<uint64_t>{getSizeInBytes(streamTupleLayout->getSchema())});
    PagedVectorRef pendingState{BorrowedNautilusBuffer::from(buffer), streamTupleLayout};
    pendingState.pushBack(record, executionCtx.pipelineMemoryProvider.bufferProvider);
    invoke(unlockHandler, handler);
}

PagedVectorRef NestedLoopStreamTableJoinPhysicalOperator::getTableState(const ExecutionContext& executionCtx) const
{
    const auto handler = executionCtx.getGlobalOperatorHandler(operatorHandlerId);
    const auto buffer = invoke(
        getTableBuffer,
        handler,
        executionCtx.pipelineMemoryProvider.bufferProvider,
        nautilus::val<uint64_t>{getSizeInBytes(tableTupleLayout->getSchema())});
    return PagedVectorRef{BorrowedNautilusBuffer::from(buffer), tableTupleLayout};
}

void NestedLoopStreamTableJoinPhysicalOperator::probeStreamRecord(
    ExecutionContext& executionCtx, const PagedVectorRef& tableState, const Record& streamRecord) const
{
    Record streamPredicate;
    for (const auto& field : nautilus::static_iterable(streamPredicateFields))
    {
        streamPredicate.write(field, streamRecord.read(field));
    }
    for (auto tableRecord : tableState)
    {
        emitJoinedRecord(executionCtx, streamRecord, streamPredicate, tableRecord);
    }
}

void NestedLoopStreamTableJoinPhysicalOperator::emitJoinedRecord(
    ExecutionContext& executionCtx, const Record& streamRecord, const Record& streamPredicate, Record& tableRecord) const
{
    Record predicateRecord = streamPredicate;
    for (const auto& field : nautilus::static_iterable(tablePredicateFields))
    {
        predicateRecord.write(field, tableRecord.read(field));
    }

    if (joinFunction.execute(predicateRecord, executionCtx.pipelineMemoryProvider.arena))
    {
        Record joinedRecord = streamRecord;
        joinedRecord.reassignFields(tableRecord);
        executeChild(executionCtx, joinedRecord);
    }
}

void NestedLoopStreamTableJoinPhysicalOperator::releasePending(ExecutionContext& executionCtx) const
{
    const auto handler = executionCtx.getGlobalOperatorHandler(operatorHandlerId);
    const auto buffer = invoke(
        +[](OperatorHandler* ptr) { return dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*ptr).getPendingBuffer(); }, handler);
    if (buffer == nullptr)
    {
        return;
    }

    {
        const PagedVectorRef pendingState{BorrowedNautilusBuffer::from(buffer), streamTupleLayout};
        const auto tableState = getTableState(executionCtx);
        for (const auto streamRecord : pendingState)
        {
            probeStreamRecord(executionCtx, tableState, streamRecord);
        }
    }
    invoke(+[](OperatorHandler* ptr) { dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*ptr).clearPendingBuffer(); }, handler);
}

void NestedLoopStreamTableJoinPhysicalOperator::close(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    const auto handler = executionCtx.getGlobalOperatorHandler(operatorHandlerId);
    const auto isTable = invoke(
        +[](OperatorHandler* ptr, const OriginId originId)
        { return dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*ptr).isTableOrigin(originId); },
        handler,
        recordBuffer.getOriginId());

    invoke(lockHandler, handler);
    if (isTable)
    {
        const auto tableCompleted = invoke(
            +[](OperatorHandler* ptr,
                const Timestamp watermark,
                const SequenceNumber sequenceNumber,
                const ChunkNumber chunkNumber,
                const bool lastChunk,
                const OriginId originId)
            {
                return dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*ptr).updateTableCompletion(
                    watermark, SequenceData{sequenceNumber, chunkNumber, lastChunk}, originId);
            },
            handler,
            recordBuffer.getWatermarkTs(),
            recordBuffer.getSequenceNumber(),
            recordBuffer.getChunkNumber(),
            recordBuffer.isLastChunk(),
            recordBuffer.getOriginId());
        if (tableCompleted)
        {
            releasePending(executionCtx);
        }
    }
    const auto dataSequence = executionCtx.sequenceNumber;
    const nautilus::val<SequenceNumber> watermarkSequence{invoke(
        +[](OperatorHandler* ptr,
            const Timestamp watermark,
            const SequenceNumber sequenceNumber,
            const ChunkNumber chunkNumber,
            const bool lastChunk,
            const OriginId originId,
            const SequenceNumber dataSequence)
        {
            return dynamic_cast<NestedLoopStreamTableJoinOperatorHandler&>(*ptr)
                .publishOutputWatermark(watermark, SequenceData{sequenceNumber, chunkNumber, lastChunk}, originId, dataSequence)
                .getRawValue();
        },
        handler,
        recordBuffer.getWatermarkTs(),
        recordBuffer.getSequenceNumber(),
        recordBuffer.getChunkNumber(),
        recordBuffer.isLastChunk(),
        recordBuffer.getOriginId(),
        dataSequence)};
    const nautilus::val<Timestamp> publishedWatermark{invoke(getPublishedOutputWatermark, handler)};
    invoke(unlockHandler, handler);

    const auto* const outputState = dynamic_cast<NestedLoopStreamTableJoinOutputState*>(executionCtx.getLocalState(id));
    executionCtx.watermarkTs = outputState->watermark;
    if (watermarkSequence == dataSequence)
    {
        executionCtx.watermarkTs = publishedWatermark;
    }
    closeChild(executionCtx, recordBuffer);
    if (watermarkSequence != dataSequence && watermarkSequence != nautilus::val<SequenceNumber>{INVALID_SEQ_NUMBER})
    {
        emitOutputWatermark(executionCtx, watermarkSequence, publishedWatermark);
    }
}

void NestedLoopStreamTableJoinPhysicalOperator::emitOutputWatermark(
    const ExecutionContext& executionCtx, const nautilus::val<SequenceNumber>& sequence, const nautilus::val<Timestamp>& watermark) const
{
    ExecutionContext watermarkCtx{executionCtx.pipelineContext, executionCtx.pipelineMemoryProvider.arena.getArena()};
    watermarkCtx.originId = outputOriginId;
    watermarkCtx.currentTs = executionCtx.currentTs;
    watermarkCtx.sequenceNumber = sequence;
    watermarkCtx.chunkNumber = nautilus::val<ChunkNumber>{INITIAL_CHUNK_NUMBER};
    watermarkCtx.watermarkTs = watermark;

    RecordBuffer watermarkBuffer{watermarkCtx.allocateBuffer()};
    watermarkBuffer.setNumRecords(0);
    watermarkBuffer.setOriginId(watermarkCtx.originId);
    watermarkBuffer.setCreationTs(watermarkCtx.currentTs);
    watermarkBuffer.setSequenceNumber(sequence);
    watermarkBuffer.setChunkNumber(watermarkCtx.chunkNumber);
    watermarkBuffer.setLastChunk(true);
    watermarkBuffer.setWatermarkTs(watermark);

    openChild(watermarkCtx, watermarkBuffer);
    watermarkCtx.watermarkTs = watermark;
    closeChild(watermarkCtx, watermarkBuffer);
}

std::optional<PhysicalOperator> NestedLoopStreamTableJoinPhysicalOperator::getChild() const
{
    return child;
}

void NestedLoopStreamTableJoinPhysicalOperator::setChild(PhysicalOperator newChild)
{
    child = std::move(newChild);
}

}
