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
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <DataTypes/DataTypesUtil.hpp>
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
#include <Runtime/QueryTerminationType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sequencing/SequenceData.hpp>
#include <Time/Timestamp.hpp>
#include <Arena.hpp>
#include <CompilationContext.hpp>
#include <ExecutionContext.hpp>
#include <OperatorState.hpp>
#include <PhysicalOperator.hpp>
#include <PipelineExecutionContext.hpp>
#include <function.hpp>
#include <static.hpp>
#include <val_arith.hpp>
#include <val_enum.hpp>
#include <val_std.hpp>

namespace NES
{

namespace
{
using JoinHandler = NestedLoopStreamTableJoinOperatorHandler;
using OutputProgress = JoinHandler::OutputProgress;
using PublishedWatermark = JoinHandler::PublishedWatermark;
using WatermarkPlacement = JoinHandler::WatermarkPlacement;

struct NestedLoopStreamTableJoinOutputState final : OperatorState
{
    explicit NestedLoopStreamTableJoinOutputState(const nautilus::val<Timestamp>& watermark) : watermark(watermark) { }

    nautilus::val<Timestamp> watermark;
    OwnedNautilusBuffer streamBatch;
};

const TupleBuffer* getCompleteTable(OperatorHandler* handler)
{
    return dynamic_cast<JoinHandler&>(*handler).getCompleteTable();
}

bool isTableOrigin(OperatorHandler* handler, const OriginId origin)
{
    return dynamic_cast<JoinHandler&>(*handler).isTableOrigin(origin);
}

SequenceData sequenceData(const TupleBuffer& buffer)
{
    return {buffer.getSequenceNumber(), buffer.getChunkNumber(), buffer.isLastChunk()};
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
    const OriginId outputOriginId)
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
{
}

void NestedLoopStreamTableJoinPhysicalOperator::setup(ExecutionContext& executionCtx, CompilationContext& compilationContext) const
{
    setupChild(executionCtx, compilationContext);
    invoke(
        +[](OperatorHandler* handler, PipelineExecutionContext* context) { handler->start(*context); },
        executionCtx.getGlobalOperatorHandler(operatorHandlerId),
        executionCtx.pipelineContext);
}

void NestedLoopStreamTableJoinPhysicalOperator::terminate(ExecutionContext& executionCtx) const
{
    invoke(
        +[](OperatorHandler* handler, PipelineExecutionContext* context) { handler->stop(QueryTerminationType::Graceful, *context); },
        executionCtx.getGlobalOperatorHandler(operatorHandlerId),
        executionCtx.pipelineContext);
    terminateChild(executionCtx);
}

void NestedLoopStreamTableJoinPhysicalOperator::open(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    executionCtx.originId = outputOriginId;
    executionCtx.currentTs = recordBuffer.getCreatingTs();
    executionCtx.chunkNumber = nautilus::val<ChunkNumber>{INITIAL_CHUNK_NUMBER};
    executionCtx.lastChunk = true;

    const auto handler = executionCtx.getGlobalOperatorHandler(operatorHandlerId);
    nautilus::val<OutputProgress> progress;
    invoke(+[](OperatorHandler* ptr, OutputProgress* out) { *out = dynamic_cast<JoinHandler&>(*ptr).beginOutput(); }, handler, &progress);
    executionCtx.sequenceNumber = nautilus::val<SequenceNumber>{progress.get(&OutputProgress::sequence)};
    executionCtx.watermarkTs = nautilus::val<Timestamp>{progress.get(&OutputProgress::watermark)};
    auto state = std::make_unique<NestedLoopStreamTableJoinOutputState>(executionCtx.watermarkTs);
    auto& streamBatch = state->streamBatch;
    executionCtx.setLocalOperatorState(id, std::move(state));
    openChild(executionCtx, recordBuffer);

    const auto count = recordBuffer.getNumRecords();
    const auto readRows = [&](const TupleBufferRef& ref, const auto& fields, const auto& visit)
    {
        for (nautilus::val<uint64_t> index = 0; index < count; ++index)
        {
            visit(ref.readRecord(fields, recordBuffer, index));
        }
    };
    const auto& provider = executionCtx.pipelineMemoryProvider.bufferProvider;
    if (count > 0)
    {
        if (invoke(isTableOrigin, handler, recordBuffer.getOriginId()))
        {
            const auto buffer = invoke(
                +[](OperatorHandler* ptr, WorkerThreadId worker, AbstractBufferProvider* buffers, uint64_t size)
                { return &dynamic_cast<JoinHandler&>(*ptr).tablePartition(worker, *buffers, size); },
                handler,
                executionCtx.workerThreadId,
                provider,
                nautilus::val<uint64_t>{getSizeInBytes(tableTupleLayout->getSchema())});
            PagedVectorRef partition{BorrowedNautilusBuffer::from(buffer), tableTupleLayout};
            readRows(*tableInputBufferRef, tableInputFields, [&](const Record& row) { partition.pushBack(row, provider); });
        }
        else if (invoke(+[](OperatorHandler* ptr) { return dynamic_cast<JoinHandler&>(*ptr).isTableComplete(); }, handler))
        {
            if (const auto buffer = invoke(getCompleteTable, handler); buffer != nullptr)
            {
                const PagedVectorRef table{BorrowedNautilusBuffer::from(buffer), tableTupleLayout};
                readRows(*streamInputBufferRef, streamInputFields, [&](const Record& row) { probeStreamRecord(executionCtx, table, row); });
            }
        }
        else
        {
            invoke(
                +[](OperatorHandler* ptr, AbstractBufferProvider* buffers, uint64_t size, const TupleBuffer* input, TupleBuffer* out)
                {
                    *out = dynamic_cast<JoinHandler&>(*ptr).createRowBatch(*buffers, size, input->getNumberOfTuples());
                    out->setCreationTimestampInMS(input->getCreationTimestampInMS());
                },
                handler,
                provider,
                nautilus::val<uint64_t>{getSizeInBytes(streamTupleLayout->getSchema())},
                recordBuffer.getReference(),
                streamBatch.asArg());
            PagedVectorRef batch{BorrowedNautilusBuffer::from(streamBatch.asArg()), streamTupleLayout};
            readRows(*streamInputBufferRef, streamInputFields, [&](const Record& row) { batch.pushBack(row, provider); });
        }
    }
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

void NestedLoopStreamTableJoinPhysicalOperator::probeBatch(ExecutionContext& executionCtx, const PagedVectorRef& streamBatch) const
{
    const auto buffer = invoke(getCompleteTable, executionCtx.getGlobalOperatorHandler(operatorHandlerId));
    if (buffer != nullptr)
    {
        const PagedVectorRef table{BorrowedNautilusBuffer::from(buffer), tableTupleLayout};
        for (const auto row : streamBatch)
        {
            probeStreamRecord(executionCtx, table, row);
        }
    }
}

void NestedLoopStreamTableJoinPhysicalOperator::probeReleasedBatches(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    using Batches = std::vector<TupleBuffer>;
    nautilus::val<Batches> pending;
    const auto count = invoke(
        +[](OperatorHandler* ptr, const TupleBuffer* buffer, Batches* out)
        {
            *out = dynamic_cast<JoinHandler&>(*ptr).tryCompleteTable(buffer->getWatermark(), sequenceData(*buffer), buffer->getOriginId());
            return out->size();
        },
        executionCtx.getGlobalOperatorHandler(operatorHandlerId),
        recordBuffer.getReference(),
        &pending);
    for (nautilus::val<uint64_t> index = 0; index < count; ++index)
    {
        const auto batch = invoke(+[](const Batches* batches, uint64_t batchIndex) { return &batches->at(batchIndex); }, &pending, index);
        const auto borrowed = BorrowedNautilusBuffer::from(batch);
        RecordBuffer streamBuffer{borrowed};
        const PagedVectorRef rows{borrowed, streamTupleLayout};
        const nautilus::val<ChunkNumber> chunk{ChunkNumber::INITIAL + index};
        if (index + 1 == count)
        {
            executionCtx.currentTs = streamBuffer.getCreatingTs();
            executionCtx.chunkNumber = chunk;
            probeBatch(executionCtx, rows);
        }
        else
        {
            ExecutionContext chunkCtx{executionCtx.pipelineContext, executionCtx.pipelineMemoryProvider.arena.getArena()};
            chunkCtx.originId = outputOriginId;
            chunkCtx.sequenceNumber = executionCtx.sequenceNumber;
            chunkCtx.chunkNumber = chunk;
            chunkCtx.lastChunk = false;
            chunkCtx.currentTs = streamBuffer.getCreatingTs();
            chunkCtx.watermarkTs = executionCtx.watermarkTs;
            openChild(chunkCtx, streamBuffer);
            probeBatch(chunkCtx, rows);
            chunkCtx.watermarkTs = executionCtx.watermarkTs;
            closeChild(chunkCtx, streamBuffer);
        }
    }
}

void NestedLoopStreamTableJoinPhysicalOperator::close(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    const auto handler = executionCtx.getGlobalOperatorHandler(operatorHandlerId);
    auto& state = dynamic_cast<NestedLoopStreamTableJoinOutputState&>(*executionCtx.getLocalState(id));
    if (invoke(isTableOrigin, handler, recordBuffer.getOriginId()))
    {
        probeReleasedBatches(executionCtx, recordBuffer);
    }
    else if (state.streamBatch.isValid())
    {
        const auto queued = invoke(
            +[](OperatorHandler* ptr, TupleBuffer* batch) { return dynamic_cast<JoinHandler&>(*ptr).tryQueueStreamBatch(*batch); },
            handler,
            state.streamBatch.asArg());
        if (!queued)
        {
            probeBatch(executionCtx, PagedVectorRef{BorrowedNautilusBuffer::from(state.streamBatch.asArg()), streamTupleLayout});
        }
    }

    nautilus::val<PublishedWatermark> publication;
    invoke(
        +[](OperatorHandler* ptr, const TupleBuffer* buffer, SequenceNumber closingSequence, PublishedWatermark* out)
        {
            *out = dynamic_cast<JoinHandler&>(*ptr).publishOutputWatermark(
                buffer->getWatermark(), sequenceData(*buffer), buffer->getOriginId(), closingSequence);
        },
        handler,
        recordBuffer.getReference(),
        executionCtx.sequenceNumber,
        &publication);
    const nautilus::val<WatermarkPlacement> placement
        = readValueFromMemRef<std::underlying_type_t<WatermarkPlacement>>(getMemberRef(&publication, &PublishedWatermark::placement));
    const nautilus::val<Timestamp> publishedWatermark{publication.get(&PublishedWatermark::watermark)};
    executionCtx.watermarkTs = state.watermark;
    if (placement == WatermarkPlacement::DataBuffer)
    {
        executionCtx.watermarkTs = publishedWatermark;
    }
    closeChild(executionCtx, recordBuffer);
    if (placement == WatermarkPlacement::EmptyBuffer)
    {
        const nautilus::val<SequenceNumber> watermarkSequence{publication.get(&PublishedWatermark::sequence)};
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

std::string NestedLoopStreamTableJoinPhysicalOperator::describe() const
{
    return joinFunction.describe();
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
