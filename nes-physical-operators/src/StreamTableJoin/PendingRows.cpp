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

#include <StreamTableJoin/PendingRows.hpp>

#include <cstdint>
#include <functional>
#include <memory>

#include <DataTypes/VarVal.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BTree/BTreeRef.hpp>
#include <Interface/NESStrongTypeRef.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/TimestampRef.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <StreamTableJoin/StreamTableJoinOperatorHandler.hpp>
#include <Time/Timestamp.hpp>
#include <fmt/format.h>
#include <CompilationContext.hpp>
#include <ExecutionContext.hpp>
#include <function.hpp>
#include <select.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES
{

const Record::RecordFieldIdentifier& pendingTimestampField()
{
    static const Record::RecordFieldIdentifier Field
        = QualifiedIdentifier::create(Identifier::parse("streamtablejoin"), Identifier::parse("pendingts"));
    return Field;
}

const Record::RecordFieldIdentifier& pendingOriginField()
{
    static const Record::RecordFieldIdentifier Field
        = QualifiedIdentifier::create(Identifier::parse("streamtablejoin"), Identifier::parse("pendingorigin"));
    return Field;
}

const Record::RecordFieldIdentifier& pendingSequenceField()
{
    static const Record::RecordFieldIdentifier Field
        = QualifiedIdentifier::create(Identifier::parse("streamtablejoin"), Identifier::parse("pendingseq"));
    return Field;
}

std::shared_ptr<BTreeComparator>
createPendingRowsComparator(CompilationContext& compilationContext, const PendingRowsLayout& layout, const OperatorId operatorId)
{
    return std::make_shared<BTreeComparator>(
        compilationContext,
        layout.sortKeyLayout,
        fmt::format("streamTableJoinPendingComparator:{}", operatorId.getRawValue()),
        [](const Record& lhs, const Record& rhs) -> nautilus::val<bool>
        {
            return lhs.read(pendingTimestampField()).getRawValueAs<nautilus::val<uint64_t>>()
                < rhs.read(pendingTimestampField()).getRawValueAs<nautilus::val<uint64_t>>();
        });
}

namespace
{
nautilus::val<TupleBuffer*> getPendingTree(ExecutionContext& executionCtx, const OperatorHandlerId operatorHandlerId)
{
    return invoke(
        +[](OperatorHandler* ptr, AbstractBufferProvider* bufferProvider)
        { return dynamic_cast<StreamTableJoinOperatorHandler&>(*ptr).getOrCreatePendingTree(bufferProvider); },
        executionCtx.getGlobalOperatorHandler(operatorHandlerId),
        executionCtx.pipelineMemoryProvider.bufferProvider);
}
}

void appendPendingRow(
    ExecutionContext& executionCtx,
    const OperatorHandlerId operatorHandlerId,
    const PendingRowsLayout& layout,
    const BTreeComparator& comparator,
    Record& row,
    const nautilus::val<Timestamp>& timestamp)
{
    row.write(pendingTimestampField(), VarVal{timestamp.convertToValue()});
    row.write(pendingOriginField(), VarVal{executionCtx.originId.convertToValue()});
    row.write(pendingSequenceField(), VarVal{executionCtx.sequenceNumber.convertToValue()});
    invoke(
        +[](OperatorHandler* ptr, const OriginId originId, const SequenceNumber sequenceNumber, const Timestamp watermark)
        { dynamic_cast<StreamTableJoinOperatorHandler&>(*ptr).addPendingRow(originId, sequenceNumber, watermark); },
        executionCtx.getGlobalOperatorHandler(operatorHandlerId),
        executionCtx.originId,
        executionCtx.sequenceNumber,
        executionCtx.watermarkTs);
    const BTreeRef pendingTree{BorrowedNautilusBuffer::from(getPendingTree(executionCtx, operatorHandlerId)), layout.entryLayout};
    pendingTree.append(row, executionCtx.pipelineMemoryProvider.bufferProvider, comparator);
}

void releasePendingRows(
    ExecutionContext& executionCtx,
    const OperatorHandlerId operatorHandlerId,
    const PendingRowsLayout& layout,
    const BTreeComparator& comparator,
    const nautilus::val<Timestamp>& watermark,
    const nautilus::val<bool>& releaseAll,
    const std::function<void(const Record&, const nautilus::val<Timestamp>&)>& probe,
    const std::function<void()>& openGroup,
    const std::function<void()>& closeGroup)
{
    const auto handler = executionCtx.getGlobalOperatorHandler(operatorHandlerId);
    const auto bufferProvider = executionCtx.pipelineMemoryProvider.bufferProvider;
    const BTreeRef pendingTree{BorrowedNautilusBuffer::from(getPendingTree(executionCtx, operatorHandlerId)), layout.entryLayout};
    const auto numberOfRows = pendingTree.size();
    const auto firstWaiting = invoke(
        +[](OperatorHandler* ptr) { return dynamic_cast<StreamTableJoinOperatorHandler&>(*ptr).getReleasedPendingRows(); }, handler);

    /// The rows before the watermark: released rows and the rows to release now, all in front of the rows that keep waiting.
    Record watermarkRow;
    watermarkRow.write(pendingTimestampField(), VarVal{watermark.convertToValue()});
    const auto endOfReleased = nautilus::select(releaseAll, numberOfRows, pendingTree.lowerBound(watermarkRow, comparator));

    /// Rows are released in timestamp order; every run of rows of the same stream sequence becomes one emission under that sequence.
    /// Each run opens, fills and closes the operators after the join within one iteration of the outer loop: Nautilus traces both
    /// sides of every branch, so a close in a separate branch would also be traced on a path that opened nothing. The loops count
    /// indices; `at` finds a row by index.
    nautilus::val<uint64_t> groupStart = firstWaiting;
    while (groupStart < endOfReleased)
    {
        const auto first = pendingTree.at(groupStart);
        const auto groupOrigin = first.read(pendingOriginField()).getRawValueAs<nautilus::val<uint64_t>>();
        const auto groupSequence = first.read(pendingSequenceField()).getRawValueAs<nautilus::val<uint64_t>>();
        nautilus::val<uint64_t> groupEnd = groupStart + nautilus::val<uint64_t>{1};
        nautilus::val<bool> inGroup = groupEnd < endOfReleased;
        while (inGroup)
        {
            const auto next = pendingTree.at(groupEnd);
            inGroup = next.read(pendingOriginField()).getRawValueAs<nautilus::val<uint64_t>>() == groupOrigin
                && next.read(pendingSequenceField()).getRawValueAs<nautilus::val<uint64_t>>() == groupSequence;
            if (inGroup)
            {
                groupEnd = groupEnd + nautilus::val<uint64_t>{1};
                inGroup = groupEnd < endOfReleased;
            }
        }

        executionCtx.originId = nautilus::val<OriginId>{groupOrigin};
        executionCtx.sequenceNumber = nautilus::val<SequenceNumber>{groupSequence};
        executionCtx.watermarkTs = nautilus::val<Timestamp>{invoke(
            +[](OperatorHandler* ptr, const uint64_t originId, const uint64_t sequenceNumber)
            {
                return dynamic_cast<StreamTableJoinOperatorHandler&>(*ptr)
                    .getPendingWatermark(OriginId{originId}, SequenceNumber{sequenceNumber})
                    .getRawValue();
            },
            handler,
            groupOrigin,
            groupSequence)};
        executionCtx.chunkNumber = nautilus::val<ChunkNumber>{INITIAL_CHUNK_NUMBER};
        executionCtx.lastChunk = false;
        openGroup();
        for (auto it = pendingTree.iteratorAt(groupStart); it != pendingTree.end(groupEnd); ++it)
        {
            const auto row = *it;
            probe(row, nautilus::val<Timestamp>{row.read(pendingTimestampField()).getRawValueAs<nautilus::val<uint64_t>>()});
        }
        const auto packed = invoke(
            +[](OperatorHandler* ptr, const uint64_t originId, const uint64_t sequenceNumber, const uint64_t releasedRows)
            {
                return dynamic_cast<StreamTableJoinOperatorHandler&>(*ptr).closePendingRelease(
                    OriginId{originId}, SequenceNumber{sequenceNumber}, releasedRows);
            },
            handler,
            groupOrigin,
            groupSequence,
            groupEnd - groupStart);
        executionCtx.chunkNumber = nautilus::val<ChunkNumber>{packed >> nautilus::val<uint64_t>{1}};
        executionCtx.lastChunk = (packed & nautilus::val<uint64_t>{1}) == nautilus::val<uint64_t>{1};
        closeGroup();
        groupStart = groupEnd;
    }

    const auto rebuild = invoke(
        +[](OperatorHandler* ptr, const uint64_t releasedRows)
        { return dynamic_cast<StreamTableJoinOperatorHandler&>(*ptr).setReleasedPendingRows(releasedRows); },
        handler,
        endOfReleased);
    if (rebuild)
    {
        /// Released rows make up half of the tree: copy the waiting rows into a new tree, which costs at most as much as releasing did.
        const BTreeRef compactedTree{
            BorrowedNautilusBuffer::from(invoke(
                +[](OperatorHandler* ptr, AbstractBufferProvider* provider)
                { return dynamic_cast<StreamTableJoinOperatorHandler&>(*ptr).beginPendingCompaction(provider); },
                handler,
                bufferProvider)),
            layout.entryLayout};
        for (auto it = pendingTree.iteratorAt(endOfReleased); it != pendingTree.end(numberOfRows); ++it)
        {
            compactedTree.append(*it, bufferProvider, comparator);
        }
        invoke(+[](OperatorHandler* ptr) { dynamic_cast<StreamTableJoinOperatorHandler&>(*ptr).finishPendingCompaction(); }, handler);
    }
}

void setStreamChunkForClose(ExecutionContext& executionCtx, const OperatorHandlerId operatorHandlerId, RecordBuffer& recordBuffer)
{
    const auto packed = invoke(
        +[](OperatorHandler* ptr,
            const OriginId originId,
            const SequenceNumber sequenceNumber,
            const ChunkNumber chunkNumber,
            const bool lastChunk)
        { return dynamic_cast<StreamTableJoinOperatorHandler&>(*ptr).closeStreamChunk(originId, sequenceNumber, chunkNumber, lastChunk); },
        executionCtx.getGlobalOperatorHandler(operatorHandlerId),
        recordBuffer.getOriginId(),
        recordBuffer.getSequenceNumber(),
        recordBuffer.getChunkNumber(),
        recordBuffer.isLastChunk());
    executionCtx.chunkNumber = nautilus::val<ChunkNumber>{packed >> nautilus::val<uint64_t>{1}};
    executionCtx.lastChunk = (packed & nautilus::val<uint64_t>{1}) == nautilus::val<uint64_t>{1};
}

}
