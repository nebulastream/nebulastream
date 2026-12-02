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

#include <StreamTableJoin/StreamTableJoinOperatorHandler.hpp>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <map>
#include <mutex>
#include <utility>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Interface/BTree/BTree.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/QueryTerminationType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sequencing/SequenceData.hpp>
#include <Time/Timestamp.hpp>
#include <ErrorHandling.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{

StreamTableJoinOperatorHandler::StreamTableJoinOperatorHandler(
    const std::vector<OriginId>& tableOrigins,
    const std::vector<OriginId>& inputOrigins,
    TableIndexFactory pendingTreeFactory,
    TableIndexFactory tableIndexFactory,
    const uint64_t maxWatermarkGap)
    : tableIndexFactory(std::move(tableIndexFactory))
    , pendingTreeFactory(std::move(pendingTreeFactory))
    , tableOrigins(tableOrigins)
    , tableWatermarks(tableOrigins)
    , outputWatermarks(inputOrigins)
{
    PRECONDITION(!this->tableOrigins.empty(), "Stream-table join requires at least one table origin");
    if (maxWatermarkGap > 0 && inputOrigins.size() > 1)
    {
        watermarkGapThrottle.emplace(inputOrigins, maxWatermarkGap);
        throttleWatermarks = std::make_unique<MultiOriginWatermarkProcessor>(inputOrigins);
        voterOrigin = inputOrigins.front();
    }
}

StreamTableJoinOperatorHandler::~StreamTableJoinOperatorHandler() = default;

void StreamTableJoinOperatorHandler::start(PipelineExecutionContext& pipelineExecutionContext)
{
    if (watermarkGapThrottle)
    {
        const std::scoped_lock lock(throttleLifetimeMutex);
        if (startedPipelines++ == 0)
        {
            watermarkGapThrottle->start(pipelineExecutionContext.newInternalBackpressureVoter(voterOrigin));
        }
    }
}

void StreamTableJoinOperatorHandler::stop(QueryTerminationType, PipelineExecutionContext&)
{
    if (watermarkGapThrottle)
    {
        const std::scoped_lock lock(throttleLifetimeMutex);
        if (startedPipelines > 0 && --startedPipelines == 0)
        {
            watermarkGapThrottle->stop();
        }
    }
}

void StreamTableJoinOperatorHandler::lock()
{
    stateMutex.lock();
}

void StreamTableJoinOperatorHandler::unlock()
{
    stateMutex.unlock();
}

StateLockGuard::StateLockGuard(OperatorHandler* handler, const bool acquireNow)
    : handler(&dynamic_cast<StreamTableJoinOperatorHandler&>(*handler))
{
    if (acquireNow)
    {
        acquire(this);
    }
}

StateLockGuard::~StateLockGuard()
{
    release(this);
}

void StateLockGuard::acquire(StateLockGuard* guard)
{
    if (!guard->held)
    {
        guard->handler->lock();
        guard->held = true;
    }
}

void StateLockGuard::release(StateLockGuard* guard) noexcept
{
    if (guard->held)
    {
        guard->held = false;
        guard->handler->unlock();
    }
}

TupleBuffer* StreamTableJoinOperatorHandler::getTableBufferIfExists()
{
    return tableBuffer.has_value() ? &tableBuffer.value() : nullptr;
}

TupleBuffer* StreamTableJoinOperatorHandler::getTableIndexIfExists()
{
    return tableIndex.has_value() ? &tableIndex.value() : nullptr;
}

namespace
{
TupleBuffer createPagedVectorBuffer(AbstractBufferProvider& bufferProvider, const uint64_t tupleSize)
{
    /// The main buffer of the paged vector, with pages of the pooled buffer size, as for the other paged vector state.
    auto buffer = bufferProvider.getUnpooledBuffer(PagedVector::getMainBufferSize());
    if (not buffer.has_value())
    {
        throw BufferAllocationFailure("No unpooled TupleBuffer available for the paged vector of a stream-table join");
    }
    PagedVector::init(buffer.value(), bufferProvider.getBufferSize(), tupleSize);
    return std::move(buffer).value();
}
}

TupleBuffer* StreamTableJoinOperatorHandler::getOrCreateTableBuffer(AbstractBufferProvider* bufferProvider, const uint64_t tupleSize)
{
    PRECONDITION(bufferProvider != nullptr, "Buffer provider must not be null");
    if (!tableBuffer.has_value())
    {
        tableBuffer.emplace(createPagedVectorBuffer(*bufferProvider, tupleSize));
    }
    return &tableBuffer.value();
}

TupleBuffer* StreamTableJoinOperatorHandler::getOrCreateTableIndex(AbstractBufferProvider* bufferProvider)
{
    PRECONDITION(bufferProvider != nullptr, "Buffer provider must not be null");
    PRECONDITION(static_cast<bool>(tableIndexFactory), "Stream-table join has no table index");
    if (!tableIndex.has_value())
    {
        INVARIANT(!isTableSealed(), "A sealed table must not be changed");
        tableIndex.emplace(tableIndexFactory(*bufferProvider));
    }
    return &tableIndex.value();
}

bool StreamTableJoinOperatorHandler::isTableSealed() const
{
    return tableSealed.load(std::memory_order_acquire);
}

uint64_t StreamTableJoinOperatorHandler::nextTableRowNumber()
{
    ++tableIndexRows;
    return nextTableRow++;
}

namespace
{
/// Below this size the index just grows. Kept small: rows can carry large VARSIZED values, and an ASOF join over few keys retains about
/// one row per key after a compaction.
constexpr uint64_t MIN_TABLE_INDEX_SIZE_FOR_COMPACTION = 4;
}

bool StreamTableJoinOperatorHandler::shouldCompactTableIndex(const Timestamp watermark) const
{
    if (isTableSealed() || !tableIndex.has_value() || watermark == Timestamp{Timestamp::INVALID_VALUE}
        || watermark <= tableIndexCompactionWatermark)
    {
        return false;
    }
    return tableIndexRows >= std::max(2 * tableIndexRowsAfterCompaction, MIN_TABLE_INDEX_SIZE_FOR_COMPACTION);
}

TupleBuffer* StreamTableJoinOperatorHandler::beginTableIndexCompaction(AbstractBufferProvider* bufferProvider)
{
    PRECONDITION(bufferProvider != nullptr, "Buffer provider must not be null");
    PRECONDITION(static_cast<bool>(tableIndexFactory), "Stream-table join has no table index");
    PRECONDITION(!compactedTableIndex.has_value(), "Table index compaction already in progress");
    compactedTableIndex.emplace(tableIndexFactory(*bufferProvider));
    return &compactedTableIndex.value();
}

void StreamTableJoinOperatorHandler::finishTableIndexCompaction(const Timestamp watermark, const uint64_t retainedRows)
{
    PRECONDITION(compactedTableIndex.has_value(), "No table index compaction in progress");
    tableIndex.swap(compactedTableIndex);
    compactedTableIndex.reset();
    tableIndexRows = retainedRows;
    tableIndexRowsAfterCompaction = retainedRows;
    tableIndexCompactionWatermark = watermark;
}

namespace
{
/// Below this many released rows the pending tree is not rebuilt.
constexpr uint64_t MIN_RELEASED_PENDING_ROWS_FOR_COMPACTION = 64;
}

TupleBuffer* StreamTableJoinOperatorHandler::getOrCreatePendingTree(AbstractBufferProvider* bufferProvider)
{
    PRECONDITION(bufferProvider != nullptr, "Buffer provider must not be null");
    if (!pendingTree.has_value())
    {
        pendingTree.emplace(pendingTreeFactory(*bufferProvider));
    }
    return &pendingTree.value();
}

uint64_t StreamTableJoinOperatorHandler::getReleasedPendingRows() const
{
    return releasedPendingRows;
}

bool StreamTableJoinOperatorHandler::setReleasedPendingRows(const uint64_t releasedRows)
{
    PRECONDITION(pendingTree.has_value(), "No pending tree");
    const auto size = BTree::load(pendingTree.value()).size();
    PRECONDITION(releasedRows >= releasedPendingRows && releasedRows <= size, "Released pending rows must grow within the tree");
    releasedPendingRows = releasedRows;
    return releasedRows >= MIN_RELEASED_PENDING_ROWS_FOR_COMPACTION && 2 * releasedRows >= size;
}

TupleBuffer* StreamTableJoinOperatorHandler::beginPendingCompaction(AbstractBufferProvider* bufferProvider)
{
    PRECONDITION(bufferProvider != nullptr, "Buffer provider must not be null");
    PRECONDITION(!compactedPendingTree.has_value(), "Pending compaction already in progress");
    compactedPendingTree.emplace(pendingTreeFactory(*bufferProvider));
    return &compactedPendingTree.value();
}

void StreamTableJoinOperatorHandler::finishPendingCompaction()
{
    PRECONDITION(compactedPendingTree.has_value(), "No pending compaction in progress");
    pendingTree.swap(compactedPendingTree);
    compactedPendingTree.reset();
    releasedPendingRows = 0;
}

Timestamp
StreamTableJoinOperatorHandler::updateTableWatermark(const Timestamp watermark, const SequenceData sequenceData, const OriginId originId)
{
    /// Table buffers without a watermark (no TIME clause) still count as progress at watermark zero: the processor needs every
    /// sequence number to apply the infinite watermark of the source's end-of-stream buffer.
    const auto progress = watermark == Timestamp{Timestamp::INVALID_VALUE} ? Timestamp{Timestamp::INITIAL_VALUE} : watermark;
    currentTableWatermark = tableWatermarks.updateWatermark(progress, sequenceData, originId).global;
    updateThrottle(progress, sequenceData, originId);
    if (currentTableWatermark == Timestamp{Timestamp::INFINITE_VALUE})
    {
        tableSealed.store(true, std::memory_order_release);
    }
    return currentTableWatermark;
}

Timestamp StreamTableJoinOperatorHandler::getTableWatermark() const
{
    return currentTableWatermark;
}

void StreamTableJoinOperatorHandler::updateStreamWatermark(const Timestamp watermark, const SequenceData sequenceData, const OriginId originId)
{
    updateThrottle(
        watermark == Timestamp{Timestamp::INVALID_VALUE} ? Timestamp{Timestamp::INITIAL_VALUE} : watermark, sequenceData, originId);
}

void StreamTableJoinOperatorHandler::updateThrottle(const Timestamp watermark, const SequenceData sequenceData, const OriginId originId)
{
    if (!watermarkGapThrottle)
    {
        return;
    }
    const auto update = throttleWatermarks->updateWatermark(watermark, sequenceData, originId);
    /// As in WindowBasedOperatorHandler: exactly one update observes each rise of the minimal watermark.
    const auto newValue = update.global.getRawValue();
    auto highest = highestThrottleWatermark.load();
    bool advancedGlobal = false;
    while (newValue > highest)
    {
        if (highestThrottleWatermark.compare_exchange_weak(highest, newValue))
        {
            advancedGlobal = true;
            break;
        }
    }
    if (watermarkGapThrottle->mayChangeVotes(originId, update.origin, update.global, update.originAdvanced, advancedGlobal))
    {
        watermarkGapThrottle->onWatermarksMoved(*throttleWatermarks);
    }
}

Timestamp
StreamTableJoinOperatorHandler::updateOutputWatermark(const Timestamp watermark, const SequenceData sequenceData, const OriginId originId)
{
    if (watermark == Timestamp{Timestamp::INVALID_VALUE})
    {
        return outputWatermarks.getCurrentWatermark();
    }
    return outputWatermarks.updateWatermark(watermark, sequenceData, originId).global;
}

bool StreamTableJoinOperatorHandler::isTableOrigin(const OriginId originId) const
{
    return std::ranges::find(tableOrigins, originId) != tableOrigins.end();
}

uint64_t StreamTableJoinOperatorHandler::packOutputChunk(const ChunkNumber chunkNumber, const bool lastChunk)
{
    return (chunkNumber.getRawValue() << 1U) | static_cast<uint64_t>(lastChunk);
}

void StreamTableJoinOperatorHandler::addPendingRow(const OriginId originId, const SequenceNumber sequenceNumber, const Timestamp watermark)
{
    const std::scoped_lock lock(sequenceMutex);
    auto& state = streamSequences[{originId, sequenceNumber}];
    ++state.pendingRows;
    if (state.watermark == Timestamp{Timestamp::INVALID_VALUE}
        || (watermark != Timestamp{Timestamp::INVALID_VALUE} && watermark > state.watermark))
    {
        state.watermark = watermark;
    }
}

uint64_t StreamTableJoinOperatorHandler::emitChunk(std::map<std::pair<OriginId, SequenceNumber>, StreamSequenceState>::iterator state)
{
    auto& [lastInputChunk, closedInputChunks, pendingRows, nextOutputChunk, watermark] = state->second;
    const ChunkNumber chunkNumber{nextOutputChunk++};
    const bool complete = lastInputChunk != INVALID<ChunkNumber>
        && closedInputChunks == lastInputChunk.getRawValue() - ChunkNumber::INITIAL + 1 && pendingRows == 0;
    if (complete)
    {
        streamSequences.erase(state);
    }
    return packOutputChunk(chunkNumber, complete);
}

uint64_t StreamTableJoinOperatorHandler::closeStreamChunk(
    const OriginId originId, const SequenceNumber sequenceNumber, const ChunkNumber inputChunk, const bool inputLastChunk)
{
    const std::scoped_lock lock(sequenceMutex);
    auto state = streamSequences.find({originId, sequenceNumber});
    if (state == streamSequences.end())
    {
        /// The common case: a sequence in one chunk without pending rows passes its chunk through.
        if (inputLastChunk && inputChunk == ChunkNumber{ChunkNumber::INITIAL})
        {
            return packOutputChunk(ChunkNumber{ChunkNumber::INITIAL}, true);
        }
        state = streamSequences.emplace(std::pair{originId, sequenceNumber}, StreamSequenceState{}).first;
    }
    if (inputLastChunk)
    {
        INVARIANT(
            state->second.lastInputChunk == INVALID<ChunkNumber>, "Stream sequence {} of origin {} has two last chunks", sequenceNumber, originId);
        state->second.lastInputChunk = inputChunk;
    }
    ++state->second.closedInputChunks;
    return emitChunk(state);
}

uint64_t
StreamTableJoinOperatorHandler::closePendingRelease(const OriginId originId, const SequenceNumber sequenceNumber, const uint64_t releasedRows)
{
    const std::scoped_lock lock(sequenceMutex);
    const auto state = streamSequences.find({originId, sequenceNumber});
    INVARIANT(state != streamSequences.end(), "Released pending rows of unknown stream sequence {} of origin {}", sequenceNumber, originId);
    INVARIANT(
        state->second.pendingRows >= releasedRows,
        "Released {} pending rows of stream sequence {} of origin {}, but only {} are pending",
        releasedRows,
        sequenceNumber,
        originId,
        state->second.pendingRows);
    state->second.pendingRows -= releasedRows;
    return emitChunk(state);
}

Timestamp StreamTableJoinOperatorHandler::getPendingWatermark(const OriginId originId, const SequenceNumber sequenceNumber)
{
    const std::scoped_lock lock(sequenceMutex);
    const auto state = streamSequences.find({originId, sequenceNumber});
    INVARIANT(state != streamSequences.end(), "Pending rows of unknown stream sequence {} of origin {}", sequenceNumber, originId);
    return state->second.watermark;
}

}
