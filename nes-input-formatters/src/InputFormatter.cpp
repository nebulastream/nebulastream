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

#include <InputFormatter.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Logger/Logger.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <OutputSequencer.hpp>
#include <RawBufferIndex.hpp>
#include <RawTupleBuffer.hpp>
#include <SequenceShredder.hpp>
#include <function.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES
{

namespace
{

/// Some indexers (e.g., SIMDJSON) read up to 64 bytes past the end of the data they index
constexpr size_t SPANNING_RECORD_PADDING = 64;

/// Constructs a spanning tuple (string) that spans over at least two buffers (stagedBuffersSpan).
/// First, determines the start of the spanning tuple in the first buffer to format. Constructs a spanning tuple from the required bytes.
/// Second, appends all bytes of all raw buffers that are not the last buffer to the spanning tuple.
/// Third, determines the end of the spanning tuple in the last buffer to format. Appends the required bytes to the spanning tuple.
void processSpanningTuple(
    const std::span<const StagedBuffer>& stagedBuffersSpan, std::span<char> spanningTupleBuffer, const InputFormatIndexer& indexer)
{
    INVARIANT(stagedBuffersSpan.size() >= 2, "A spanning tuple must span across at least two buffers");

    size_t offset = 0;
    auto boundsCheckedCopy = [&spanningTupleBuffer, &offset](std::string_view source)
    {
        INVARIANT(offset + source.size() <= spanningTupleBuffer.size(), "Buffer overflow: insufficient space in spanning tuple buffer");

        auto destSubspan = spanningTupleBuffer.subspan(offset, source.size());
        std::ranges::copy(source, destSubspan.begin());
        offset += source.size();
    };

    /// Wrap the spanning tuple in delimiter bytes (if exist) and copy the trailing bytes of the first buffer into the spanning tuple
    boundsCheckedCopy(indexer.getTupleDelimitingBytes());
    boundsCheckedCopy(stagedBuffersSpan.front().getTrailingBytes(indexer.getTupleDelimitingBytes().size()));

    /// Copy all complete buffers between the first and the last into the spanning tuple
    for (const auto& buffer : stagedBuffersSpan.subspan(1, stagedBuffersSpan.size() - 2))
    {
        boundsCheckedCopy(buffer.getBufferView());
    }

    /// Copy the leading bytes of the last buffer into the spanning tuple and wrap the spanning tuple with delimiting bytes (if exist)
    boundsCheckedCopy(stagedBuffersSpan.back().getLeadingBytes());
    boundsCheckedCopy(indexer.getTupleDelimitingBytes());
}

size_t calculateSizeOfSpanningTuple(const std::span<const StagedBuffer> spanningTupleBuffers, const size_t sizeOfTupleDelimitingBytes)
{
    size_t sizeOfSpanningTuple = 0;
    sizeOfSpanningTuple += (2 * sizeOfTupleDelimitingBytes);
    sizeOfSpanningTuple += spanningTupleBuffers.front().getTrailingBytes(sizeOfTupleDelimitingBytes).size();
    for (size_t i = 1; i < spanningTupleBuffers.size() - 1; ++i)
    {
        sizeOfSpanningTuple += spanningTupleBuffers[i].getSizeOfBufferInBytes();
    }
    sizeOfSpanningTuple += spanningTupleBuffers.back().getLeadingBytes().size();
    return sizeOfSpanningTuple;
}

/// Creates a record source for a spanning tuple and determines the raw buffer that owns it (the buffer containing its first byte).
/// Returns nullopt, if the spanning tuple is empty, or if it is the incomplete first record of a stream that started mid stream.
std::optional<OwnedSpanningRecord>
createSpanningRecord(const std::vector<StagedBuffer>& spanningBuffers, const InputFormatIndexer& indexer, const bool keepsFirstRecord)
{
    const auto sizeOfTupleDelimiter = indexer.getTupleDelimitingBytes().size();
    const auto sizeOfSpanningTuple = calculateSizeOfSpanningTuple(spanningBuffers, sizeOfTupleDelimiter);
    /// If the spanning tuple consists only of delimiters, it is empty and we can skip processing it
    if (sizeOfSpanningTuple <= sizeOfTupleDelimiter * 2)
    {
        return std::nullopt;
    }

    /// The start-of-stream sentinel (a staged buffer without payload) precedes the first record of the stream. If the stream did not
    /// start at the initial sequence number (recovery), the first record is (potentially) missing its head and we discard it.
    const bool startsAtStreamStart = spanningBuffers.front().getBufferView().empty();
    if (startsAtStreamStart and not keepsFirstRecord)
    {
        NES_DEBUG("Discarding the first (incomplete) record of a stream that started mid stream");
        return std::nullopt;
    }

    /// The owner is the first buffer that contributes bytes to the record
    std::optional<size_t> ownerIdx;
    if (not spanningBuffers.front().getTrailingBytes(sizeOfTupleDelimiter).empty())
    {
        ownerIdx = 0;
    }
    for (size_t i = 1; not ownerIdx.has_value() and i + 1 < spanningBuffers.size(); ++i)
    {
        if (not spanningBuffers[i].getBufferView().empty())
        {
            ownerIdx = i;
        }
    }
    if (not ownerIdx.has_value())
    {
        INVARIANT(not spanningBuffers.back().getLeadingBytes().empty(), "A non-empty spanning tuple must have an owner");
        ownerIdx = spanningBuffers.size() - 1;
    }

    OwnedSpanningRecord spanningRecord;
    spanningRecord.owner = spanningBuffers[*ownerIdx].getRawTupleBuffer().getSequenceNumber();
    spanningRecord.lastSequenceNumber = spanningBuffers.back().getRawTupleBuffer().getSequenceNumber();
    spanningRecord.part = (*ownerIdx == 0) ? RecordPart::Trailing : RecordPart::Opening;
    auto& source = spanningRecord.source;
    source.ownedBytes.resize(sizeOfSpanningTuple + SPANNING_RECORD_PADDING, '\0');
    processSpanningTuple(spanningBuffers, std::span(source.ownedBytes.data(), sizeOfSpanningTuple), indexer);
    source.data = source.ownedBytes.data();
    source.index = indexer.indexRawBuffer(std::string_view(source.data, sizeOfSpanningTuple));
    return spanningRecord;
}

/// We need thread_local variables to 'bridge' state between the indexing (open) and the emitting phase.
/// They must be thread_local, since multiple threads use them at the same time.
/// The output chunks that the current task emits
thread_local std::vector<OutputChunk> tlOutputChunks{};
/// A RawBufferIndex of the type that the indexer produces. Traced code calls the (virtual) functions of this object, which then operate
/// on the RawBufferIndex given as nautilus value. Must be replaced per formatter, since the thread_local persists across InputFormatters
/// on the same thread, which may use different indexers (and therefore different derived types).
thread_local std::unique_ptr<RawBufferIndex> tlDispatchRawBufferIndex{};

bool indexAndSequenceBufferProxy(
    const TupleBuffer* tupleBuffer, InputFormatIndexer* indexer, SequenceShredder* sequenceShredder, OutputSequencer* outputSequencer)
{
    tlOutputChunks.clear();

    TupleBuffer rawBuffer = *tupleBuffer;
    const std::string_view rawBytes{rawBuffer.getAvailableMemoryArea<char>().data(), rawBuffer.getNumberOfTuples()};
    auto rawBufferIndex = indexer->indexRawBuffer(rawBytes);
    const auto [offsetOfFirstTupleDelimiter, offsetOfLastTupleDelimiter] = rawBufferIndex->getTupleDelimiterOffsets();
    const bool hasTupleDelimiter = offsetOfFirstTupleDelimiter < rawBuffer.getBufferSize();

    const auto leadingResult = hasTupleDelimiter
        ? sequenceShredder->findLeadingSpanningTupleWithDelimiter(
              StagedBuffer{RawTupleBuffer{rawBuffer}, offsetOfFirstTupleDelimiter, offsetOfLastTupleDelimiter})
        : sequenceShredder->findSpanningTupleWithoutDelimiter(
              StagedBuffer{RawTupleBuffer{rawBuffer}, offsetOfFirstTupleDelimiter, offsetOfFirstTupleDelimiter});
    if (not leadingResult.isInRange)
    {
        return false;
    }
    const auto streamHead = sequenceShredder->getStreamHead();
    INVARIANT(streamHead.has_value(), "The stream head must be known for a buffer that is in range");
    const bool keepsFirstRecord = streamHead.value() == INITIAL<SequenceNumber>;

    std::vector<OwnedSpanningRecord> spanningRecords;
    if (leadingResult.spanningBuffers.getSize() >= 2)
    {
        if (auto spanningRecord = createSpanningRecord(leadingResult.spanningBuffers.getSpanningBuffers(), *indexer, keepsFirstRecord))
        {
            spanningRecords.emplace_back(std::move(spanningRecord.value()));
        }
    }
    if (hasTupleDelimiter)
    {
        const auto trailingResult = sequenceShredder->findTrailingSpanningTupleWithDelimiter(rawBuffer.getSequenceNumber());
        if (trailingResult.getSize() >= 2)
        {
            if (auto spanningRecord = createSpanningRecord(trailingResult.getSpanningBuffers(), *indexer, keepsFirstRecord))
            {
                spanningRecords.emplace_back(std::move(spanningRecord.value()));
            }
        }
    }

    RawBufferInfo info{
        .sequenceNumber = rawBuffer.getSequenceNumber(),
        .sizeInBytes = rawBytes.size(),
        .hasTupleDelimiter = hasTupleDelimiter,
        .offsetOfFirstTupleDelimiter = hasTupleDelimiter ? offsetOfFirstTupleDelimiter : 0,
        .offsetOfLastTupleDelimiter = hasTupleDelimiter ? offsetOfLastTupleDelimiter : 0,
        .sizeOfTupleDelimiter = indexer->getTupleDelimitingBytes().size(),
        .watermark = rawBuffer.getWatermark(),
        .creationTimestamp = rawBuffer.getCreationTimestampInMS(),
        .barriers = rawBuffer.getBarriers()};
    /// The sequencer takes over the barriers of the raw buffer and propagates them with the right output sequence number
    rawBuffer.setBarriers({});

    std::optional<RecordSource> innerRecords;
    if (hasTupleDelimiter and offsetOfFirstTupleDelimiter < offsetOfLastTupleDelimiter)
    {
        innerRecords = RecordSource{.rawBuffer = rawBuffer, .ownedBytes = {}, .data = rawBytes.data(), .index = std::move(rawBufferIndex)};
    }

    tlOutputChunks = outputSequencer->registerBuffer(*streamHead, std::move(info), std::move(innerRecords), std::move(spanningRecords));
    return true;
}

uint64_t getNumberOfOutputChunksProxy()
{
    return tlOutputChunks.size();
}

OutputChunk* getOutputChunkProxy(const uint64_t chunkIdx)
{
    return &tlOutputChunks.at(chunkIdx);
}

SequenceNumber getChunkSequenceNumberProxy(const OutputChunk* chunk)
{
    return chunk->sequenceNumber;
}

ChunkNumber getChunkNumberProxy(const OutputChunk* chunk)
{
    return chunk->chunkNumber;
}

bool getChunkIsLastProxy(const OutputChunk* chunk)
{
    return chunk->isLastChunk;
}

SequenceNumber getChunkPredecessorProxy(const OutputChunk* chunk)
{
    return chunk->predecessor;
}

Timestamp getChunkWatermarkProxy(const OutputChunk* chunk)
{
    return chunk->watermark;
}

Timestamp getChunkCreationTimestampProxy(const OutputChunk* chunk)
{
    return chunk->creationTimestamp;
}

int8_t* getChunkBarriersProxy(OutputChunk* chunk)
{
    /// The emit operator reads the barriers through this pointer (see ExecutionContext::barriers)
    return reinterpret_cast<int8_t*>(&chunk->barriers); /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

uint64_t getNumberOfChunkSourcesProxy(const OutputChunk* chunk)
{
    return chunk->sources.size();
}

int8_t* getChunkSourceDataProxy(OutputChunk* chunk, const uint64_t sourceIdx)
{
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast, cppcoreguidelines-pro-type-const-cast)
    return reinterpret_cast<int8_t*>(const_cast<char*>(chunk->sources.at(sourceIdx).data));
}

RawBufferIndex* getChunkSourceIndexProxy(OutputChunk* chunk, const uint64_t sourceIdx)
{
    return chunk->sources.at(sourceIdx).index.get();
}

void releaseOutputChunksProxy()
{
    /// Releases the raw buffers that the chunks kept alive
    tlOutputChunks.clear();
}

}

std::vector<DataType> InputFormatter::getAllDataTypes() const
{
    INVARIANT(false, "unsupported operation on InputFormatter");
    std::unreachable();
}

Record InputFormatter::readRecord(const std::vector<Record::RecordFieldIdentifier>&, const RecordBuffer&, nautilus::val<uint64_t>&) const
{
    INVARIANT(false, "Does not implement 'readRecord()'");
    std::unreachable();
}

TupleBufferRef::WriteRecordResult InputFormatter::writeRecord(
    nautilus::val<uint64_t>&, const RecordBuffer&, const Record&, const nautilus::val<AbstractBufferProvider*>&) const
{
    INVARIANT(false, "unsupported operation on InputFormatter");
    std::unreachable();
}

std::vector<Record::RecordFieldIdentifier> InputFormatter::getAllFieldNames() const
{
    INVARIANT(false, "unsupported operation on InputFormatter");
    std::unreachable();
}

nautilus::val<bool> InputFormatter::indexBuffer(const RecordBuffer& recordBuffer, const ArenaRef&) const
{
    return invoke(
        indexAndSequenceBufferProxy,
        recordBuffer.getReference(),
        nautilus::val<InputFormatIndexer*>(this->inputFormatIndexer.get()),
        nautilus::val<SequenceShredder*>(this->sequenceShredder.get()),
        nautilus::val<OutputSequencer*>(this->outputSequencer.get()));
}

void InputFormatter::emitFormattedRecords(ExecutionContext& executionCtx, RecordBuffer& recordBuffer, const ChildCallbacks& callbacks) const
{
    /// Traced code dispatches 'hasNext'/'readSpanningRecord' through this object (see 'tlDispatchRawBufferIndex')
    tlDispatchRawBufferIndex = this->inputFormatIndexer->indexRawBuffer({});
    const RawBufferIndex& dispatchIndex = *tlDispatchRawBufferIndex;

    const nautilus::val<uint64_t> numberOfChunks = nautilus::invoke(getNumberOfOutputChunksProxy);
    for (nautilus::val<uint64_t> chunkIdx = 0; chunkIdx < numberOfChunks; chunkIdx = chunkIdx + 1)
    {
        const nautilus::val<OutputChunk*> chunk = nautilus::invoke(getOutputChunkProxy, chunkIdx);

        /// Every chunk belongs to the output sequence number of the raw buffer that its records started in
        executionCtx.sequenceNumber = {nautilus::invoke(getChunkSequenceNumberProxy, chunk)};
        executionCtx.chunkNumber = {nautilus::invoke(getChunkNumberProxy, chunk)};
        executionCtx.lastChunk = nautilus::invoke(getChunkIsLastProxy, chunk);
        executionCtx.predecessor = {nautilus::invoke(getChunkPredecessorProxy, chunk)};
        executionCtx.watermarkTs = {nautilus::invoke(getChunkWatermarkProxy, chunk)};
        executionCtx.currentTs = {nautilus::invoke(getChunkCreationTimestampProxy, chunk)};
        executionCtx.barriers = nautilus::invoke(getChunkBarriersProxy, chunk);

        callbacks.open(executionCtx, recordBuffer);
        const nautilus::val<uint64_t> numberOfSources = nautilus::invoke(getNumberOfChunkSourcesProxy, chunk);
        for (nautilus::val<uint64_t> sourceIdx = 0; sourceIdx < numberOfSources; sourceIdx = sourceIdx + 1)
        {
            const nautilus::val<int8_t*> sourceData = nautilus::invoke(getChunkSourceDataProxy, chunk, sourceIdx);
            const nautilus::val<RawBufferIndex*> sourceIndex = nautilus::invoke(getChunkSourceIndexProxy, chunk, sourceIdx);
            for (nautilus::val<uint64_t> recordIdx = 0; dispatchIndex.hasNext(recordIdx, sourceIndex); recordIdx = recordIdx + 1)
            {
                auto record = dispatchIndex.readSpanningRecord(
                    this->projections, sourceData, recordIdx, *this->inputFormatIndexer, sourceIndex, *this->memoryProvider);
                callbacks.execute(executionCtx, record);
            }
        }
        callbacks.close(executionCtx, recordBuffer);
        /// The child operators are closed; drop their state so that nothing carries over into the next chunk
        executionCtx.clearLocalOperatorStates();
    }
    nautilus::invoke(releaseOutputChunksProxy);
}

std::ostream& InputFormatter::toString(std::ostream& os) const
{
    /// Not using fmt::format, because it fails during build, trying to pass sequenceShredder as a const value
    os << "InputFormatter(inputFormatIndexer: " << *inputFormatIndexer << ", sequenceShredder: " << *sequenceShredder << ")\n";
    return os;
}

}
