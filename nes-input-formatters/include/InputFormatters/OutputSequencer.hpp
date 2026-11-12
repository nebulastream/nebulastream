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

#include <array>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Time/Timestamp.hpp>
#include <RawBufferIndex.hpp>

namespace NES
{

/// The InputFormatter emits the formatted tuple of a record under the sequence number of the raw buffer that contains the first byte of the
/// record (the record's 'owner'). The records that a raw buffer owns fall into (up to) three parts:
/// - Opening: the record starting at byte 0 of the buffer (only if the stream byte before the buffer is a tuple delimiter). Ends in this
///            buffer (at its first delimiter), or, if the buffer has no delimiter, in a later buffer.
/// - Inner:   the records between the first and the last tuple delimiter of the buffer (complete within the buffer).
/// - Trailing: the record starting after the last tuple delimiter of the buffer (if there are bytes after it). Ends in a later buffer.
/// Opening and trailing records may span multiple buffers and become available in whichever task completes them.
enum class RecordPart : uint8_t
{
    Opening = 0,
    Inner = 1,
    Trailing = 2,
};

/// Bytes containing (formatted-to-be) records, together with an index over these records.
struct RecordSource
{
    /// Keeps the raw buffer alive, if 'data' points into a raw buffer
    TupleBuffer rawBuffer;
    /// Owns the bytes, if 'data' points to a (copied together) spanning record
    std::vector<char> ownedBytes;
    const char* data = nullptr;
    std::unique_ptr<RawBufferIndex> index;
};

/// One chunk of output for a single output sequence number. The InputFormatter feeds all records of all sources of the chunk into the
/// pipeline between a single open() and close() of its child operators.
struct OutputChunk
{
    SequenceNumber sequenceNumber = INVALID<SequenceNumber>;
    ChunkNumber chunkNumber = INVALID<ChunkNumber>;
    bool isLastChunk = false;
    SequenceNumber predecessor = INVALID<SequenceNumber>;
    Timestamp watermark = Timestamp(Timestamp::INITIAL_VALUE);
    Timestamp creationTimestamp = Timestamp(Timestamp::INITIAL_VALUE);
    std::vector<std::string> barriers;
    std::vector<RecordSource> sources;
};

/// Information about a raw buffer that the InputFormatter determines locally, by indexing the raw buffer
struct RawBufferInfo
{
    SequenceNumber sequenceNumber = INVALID<SequenceNumber>;
    size_t sizeInBytes = 0;
    bool hasTupleDelimiter = false;
    size_t offsetOfFirstTupleDelimiter = 0;
    size_t offsetOfLastTupleDelimiter = 0;
    size_t sizeOfTupleDelimiter = 1;
    Timestamp watermark = Timestamp(Timestamp::INITIAL_VALUE);
    Timestamp creationTimestamp = Timestamp(Timestamp::INITIAL_VALUE);
    std::vector<std::string> barriers;
};

/// A spanning record that a task completed, which belongs to the given owner and part
struct OwnedSpanningRecord
{
    SequenceNumber owner = INVALID<SequenceNumber>;
    /// Sequence number of the last raw buffer that the record spans
    SequenceNumber lastSequenceNumber = INVALID<SequenceNumber>;
    RecordPart part = RecordPart::Trailing;
    RecordSource source;
};

/// Determines when (and with which chunk number, last-chunk flag and predecessor) the formatted records of an output sequence number
/// can be emitted.
/// - Output sequence number S contains exactly the records owned by raw buffer S (see 'RecordPart').
/// - The predecessor of S is the next lower raw buffer that owns at least one record (INVALID/0 for the first one of the stream).
///   S is only emitted, once its predecessor is known, i.e., all raw buffers between the predecessor and S have been seen.
/// - The records of S are emitted eagerly in chunks, as soon as parts become available. Chunk numbers increase per sequence number and
///   exactly the chunk that completes S (the chunk with the highest chunk number) is the last chunk.
/// - Barriers of raw buffer B are emitted with the last chunk of the output sequence number that owns the record containing the last
///   byte of B. If B ends exactly on a tuple delimiter, there is no such record, and the barriers are emitted with the next output
///   sequence number after B (the smallest S > B that owns a record). Either way, the checkpoint of the barrier covers all records with
///   bytes in B and the record that a recovery starting at B + 1 discards as 'headless'.
/// Whichever task makes a sequence number emittable (by registering its raw buffer, a missing part, or a buffer that closes a gap) gets
/// the corresponding chunk(s) returned from 'registerBuffer' and emits it. Thread-safe.
class OutputSequencer
{
public:
    OutputSequencer() = default;

    /// Registers the raw buffer described by 'info', the inner records of that buffer (if any) and all spanning records that the calling
    /// task completed. 'streamHead' is the sequence number of the first raw buffer of the stream. If the stream does not start at
    /// SequenceNumber::INITIAL (recovery), the record before the first tuple delimiter of the stream is considered incomplete (the caller
    /// must not register it). Returns all chunks that became ready for emission.
    [[nodiscard]] std::vector<OutputChunk> registerBuffer(
        SequenceNumber streamHead,
        RawBufferInfo info,
        std::optional<RecordSource> innerRecords,
        std::vector<OwnedSpanningRecord> spanningRecords);

    /// Number of sequence numbers that the sequencer still keeps state for (for tests/debugging)
    [[nodiscard]] size_t getNumberOfTrackedSequenceNumbers() const;

private:
    using SN = SequenceNumber::Underlying;
    static constexpr size_t NUM_PARTS = 3;

    struct SequenceState
    {
        bool registered = false;
        size_t sizeInBytes = 0;
        bool hasTupleDelimiter = false;
        size_t offsetOfFirstTupleDelimiter = 0;
        size_t offsetOfLastTupleDelimiter = 0;
        size_t sizeOfTupleDelimiter = 1;
        Timestamp watermark = Timestamp(Timestamp::INITIAL_VALUE);
        Timestamp creationTimestamp = Timestamp(Timestamp::INITIAL_VALUE);

        /// Barriers that arrived with this raw buffer and were not routed yet (see 'tryRouteBarriers')
        std::vector<std::string> ownBarriers;
        /// Barriers of this raw buffer that belong to the next output sequence number after this buffer
        std::vector<std::string> successorBarriers;
        /// Barriers that this output sequence number propagates with its last chunk
        std::vector<std::string> outputBarriers;

        std::optional<SN> predecessor;
        std::optional<bool> previousByteIsDelimiter;
        std::array<std::optional<RecordSource>, NUM_PARTS> readyParts;
        /// Last raw buffer that a ready (spanning) part spans. A part only becomes emittable once all of these buffers are registered,
        /// so that barriers of the spanned buffers can still be routed to this sequence number.
        std::array<SN, NUM_PARTS> readyPartsLastSequenceNumber{};
        std::array<bool, NUM_PARTS> emittedParts{};
        ChunkNumber::Underlying nextChunkNumber = ChunkNumber::INITIAL;
        bool completed = false;

        [[nodiscard]] bool hasInnerRecords() const;
        [[nodiscard]] bool hasTrailingRecord() const;
        [[nodiscard]] bool hasOpeningRecord(bool previousByteIsDelimiter) const;
        [[nodiscard]] bool lastByteIsDelimiter(bool previousByteIsDelimiter) const;
        [[nodiscard]] bool hasPendingReadyParts() const;
    };

    [[nodiscard]] std::optional<bool> previousByteIsDelimiter(SN sequenceNumber);
    [[nodiscard]] std::optional<bool> ownsRecord(SN sequenceNumber);
    void advanceFrontier();
    [[nodiscard]] bool tryDeterminePredecessor(SN sequenceNumber);
    /// Returns the largest sequence number below 'sequenceNumber' that owns a record (INVALID if there is none), or nullopt if unknown yet
    [[nodiscard]] std::optional<SN> findPreviousOwner(SN sequenceNumber);
    /// Moves the not yet routed barriers of raw buffer 'sequenceNumber' to the output sequence number that owns the record containing the
    /// last byte of the buffer, or, if the buffer ends on a tuple delimiter, to its 'successorBarriers'. Returns false, if undecidable yet.
    [[nodiscard]] bool tryRouteBarriers(SN sequenceNumber);
    [[nodiscard]] bool spannedBuffersRegistered(SN owner, SN lastSequenceNumber) const;
    [[nodiscard]] std::optional<OutputChunk> tryEmit(SN sequenceNumber);

    mutable std::mutex mutex;
    std::map<SN, SequenceState> states;
    /// Sequence numbers with parts that are ready, but were not emitted yet
    std::set<SN> pendingEmission;
    /// Raw buffers whose barriers could not be routed yet
    std::set<SN> unroutedBarriers;

    SN streamHead = SequenceNumber::INVALID;
    bool keepsFirstRecord = true;

    /// All raw buffers below the frontier were registered. The sequencer resolved their ownership/predecessor information.
    SN frontier = SequenceNumber::INVALID;
    SN lastOwnerBelowFrontier = SequenceNumber::INVALID;
    bool previousByteIsDelimiterAtFrontier = true;
    /// Barriers of raw buffers below the frontier that wait for the next output sequence number
    std::vector<std::string> barriersBelowFrontier;
};

}
