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

#include <OutputSequencer.hpp>

#include <cstddef>
#include <iterator>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Util/Logger/Logger.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
void appendBarriers(std::vector<std::string>& target, std::vector<std::string>& source)
{
    target.insert(target.end(), std::make_move_iterator(source.begin()), std::make_move_iterator(source.end()));
    source.clear();
}

constexpr size_t partIdx(const RecordPart part)
{
    return static_cast<size_t>(part);
}
}

bool OutputSequencer::SequenceState::hasInnerRecords() const
{
    return hasTupleDelimiter and offsetOfFirstTupleDelimiter < offsetOfLastTupleDelimiter;
}

bool OutputSequencer::SequenceState::hasTrailingRecord() const
{
    return hasTupleDelimiter and offsetOfLastTupleDelimiter + sizeOfTupleDelimiter < sizeInBytes;
}

bool OutputSequencer::SequenceState::hasOpeningRecord(const bool previousByteIsDelimiter) const
{
    if (not previousByteIsDelimiter)
    {
        return false;
    }
    return hasTupleDelimiter ? offsetOfFirstTupleDelimiter > 0 : sizeInBytes > 0;
}

bool OutputSequencer::SequenceState::lastByteIsDelimiter(const bool previousByteIsDelimiter) const
{
    if (hasTupleDelimiter)
    {
        return offsetOfLastTupleDelimiter + sizeOfTupleDelimiter == sizeInBytes;
    }
    /// An empty buffer is transparent
    return sizeInBytes == 0 and previousByteIsDelimiter;
}

bool OutputSequencer::SequenceState::hasPendingReadyParts() const
{
    for (size_t part = 0; part < NUM_PARTS; ++part)
    {
        if (readyParts[part].has_value() and not emittedParts[part])
        {
            return true;
        }
    }
    return false;
}

std::optional<bool> OutputSequencer::previousByteIsDelimiter(const SN sequenceNumber)
{
    auto& state = states.at(sequenceNumber);
    if (state.previousByteIsDelimiter.has_value())
    {
        return state.previousByteIsDelimiter;
    }
    if (sequenceNumber == streamHead)
    {
        state.previousByteIsDelimiter = keepsFirstRecord;
        return state.previousByteIsDelimiter;
    }
    const auto previous = states.find(sequenceNumber - 1);
    if (previous == states.end() or not previous->second.registered)
    {
        return std::nullopt;
    }
    if (previous->second.hasTupleDelimiter or previous->second.sizeInBytes > 0)
    {
        state.previousByteIsDelimiter = previous->second.lastByteIsDelimiter(false);
        return state.previousByteIsDelimiter;
    }
    /// The previous buffer is empty, so the byte before it decides
    const auto beforePrevious = previousByteIsDelimiter(sequenceNumber - 1);
    if (beforePrevious.has_value())
    {
        states.at(sequenceNumber).previousByteIsDelimiter = beforePrevious;
    }
    return beforePrevious;
}

std::optional<bool> OutputSequencer::ownsRecord(const SN sequenceNumber)
{
    const auto it = states.find(sequenceNumber);
    if (it == states.end() or not it->second.registered)
    {
        return std::nullopt;
    }
    if (it->second.hasInnerRecords() or it->second.hasTrailingRecord())
    {
        return true;
    }
    const auto previousIsDelimiter = previousByteIsDelimiter(sequenceNumber);
    if (not previousIsDelimiter.has_value())
    {
        return std::nullopt;
    }
    return states.at(sequenceNumber).hasOpeningRecord(*previousIsDelimiter);
}

void OutputSequencer::advanceFrontier()
{
    for (auto it = states.find(frontier); it != states.end() and it->second.registered; it = states.find(frontier))
    {
        auto& state = it->second;
        const bool previousIsDelimiter = (frontier == streamHead) ? keepsFirstRecord : previousByteIsDelimiterAtFrontier;
        state.previousByteIsDelimiter = previousIsDelimiter;
        /// Everything below the frontier is known, so the barriers of the frontier buffer can always be routed now
        const bool routed = tryRouteBarriers(frontier);
        INVARIANT(routed, "Barriers of sequence number {} must be routable at the frontier", frontier);
        unroutedBarriers.erase(frontier);

        const bool isOwner = state.hasInnerRecords() or state.hasTrailingRecord() or state.hasOpeningRecord(previousIsDelimiter);
        if (isOwner)
        {
            if (not state.predecessor.has_value())
            {
                state.predecessor = lastOwnerBelowFrontier;
            }
            /// Barriers of buffers since the previous owner that ended on a tuple delimiter belong to this output sequence number.
            /// If it was already completed (should not happen, as determining the predecessor collects them), pass them on.
            if (not state.completed)
            {
                appendBarriers(state.outputBarriers, barriersBelowFrontier);
            }
            lastOwnerBelowFrontier = frontier;
        }
        appendBarriers(barriersBelowFrontier, state.successorBarriers);
        previousByteIsDelimiterAtFrontier = state.lastByteIsDelimiter(previousIsDelimiter);

        /// Buffers below the frontier are only needed until all of their records were emitted
        if (not isOwner or state.completed)
        {
            states.erase(it);
        }
        ++frontier;
    }
}

std::optional<OutputSequencer::SN> OutputSequencer::findPreviousOwner(const SN sequenceNumber)
{
    for (SN candidate = sequenceNumber - 1;; --candidate)
    {
        if (candidate < frontier or candidate < streamHead)
        {
            /// Everything in [frontier, sequenceNumber) is registered and owns no record
            return lastOwnerBelowFrontier;
        }
        const auto isOwner = ownsRecord(candidate);
        if (not isOwner.has_value())
        {
            return std::nullopt;
        }
        if (*isOwner)
        {
            return candidate;
        }
    }
}

bool OutputSequencer::tryRouteBarriers(const SN sequenceNumber)
{
    auto& state = states.at(sequenceNumber);
    if (state.ownBarriers.empty())
    {
        return true;
    }
    enum class Target : uint8_t
    {
        Self,
        Previous,
        Successor
    };
    Target target = Target::Successor;
    if (state.hasTupleDelimiter)
    {
        /// Ends on a delimiter: the next record starts in a later buffer. Otherwise, the last record is this buffer's trailing record.
        target = (state.offsetOfLastTupleDelimiter + state.sizeOfTupleDelimiter == state.sizeInBytes) ? Target::Successor : Target::Self;
    }
    else
    {
        const auto previousIsDelimiter = previousByteIsDelimiter(sequenceNumber);
        if (not previousIsDelimiter.has_value())
        {
            return false;
        }
        if (state.sizeInBytes == 0)
        {
            /// An empty buffer 'ends' with the byte before it
            target = *previousIsDelimiter ? Target::Successor : Target::Previous;
        }
        else
        {
            /// The buffer is part of a single record: its own opening record, or a record that started in an earlier buffer
            target = *previousIsDelimiter ? Target::Self : Target::Previous;
        }
    }

    switch (target)
    {
        case Target::Self:
            appendBarriers(state.completed ? state.successorBarriers : state.outputBarriers, state.ownBarriers);
            return true;
        case Target::Successor:
            appendBarriers(state.successorBarriers, state.ownBarriers);
            return true;
        case Target::Previous: {
            const auto previousOwner = findPreviousOwner(sequenceNumber);
            if (not previousOwner.has_value())
            {
                return false;
            }
            const auto previousState = states.find(*previousOwner);
            if (*previousOwner == SequenceNumber::INVALID or previousState == states.end() or previousState->second.completed)
            {
                /// No owner: the buffer lies in the discarded first record of the stream. Completed: should not happen, as spanning
                /// records wait for the registration of all buffers they span. Either way, the successor covers the buffer.
                appendBarriers(state.successorBarriers, state.ownBarriers);
                return true;
            }
            appendBarriers(previousState->second.outputBarriers, states.at(sequenceNumber).ownBarriers);
            return true;
        }
    }
    std::unreachable();
}

bool OutputSequencer::spannedBuffersRegistered(const SN owner, const SN lastSequenceNumber) const
{
    for (SN spanned = owner + 1; spanned <= lastSequenceNumber; ++spanned)
    {
        if (spanned < frontier)
        {
            continue;
        }
        const auto it = states.find(spanned);
        if (it == states.end() or not it->second.registered)
        {
            return false;
        }
    }
    return true;
}

bool OutputSequencer::tryDeterminePredecessor(const SN sequenceNumber)
{
    if (states.at(sequenceNumber).predecessor.has_value())
    {
        return true;
    }
    /// Sequence numbers below the frontier get their predecessor from 'advanceFrontier'. Above the frontier, walk backwards over the buffers
    /// that do not own a record, until we find the previous owner. The walk can't cross the frontier, since the frontier is not registered.
    std::vector<SN> walked;
    std::optional<SN> predecessor;
    for (SN candidate = sequenceNumber - 1; candidate >= frontier and candidate >= streamHead; --candidate)
    {
        const auto isOwner = ownsRecord(candidate);
        if (not isOwner.has_value())
        {
            return false;
        }
        walked.push_back(candidate);
        if (*isOwner)
        {
            predecessor = candidate;
            break;
        }
    }
    if (not predecessor.has_value())
    {
        return false;
    }
    /// The walked buffers are registered and the walk reached their previous owner, so their barriers are routable now
    for (const auto walkedSequenceNumber : walked)
    {
        if (tryRouteBarriers(walkedSequenceNumber))
        {
            unroutedBarriers.erase(walkedSequenceNumber);
        }
    }
    auto& state = states.at(sequenceNumber);
    state.predecessor = predecessor;
    for (const auto walkedSequenceNumber : walked)
    {
        appendBarriers(state.outputBarriers, states.at(walkedSequenceNumber).successorBarriers);
    }
    return true;
}

std::optional<OutputChunk> OutputSequencer::tryEmit(const SN sequenceNumber)
{
    const auto it = states.find(sequenceNumber);
    if (it == states.end() or not it->second.registered or it->second.completed)
    {
        return std::nullopt;
    }
    if (not tryDeterminePredecessor(sequenceNumber))
    {
        return std::nullopt;
    }
    const auto previousIsDelimiter = previousByteIsDelimiter(sequenceNumber);
    if (not previousIsDelimiter.has_value())
    {
        return std::nullopt;
    }

    if (tryRouteBarriers(sequenceNumber))
    {
        unroutedBarriers.erase(sequenceNumber);
    }

    auto& state = states.at(sequenceNumber);
    const std::array<bool, NUM_PARTS> expectedParts{
        state.hasOpeningRecord(*previousIsDelimiter), state.hasInnerRecords(), state.hasTrailingRecord()};

    OutputChunk chunk;
    bool allPartsEmitted = true;
    for (size_t part = 0; part < NUM_PARTS; ++part)
    {
        if (state.readyParts[part].has_value() and not state.emittedParts[part]
            and spannedBuffersRegistered(sequenceNumber, state.readyPartsLastSequenceNumber[part]))
        {
            INVARIANT(
                expectedParts[part], "Sequence number {} got record part {} that it does not own", sequenceNumber, part);
            chunk.sources.emplace_back(std::move(state.readyParts[part].value()));
            state.readyParts[part].reset();
            state.emittedParts[part] = true;
        }
        allPartsEmitted &= (not expectedParts[part] or state.emittedParts[part]);
    }
    if (chunk.sources.empty())
    {
        return std::nullopt;
    }

    chunk.sequenceNumber = SequenceNumber(sequenceNumber);
    chunk.chunkNumber = ChunkNumber(state.nextChunkNumber++);
    chunk.isLastChunk = allPartsEmitted;
    chunk.predecessor = SequenceNumber(*state.predecessor);
    chunk.watermark = state.watermark;
    chunk.creationTimestamp = state.creationTimestamp;
    if (allPartsEmitted)
    {
        chunk.barriers = std::move(state.outputBarriers);
        state.outputBarriers.clear();
        state.completed = true;
        if (sequenceNumber < frontier)
        {
            states.erase(sequenceNumber);
        }
    }
    return chunk;
}

std::vector<OutputChunk> OutputSequencer::registerBuffer(
    const SequenceNumber streamHead,
    RawBufferInfo info,
    std::optional<RecordSource> innerRecords,
    std::vector<OwnedSpanningRecord> spanningRecords)
{
    const std::scoped_lock lock(mutex);
    if (this->streamHead == SequenceNumber::INVALID)
    {
        INVARIANT(streamHead != INVALID<SequenceNumber>, "The stream head must be known when registering buffers");
        this->streamHead = streamHead.getRawValue();
        this->keepsFirstRecord = streamHead == INITIAL<SequenceNumber>;
        this->frontier = this->streamHead;
        if (not keepsFirstRecord)
        {
            NES_INFO(
                "OutputSequencer: stream starts at sequence number {} (not initial), discarding the first (incomplete) record", streamHead);
        }
    }
    INVARIANT(
        this->streamHead == streamHead.getRawValue(), "Stream head changed from {} to {}", this->streamHead, streamHead.getRawValue());

    const auto sequenceNumber = info.sequenceNumber.getRawValue();
    INVARIANT(sequenceNumber >= this->streamHead, "Sequence number {} is below the stream head {}", sequenceNumber, this->streamHead);
    auto& state = states[sequenceNumber];
    INVARIANT(not state.registered, "Raw buffer with sequence number {} was registered twice", sequenceNumber);
    state.registered = true;
    state.sizeInBytes = info.sizeInBytes;
    state.hasTupleDelimiter = info.hasTupleDelimiter;
    state.offsetOfFirstTupleDelimiter = info.offsetOfFirstTupleDelimiter;
    state.offsetOfLastTupleDelimiter = info.offsetOfLastTupleDelimiter;
    state.sizeOfTupleDelimiter = info.sizeOfTupleDelimiter;
    state.watermark = info.watermark;
    state.creationTimestamp = info.creationTimestamp;
    state.ownBarriers = std::move(info.barriers);
    if (not tryRouteBarriers(sequenceNumber))
    {
        unroutedBarriers.insert(sequenceNumber);
    }
    if (innerRecords.has_value())
    {
        state.readyParts[partIdx(RecordPart::Inner)] = std::move(innerRecords);
        pendingEmission.insert(sequenceNumber);
    }

    for (auto& [owner, lastSequenceNumber, part, source] : spanningRecords)
    {
        const auto ownerSequenceNumber = owner.getRawValue();
        if (ownerSequenceNumber < frontier and not states.contains(ownerSequenceNumber))
        {
            NES_ERROR("OutputSequencer: discarding record for sequence number {}, which does not own records (anymore)", owner);
            continue;
        }
        auto& ownerState = states[ownerSequenceNumber];
        INVARIANT(
            not ownerState.readyParts[partIdx(part)].has_value() and not ownerState.emittedParts[partIdx(part)],
            "Record part {} of sequence number {} was registered twice",
            partIdx(part),
            owner);
        ownerState.readyParts[partIdx(part)] = std::move(source);
        ownerState.readyPartsLastSequenceNumber[partIdx(part)] = lastSequenceNumber.getRawValue();
        pendingEmission.insert(ownerSequenceNumber);
    }

    /// The new buffer may complete the information needed to route earlier barriers (before any of their targets can complete)
    for (auto it = unroutedBarriers.begin(); it != unroutedBarriers.end();)
    {
        it = tryRouteBarriers(*it) ? unroutedBarriers.erase(it) : std::next(it);
    }

    advanceFrontier();

    std::vector<OutputChunk> readyChunks;
    for (auto it = pendingEmission.begin(); it != pendingEmission.end();)
    {
        if (auto chunk = tryEmit(*it))
        {
            readyChunks.emplace_back(std::move(chunk.value()));
        }
        /// Keep sequence numbers with parts that wait for the registration of the buffers they span
        const auto state = states.find(*it);
        const bool stillPending = state != states.end() and not state->second.completed and state->second.hasPendingReadyParts();
        it = stillPending ? std::next(it) : pendingEmission.erase(it);
    }
    return readyChunks;
}

size_t OutputSequencer::getNumberOfTrackedSequenceNumbers() const
{
    const std::scoped_lock lock(mutex);
    return states.size();
}

}
